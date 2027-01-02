//! Manages the state and execution of diverse network operations (e.g., Get, Put, Subscribe).
//!
//! The `OpManager` runs its own event loop (`garbage_cleanup_task`) to handle the lifecycle
//! of operations, ensuring they progress correctly and are eventually cleaned up.
//! It communicates with the main node event loop and the network bridge via channels.
//!
//! See [`../../architecture.md`](../../architecture.md) for details on its role and interaction with other components.

use std::{
    cmp::Reverse,
    collections::{BTreeSet, HashSet},
    net::SocketAddr,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use dashmap::DashMap;
use either::Either;
use freenet_stdlib::prelude::{
    CodeHash, ContractCode, ContractInstanceId, ContractKey, WrappedState,
};
use parking_lot::{Mutex, RwLock};
use tokio::sync::{mpsc, oneshot};
use tracing::Instrument;

use crate::{
    client_events::HostResult,
    config::GlobalExecutor,
    contract::{ContractError, ContractHandlerChannel, ContractHandlerEvent, SenderHalve},
    message::{InterestMessage, MessageStats, NetMessage, NetMessageV1, NodeEvent, Transaction},
    operations::{
        OpCtx, OpError, connect::ConnectForwardEstimator, orphan_streams::OrphanStreamRegistry,
        stream_progress::StreamProgressRegistry, update::pending_broadcast::StateRead,
    },
    ring::{
        ConnectionManager, Distance, LiveTransactionTracker, Location, PeerConnectionBackoff,
        PeerKey, PeerKeyLocation, Ring, reconcile,
    },
    transport::TransportPublicKey,
    util::time_source::InstantTimeSrc,
};

use super::{
    NetEventRegister, NodeConfig, RequestRouter, neighbor_hosting::NeighborHostingManager,
    network_bridge::EventLoopNotificationsSender,
};

struct Ops {
    // No per-op DashMaps remain. CONNECT, GET, PUT, UPDATE, and
    // SUBSCRIBE all run on drivers that own state in task
    // locals; the only state retained here is the global under_progress
    // set used by the GC sweep. There is deliberately no `completed` set:
    // nothing read it, and since #4110 nothing removed from it, so every
    // finished transaction stayed in memory (ANT-2026-OZWLXLHH).
    under_progress: crate::util::CompactDashSet<Transaction>,
}

impl Default for Ops {
    fn default() -> Self {
        Self {
            under_progress: crate::util::CompactDashSet::with_shard_amount(
                crate::util::HOT_DASHMAP_SHARDS,
            ),
        }
    }
}

/// Snapshot of per-map sizes held by `Ops`. Emitted periodically from
/// `garbage_cleanup_task` when `FREENET_MEMORY_STATS=1` is set, to help
/// diagnose retained-state bloat without forcing a full heap profiler
/// run.
#[derive(Debug, Default)]
struct OpsSizes {
    under_progress: usize,
}

impl Ops {
    fn sizes(&self) -> OpsSizes {
        OpsSizes {
            under_progress: self.under_progress.len(),
        }
    }
}

/// Max number of reconcile connection-drop SHADOW comparisons to BUILD per
/// dropped connection (keystone step-2, #4642). Each build is a
/// `ReconcileInputs` snapshot (including an `is_subscription_root`
/// connection-map scan), so this bounds the expensive per-drop work. Contracts
/// past the cap are unmeasured for that drop.
const CONNECTION_DROP_SHADOW_SAMPLE_CAP: usize = 32;

/// How long a relay driver waits for the contract handler
/// ([`OpManager::notify_contract_handler_relay`]).
pub(crate) const RELAY_HANDLER_TIMEOUT: std::time::Duration = crate::config::OPERATION_TTL;

// A relay driver must wait less than the handler's 300 s default, and no
// longer than its upstream does.
const _: () = assert!(RELAY_HANDLER_TIMEOUT.as_secs() <= crate::config::OPERATION_TTL.as_secs());

/// Max number of our active-subscription entries to EXAMINE per dropped
/// connection while looking for the ≤`CONNECTION_DROP_SHADOW_SAMPLE_CAP` matches
/// (keystone step-2, #4642). Bounds the SCAN itself (not just the recording): a
/// near-key gateway with a large subscribed set must not turn one co-host
/// disconnect into an O(S) membership sweep. Examining is cheap (a DashMap step
/// plus a `HashSet::contains`), so this is generous enough to fully cover a
/// realistic subscribed set while hard-capping the pathological case; a set
/// larger than this is sampled (a slight, arbitrary undercount for a one-sided
/// diagnostic counter).
const CONNECTION_DROP_SHADOW_SCAN_CAP: usize = 1024;

/// Storm-safety cap on the number of PROMPT re-roots spawned in response to ONE
/// connection-drop event (#4642 piece F, the connection-drop re-root FLIP).
///
/// This is THE re-root-storm bound. When a hub/gateway that co-hosted many of a
/// peer's in-use contracts drops, the peer must NOT fire a re-subscribe for every
/// affected contract at once — that thundering herd is exactly the hollow-relay
/// storm the #3763 firefight fought. The prompt path re-roots at most this many
/// contracts per drop; the remainder are re-rooted by the ordinary ~30s renewal
/// loop at ITS own rate cap (`MAX_RECOVERY_ATTEMPTS_PER_INTERVAL`), so a mass
/// disconnect degrades to bounded, spread-out batches instead of an O(contracts) burst.
/// Kept below the renewal loop's per-tick cap: a drop is a spikier trigger than a
/// scheduled tick, so its prompt burst is deliberately smaller. Per-contract
/// backoff (`can_request_subscription`) and pending-dedup
/// (`mark_subscription_pending`) prevent repeated drops from re-firing the same
/// contract, and per-task jitter (`spawn_renewal_subscribe_task`) spreads even
/// this bounded batch.
///
/// Scope of the guarantee: this caps prompt re-roots **per connection-drop
/// event**, NOT per node. One `on_ring_connection_lost` call spawns at most 6.
/// A simultaneous multi-hub disconnect fires one such call per dropped hub, so
/// the whole-node burst is bounded by 6 × (number of hubs that dropped at once)
/// — but each of those is a single per-contract-deduped, backoff-respecting,
/// jittered SUBSCRIBE toward the key, so the aggregate is still a bounded spread,
/// never the O(contracts) thundering herd this cap exists to prevent.
const MAX_PROMPT_REROOTS_PER_DROP: usize = 6;

/// Pure core of the piece-D **strictly-farther** downstream-subscriber filter
/// (keystone step-2, #4642): `true` iff at least one subscriber distance is
/// STRICTLY greater than `my_distance` (both measured to the contract key).
///
/// Load-bearing: the comparison uses EXACT `Distance` ordering (`Ord::cmp`),
/// NEVER the epsilon-fuzzy `PartialEq` (`ring/location.rs:223-243`, where `==`
/// treats one-ULP-apart distances as equal while `cmp` still orders them). A
/// subscriber at exactly `my_distance` (bit-identical) is EXCLUDED — that
/// exclusion of the closer/equal (upstream) peer is what stops two mutual
/// co-hosts from perpetuating each other's leases so collapse can terminate
/// (hosting-invariants piece-D, design §4/§6). Mixing epsilon-`==` here with the
/// exact-`<` selection used by `most_keyward_among` is the exact bug the guard
/// prevents, hence `cmp(..) == Greater`, not `>` or `==`.
fn has_strictly_farther(
    my_distance: Distance,
    subscriber_distances: impl Iterator<Item = Distance>,
) -> bool {
    let mut subscriber_distances = subscriber_distances;
    subscriber_distances.any(|d| d.cmp(&my_distance) == std::cmp::Ordering::Greater)
}

/// Thread safe and friendly data structure to maintain state of the different operations
/// and enable their execution.
pub(crate) struct OpManager {
    pub ring: Arc<Ring>,
    ops: Arc<Ops>,
    pub(crate) to_event_listener: EventLoopNotificationsSender,
    pub ch_outbound: Arc<ContractHandlerChannel<SenderHalve>>,
    new_transactions: tokio::sync::mpsc::Sender<Transaction>,
    pub result_router_tx: mpsc::Sender<(Transaction, HostResult)>,
    pub(crate) connect_forward_estimator: Arc<RwLock<ConnectForwardEstimator>>,
    /// Indicates whether the peer is ready to process client operations.
    /// For gateways: always true (peer_id is set from config)
    /// For regular peers: true only after first successful network handshake sets peer_id
    pub peer_ready: Arc<AtomicBool>,
    /// Whether this node is a gateway
    pub is_gateway: bool,
    /// Waiters for contract storage notification.
    /// Operations can register to be notified when a specific contract is stored.
    contract_waiters:
        Arc<Mutex<std::collections::HashMap<ContractInstanceId, Vec<oneshot::Sender<()>>>>>,
    /// Tracks contracts with an active local or relayed PUT on this node (#6513).
    ///
    /// Relay SUBSCRIBE hops consult this map so they only wait up to
    /// `CONTRACT_WAIT_TIMEOUT_MS` when a PUT for the requested contract is
    /// actually in flight locally, and forward immediately otherwise.
    ///
    /// Bounded-exemption invariant: every guard is held across local storage
    /// (dropped before downstream forwarding after `relay_put_store_or_skip`
    /// and before `maybe_subscribe_child` on client PUTs) or by `put_contract`
    /// bounded by handler timeouts, and removed unconditionally on drop.
    inflight_puts: Arc<DashMap<ContractInstanceId, InflightPutEntry>>,
    /// Per-client bound on concurrent streaming client PUTs (#6679). Per node,
    /// so simulated nodes in one process do not share permits.
    pub(crate) client_put_admission:
        Arc<crate::client_events::client_put_admission::ClientPutAdmission>,
    /// Contracts that delegates on this node PUT and that are still being
    /// published (#6409).
    pub(crate) delegate_puts: Arc<crate::operations::put::delegate_put::DelegatePuts>,
    /// Monotonic counter incremented on every `notify_contract_stored` call
    /// (#6513) so `wait_for_inflight_put_for_relay` detects a PUT that both
    /// started and finished storing during poll 1 at two atomic loads cost.
    /// Stores of other contracts, and those made by GETs, count too; one during
    /// a poll only costs that caller another poll.
    contract_store_seq: Arc<std::sync::atomic::AtomicU64>,
    /// Neighbor hosting manager for tracking neighbor contract hosting
    pub neighbor_hosting: Arc<NeighborHostingManager>,
    /// Fan-out payload-mix accumulator (#3335): which arm of the broadcast
    /// payload selection put bytes on the wire, and which contracts those
    /// full states belong to.
    ///
    /// Owned PER NODE rather than as a process global on purpose — several
    /// `NodeP2P` instances share a process in the simulation harness, and the
    /// aggregator drains this destructively, so a global would let one node's
    /// ticker steal every other node's records and publish them under its own
    /// peer id. See [`PayloadMix`](crate::node::network_bridge::broadcast_payload_mix::PayloadMix).
    pub payload_mix: Arc<crate::node::network_bridge::broadcast_payload_mix::PayloadMix>,
    /// Outbound bytes by message kind (#4956). Per-`OpManager` rather than a
    /// global so simulation runs, which host many nodes in one process, keep
    /// each node's census separate.
    pub outbound_mix: Arc<crate::node::network_bridge::outbound_message_mix::OutboundMix>,
    /// Interest manager for delta-based state synchronization.
    ///
    /// Its clock comes from the same injectable
    /// [`DynTimeSource`](crate::util::time_source::DynTimeSource) *source* the
    /// `HostingManager` uses (via `NodeConfig::hosting_time_source_override`), so
    /// subscription/interest-lease expiry and hosting-cache TTL/eviction read the
    /// same clock. In production the override is `None`, so the `HostingManager` and
    /// the `InterestManager` each install their own fresh `Arc<InstantTimeSrc>` —
    /// distinct instances, but the identical monotonic wall clock (stateless, zero
    /// observable skew), behavior-identical to the previous hardcoded `InstantTimeSrc`.
    /// In simulation both clone the SAME injected clock, so a chain-collapse /
    /// no-storm / interest-gated-renewal test can deterministically age BOTH the
    /// subscription and demand halves together. See #4642 (piece A).
    pub interest_manager:
        Arc<crate::ring::interest::InterestManager<crate::util::time_source::DynTimeSource>>,
    /// Dedup cache for skipping redundant broadcast WASM merges
    pub broadcast_dedup_cache: Arc<crate::operations::update::BroadcastDedupCache>,
    /// Bounded pending-offer registry for hash-before-stream (`OfferState` /
    /// `OfferResponse`) negotiation on large full-state broadcasts (`> 64 KiB`).
    pub stream_offers: Arc<crate::operations::update::stream_offer::StreamOfferRegistry>,
    /// Shared byte-bounded cache of verified WASM code blobs keyed by `CodeHash`
    /// (#5707), shared with `RuntimePool`'s `SharedStores::contract_code` so the
    /// node keeps a single `SOURCE_CODE_CACHE_MAX_BYTES` cache with zero extra
    /// memory budget. Populated before sending `GetMsg::ResponseCodeHash*`
    /// upstream and after verifying fetched WASM so immediate single-hop
    /// `GetMsg::FetchCode` and `PutMsg::RequestCodeHash` lookups hit O(1).
    pub(crate) contract_code_cache: crate::wasm_runtime::SharedCodeCache,
    /// Code blobs already found sound, so a GET served again and again does not
    /// hash and parse the same WASM for every reply.
    pub(crate) verified_code: Arc<VerifiedCode>,
    /// On-disk `contracts/` directory populated by `RuntimePool::new` (#5707).
    /// When set, `lookup_local_code` offloads disk reads + BLAKE3 checks via
    /// `tokio::task::spawn_blocking` instead of blocking the single-threaded
    /// `contract_handling` event loop.
    contract_code_dir: Arc<OnceLock<std::path::PathBuf>>,
    /// Plumtree-style `(eager_peers, lazy_peers)` overlay on top of
    /// `NeighborHostingManager` for pruning redundant broadcast mesh edges.
    pub(crate) broadcast_tree: Arc<crate::operations::update::broadcast_tree::BroadcastTreeManager>,
    /// Originator target lists awaiting the fan-out they belong to (#5147).
    ///
    /// Written by every path that writes contract state, immediately before the
    /// apply (`update_contract`, [`Self::register_local_write`]), read by `handle_broadcast_state_change` when the
    /// executor's `BroadcastStateChange` for that apply comes back. It exists
    /// because that event carries no provenance — see
    /// [`crate::ring::broadcast_coverage::BroadcastCoverageStore`].
    pub broadcast_coverage: Arc<crate::ring::broadcast_coverage::BroadcastCoverageStore>,
    /// When each `(contract, peer)` pair last finished a broadcast, so the
    /// fan-out never sends two of one contract to one peer closer together
    /// than the receiver's rate limit allows (#5842). See
    /// [`crate::node::network_bridge::broadcast_spacing`].
    pub broadcast_spacing: Arc<crate::node::network_bridge::broadcast_spacing::BroadcastSpacing>,
    /// Per-contract outbound broadcast byte budget (#5057). Bounds what any
    /// single contract can push onto the wire regardless of subscriber count,
    /// deferring and coalescing pending legs while a contract is in debt.
    /// Contracts in debt also share one allowance of idle upload (#6854).
    pub broadcast_budget: Arc<crate::node::network_bridge::broadcast_budget::BroadcastBudget>,
    /// Verify-soon checks of this node's own originated UPDATEs (#6143),
    /// driven by `verify_soon::run_verify_soon`.
    pub(crate) verify_soon: Arc<crate::operations::update::verify_soon::VerifySoon>,
    /// Read-only handle to the `RuntimePool`'s shared contract summary cache
    /// (`ContractKey -> (state_hash, StateSummary)`), used for non-blocking
    /// pre-enqueue summary checks in broadcast dispatch without touching the
    /// serialized contract loop. Paired with the hashes of the stored states,
    /// which tell whether a cached summary still describes the stored state.
    summary_cache: Arc<
        OnceLock<(
            crate::contract::executor::SharedSummaryCache,
            crate::wasm_runtime::StoredStateHashes,
        )>,
    >,
    /// Bounded per-contract UPDATE-propagation counters. Fed from the
    /// broadcast fan-out path and drained by a periodic background task that
    /// emits an INFO `update_propagation_summary` line per window. Restores
    /// the operator liveness signal lost when #4272 demoted the per-event
    /// UPDATE log sites to DEBUG (issue #4281).
    pub(crate) update_propagation_stats:
        Arc<crate::operations::update::propagation_stats::UpdatePropagationStats>,
    /// Deferred re-broadcast store for fresh-contract PUTs whose initial
    /// broadcast found no targets and exhausted its retry budget. Stashed by
    /// the fan-out handler on give-up and drained by the subscribe path when
    /// the first interested peer for the contract appears, so a never-before-
    /// seen id that lost the broadcast/interest-resolve race still reaches the
    /// network instead of landing locally-hosted only (issue #4359).
    pub(crate) pending_broadcasts:
        Arc<crate::operations::update::pending_broadcast::PendingBroadcastStore>,
    /// Request router for client request deduplication.
    ///
    /// This is initialized lazily from `client_event_handling` because the router is only
    /// available once the client-side handling layer has been constructed. When set, it is
    /// used by operations to clean up stale routing entries as they complete or time out.
    ///
    /// Operations that start and finish before the router has been initialized will *not*
    /// clean up any routing state via this router. In practice this is acceptable because
    /// `client_event_handling` sets the router early in the node startup sequence, before
    /// regular client operations are expected to run.
    ///
    /// Wrapped in Arc for sharing with `garbage_cleanup_task`.
    request_router: Arc<OnceLock<Arc<RequestRouter>>>,
    /// This node's delegate capability state, set once by the executor pool
    /// when it is built, so the HTTP server can answer "Apps and permissions"
    /// requests. `None` until then (and on executors without capabilities).
    ///
    /// WEAK: the pool owns it. `DelegateCapabilities` holds a redb handle, and
    /// the `OpManager` outlives the node's run loop, so a strong reference
    /// here would keep the database file locked after shutdown and break an
    /// in-process restart (`test_in_process_restart_releases_redb_lock`).
    delegate_capabilities: Arc<
        OnceLock<std::sync::Weak<crate::contract::delegate_capabilities::DelegateCapabilities>>,
    >,
    /// Registry for handling race conditions between stream fragments and metadata messages.
    /// Coordinates transport layer (which receives fragments) with operations layer
    /// (which receives RequestStreaming/ResponseStreaming messages).
    orphan_stream_registry: Arc<OrphanStreamRegistry>,
    /// Per-`Transaction` registry of streaming-PUT progress handles (#4001).
    ///
    /// A client streaming PUT runs the retry-loop task and the originator-
    /// loopback relay-streaming task separately, sharing only the
    /// `Transaction` id. The retry loop inserts a `StreamProgressHandle` here
    /// before sending and removes it on exit; the loopback relay looks it up
    /// and records per-fragment progress so the retry loop can use a true
    /// stream-inactivity timeout instead of a fixed per-attempt deadline. See
    /// `operations::stream_progress`.
    stream_progress_registry: Arc<StreamProgressRegistry>,
    /// Per-attempt record of the peer an originator's GET/PUT attempt was
    /// actually forwarded to (#5657). Same two-task shape as
    /// `stream_progress_registry`: the retry loop registers a slot keyed by the
    /// attempt `Transaction` (removed by an RAII guard), the originator-loopback
    /// relay fills it. See `operations::route_attempt`.
    attempt_hop_registry: Arc<crate::operations::route_attempt::AttemptHopRegistry>,
    /// Size threshold in bytes above which streaming is used.
    pub streaming_threshold: usize,
    /// Backoff tracker for failed gateway connection attempts.
    /// Used to implement exponential backoff when retrying connections.
    pub gateway_backoff: Arc<Mutex<PeerConnectionBackoff>>,
    /// Base interval the connect-failure backoffs were built with, when the
    /// node was given one (`NodeConfig::connect_backoff_base`).
    pub(crate) connect_backoff_base: Option<Duration>,
    /// Notifies `initial_join_procedure` when gateway backoff is cleared,
    /// so it can wake from backoff sleep and retry immediately.
    pub gateway_backoff_cleared: Arc<tokio::sync::Notify>,
    /// Spaces the CONNECT rounds this peer sends while it has no ring
    /// connection, shared by `initial_join_procedure` and the maintenance
    /// loop's zero-connection bootstrap so they never run a round at the same
    /// time (#5858).
    pub(crate) bootstrap_pacer: Arc<Mutex<crate::operations::connect::bootstrap::BootstrapPacer>>,
    /// Addresses blocked by local policy. Used by the connect protocol to reject
    /// join requests from blocked peers at the routing level, allowing the uphill
    /// hop mechanism to find alternate acceptors.
    pub blocked_addresses: Option<Arc<HashSet<SocketAddr>>>,
    /// Configured gateway peers for bootstrap/re-bootstrap.
    /// Used by connection_maintenance to directly attempt gateway connections
    /// when the node has zero ring connections (#3219).
    ///
    /// One entry per address: a gateway with several addresses appears once
    /// for each, under the same key. To dial, take one address of each with
    /// `GatewayDials::one_address_each`; the length is not a gateway count.
    pub configured_gateways: Arc<Vec<PeerKeyLocation>>,
    /// When the last dial to each configured gateway failed; lets a client
    /// GET say "not connected" instead of waiting out its retries (#4166).
    /// Also chooses which address of a gateway to dial next (#3666).
    pub(crate) gateway_dials: Arc<crate::operations::bootstrap::GatewayDials>,
    /// Tracks contracts for which a self-healing GET has been triggered
    /// (e.g., when an UPDATE broadcast fails due to missing contract parameters).
    /// Maps contract instance ID to the timestamp (ms since epoch via GlobalSimulationTime)
    /// when the fetch was initiated, with a cooldown to avoid repeated fetch attempts.
    pub(crate) pending_contract_fetches: Arc<DashMap<ContractInstanceId, u64>>,
    /// Identity of this `OpManager` instance, unique for the life of the
    /// process (#5542 finding C).
    ///
    /// Used as the node component of a key in the process-global
    /// `wasm_runtime::delegate_interest` hold map, which has to distinguish two
    /// nodes running in ONE process — the in-process multi-node test harness.
    ///
    /// A MONOTONIC COUNTER, not `Arc::as_ptr`. The pointer was the obvious
    /// choice and is wrong: `OpManager` has no `Drop`, and glibc's tcache
    /// reuses freed allocations LIFO, so a second `OpManager` can land on a
    /// dropped one's address and silently inherit its identity — at which point
    /// its `record` is discarded as a duplicate and its refcount leaks. That is
    /// reachable only under `cargo test`, because the binary uses jemalloc and
    /// the test harness does not; `cargo test` is the runner `AGENTS.md` tells
    /// contributors to use, and the one where cross-test interference is
    /// observable at all (#5314).
    pub(crate) node_identity: crate::wasm_runtime::delegate_interest::NodeIdentity,
    /// Transactions with an active driver relay-GET driver at this
    /// node. Populated by `start_relay_get` before spawn and removed by
    /// an RAII guard on the driver task. Consulted by the dispatch gate
    /// in `node.rs` to reject duplicate inbound Requests for a tx that
    /// already has a live relay driver — prevents the 3^HTL spawn
    /// amplification observed in workflow run 24600634908 (6.8M spawns
    /// in 100s, 63GB RSS).
    pub(crate) active_relay_get_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    /// The code of each code-hash GET stream this relay is piping, as its own
    /// code fetch receives it, so the `FetchCode` responder can answer the
    /// upstream the body went to (#6606).
    pub(crate) piped_code: Arc<crate::operations::get::piped_code::PipedCodeSlots>,
    /// Bytes of GET responses this node has serialized and not yet finished
    /// sending, per recipient source and node-wide. The relay dedup above
    /// does not bound how many responses one peer can have queued; this does.
    /// See `node::outbound_budget`.
    pub(crate) outbound_payload_budget: Arc<super::outbound_budget::OutboundPayloadBudget>,
    /// Same role as `active_relay_get_txs` but for UPDATE relay.
    /// UPDATE relay has no retry loop and no upstream reply, so the
    /// amplification risk is structurally lower than GET — the gate
    /// exists primarily for robustness against GC-spawned re-entries
    /// and routing-bloom false-positive retransmissions.
    pub(crate) active_relay_update_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    /// `RequestUpdate*` transactions this node has relayed, remembered past
    /// the driver's lifetime so a request that comes back around a routing
    /// cycle is dropped (#3911). See
    /// [`crate::operations::update::recent_requests`].
    pub(crate) recent_relay_update_requests:
        Arc<crate::operations::update::recent_requests::RecentRelayedRequests>,
    /// Per-source and node-wide bound on streaming PUT relay drivers in
    /// flight. See [`crate::operations::put::stream_admission`].
    pub(crate) relay_put_stream_admission:
        Arc<crate::operations::put::stream_admission::RelayStreamAdmission>,
    /// Per-source and node-wide bound on relay GET and PUT drivers in
    /// flight (ANT-2026-K0YQ8CG4). See
    /// [`crate::operations::relay_admission`].
    pub(crate) relay_driver_admission:
        Arc<crate::operations::relay_admission::RelayDriverAdmission>,
    /// The bound on relay CONNECT drivers (`CONNECT_PER_SOURCE_CAP` per
    /// source), counted apart from [`Self::relay_driver_admission`]: one lives up
    /// to `OPERATION_TTL` waiting on its downstream hop and submits nothing to
    /// the contract handler, so joins and contract requests must not use up
    /// each other's share.
    pub(crate) relay_connect_admission:
        Arc<crate::operations::relay_admission::RelayDriverAdmission>,
    /// Same role as `active_relay_get_txs` but for PUT relay. PUT
    /// relay has req/response semantics like GET (but forwards once
    /// — no per-hop retry), so amplification risk is comparable.
    /// Rejects duplicate inbound `PutMsg::Request` for a tx that
    /// already has a live driver.
    pub(crate) active_relay_put_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    /// Related-contract fetches this node has in flight on behalf of other
    /// work (deferred PUT/UPDATE upserts and the last hop of a relayed PUT),
    /// bounded by one node-wide cap with a per-source share and a reserve for
    /// the node's own client. See [`crate::contract::related_fetch`].
    pub(crate) related_fetches: Arc<crate::contract::related_fetch::RelatedFetches>,
    /// Same role as `active_relay_get_txs` but for SUBSCRIBE relay.
    /// SUBSCRIBE relay forwards once — no per-hop retry — because
    /// the client driver owns cross-peer retry. Rejects duplicate
    /// inbound `SubscribeMsg::Request`.
    pub(crate) active_relay_subscribe_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    /// In-flight CONNECT relay drivers keyed by transaction ID, storing the
    /// `upstream_addr` each active driver is serving. Same-upstream duplicates
    /// are dropped silently while distinct-upstream sibling branches receive an
    /// immediate `Rejected` instead of stalling until `OPERATION_TTL` (#6512).
    pub(crate) active_relay_connect_txs: Arc<DashMap<Transaction, SocketAddr>>,
    /// CONNECT transactions this node has already relayed, remembered past the
    /// driver's lifetime so DFS backtracking branches that reach an already
    /// exhausted relay reject immediately instead of spawning a new relay
    /// driver and re-exploring the neighbor table (#6512).
    pub(crate) recent_relay_connect_requests:
        Arc<crate::operations::update::recent_requests::RecentRelayedRequests>,
    /// Count of client-originated operation drivers currently running.
    /// Bumped by `ClientOpGuard::new` (held inside each `run_client_*`
    /// task) and decremented when the guard is dropped. Read by the
    /// shutdown drain in `ShutdownHandle::shutdown` to wait for
    /// client-initiated work (most importantly PUTs from the
    /// `freenet-git` mirror) to finish before tearing down peer
    /// connections. The drain is bounded by `config.shutdown_drain_secs`
    /// and by each op's drain deadline (`inflight_client_op_deadlines`).
    pub(crate) inflight_client_ops: Arc<AtomicUsize>,
    /// Drain deadlines of the same drivers (admission + `OPERATION_TTL`,
    /// pushed out by streaming progress), so the drain can stop waiting
    /// for ones past theirs (#5838). See [`ClientOpDeadlines`].
    pub(crate) inflight_client_op_deadlines: Arc<ClientOpDeadlines>,
    /// Set to `true` by `ShutdownHandle::shutdown` *before* the drain
    /// begins, so `start_client_{put,get,update,subscribe}` can fail
    /// fast with `OpError::NodeShuttingDown` instead of bumping the
    /// counter for an op that will be aborted moments later.
    ///
    /// Without this gate, the shutdown sequence has a race window
    /// between the drain loop observing `counter == 0` and the
    /// `NodeEvent::Disconnect` being sent: a new client op spawned
    /// in that window would bump the counter (now unobserved),
    /// start running, and get cut off when the event loop tears
    /// down peer connections. The admission gate eliminates the
    /// race by causing `start_client_*` to refuse new work as soon
    /// as shutdown begins — any in-flight op already past the
    /// check at that moment is still covered by the drain wait.
    pub(crate) shutting_down: Arc<AtomicBool>,
    /// Target peer info (including public key) for outbound self-initiated
    /// CONNECT transactions that may need to dial an unconnected peer absent
    /// from `connection_manager` and `configured_gateways` (such as cached
    /// peer fast-reconnects). Registered before sending and removed via an
    /// RAII guard on exit or in `completed()`.
    outbound_target_peers: Arc<DashMap<Transaction, PeerKeyLocation>>,
    /// Per-node live upload bandwidth cap controller (#6375), populated when
    /// `P2pConnManager` builds and wired to the socket's `EgressCap` on bind.
    live_bandwidth: Arc<
        parking_lot::RwLock<Option<Arc<crate::transport::live_bandwidth::LiveBandwidthControl>>>,
    >,
    /// Per-node dashboard telemetry preference controller (#6516).
    telemetry_control:
        Arc<parking_lot::RwLock<Option<Arc<crate::tracing::telemetry::TelemetryControl>>>>,
}

impl Clone for OpManager {
    fn clone(&self) -> Self {
        Self {
            ring: self.ring.clone(),
            ops: self.ops.clone(),
            to_event_listener: self.to_event_listener.clone(),
            ch_outbound: self.ch_outbound.clone(),
            new_transactions: self.new_transactions.clone(),
            result_router_tx: self.result_router_tx.clone(),
            connect_forward_estimator: self.connect_forward_estimator.clone(),
            peer_ready: self.peer_ready.clone(),
            is_gateway: self.is_gateway,
            contract_waiters: self.contract_waiters.clone(),
            inflight_puts: self.inflight_puts.clone(),
            client_put_admission: self.client_put_admission.clone(),
            delegate_puts: self.delegate_puts.clone(),
            contract_store_seq: self.contract_store_seq.clone(),
            neighbor_hosting: self.neighbor_hosting.clone(),
            payload_mix: self.payload_mix.clone(),
            outbound_mix: self.outbound_mix.clone(),
            interest_manager: self.interest_manager.clone(),
            broadcast_dedup_cache: self.broadcast_dedup_cache.clone(),
            stream_offers: self.stream_offers.clone(),
            contract_code_cache: self.contract_code_cache.clone(),
            verified_code: self.verified_code.clone(),
            contract_code_dir: self.contract_code_dir.clone(),
            broadcast_tree: self.broadcast_tree.clone(),
            broadcast_coverage: self.broadcast_coverage.clone(),
            broadcast_spacing: self.broadcast_spacing.clone(),
            broadcast_budget: self.broadcast_budget.clone(),
            verify_soon: self.verify_soon.clone(),
            summary_cache: self.summary_cache.clone(),
            update_propagation_stats: self.update_propagation_stats.clone(),
            pending_broadcasts: self.pending_broadcasts.clone(),
            request_router: self.request_router.clone(),
            delegate_capabilities: self.delegate_capabilities.clone(),
            orphan_stream_registry: self.orphan_stream_registry.clone(),
            stream_progress_registry: self.stream_progress_registry.clone(),
            attempt_hop_registry: self.attempt_hop_registry.clone(),
            streaming_threshold: self.streaming_threshold,
            gateway_backoff: self.gateway_backoff.clone(),
            connect_backoff_base: self.connect_backoff_base,
            gateway_backoff_cleared: self.gateway_backoff_cleared.clone(),
            bootstrap_pacer: self.bootstrap_pacer.clone(),
            blocked_addresses: self.blocked_addresses.clone(),
            configured_gateways: self.configured_gateways.clone(),
            gateway_dials: self.gateway_dials.clone(),
            pending_contract_fetches: self.pending_contract_fetches.clone(),
            // The SAME node, so the same identity. A fresh id here would make
            // one node look like two to the delegate-interest hold map.
            node_identity: self.node_identity,
            active_relay_get_txs: self.active_relay_get_txs.clone(),
            piped_code: self.piped_code.clone(),
            outbound_payload_budget: self.outbound_payload_budget.clone(),
            active_relay_update_txs: self.active_relay_update_txs.clone(),
            recent_relay_update_requests: self.recent_relay_update_requests.clone(),
            relay_put_stream_admission: self.relay_put_stream_admission.clone(),
            relay_driver_admission: self.relay_driver_admission.clone(),
            relay_connect_admission: self.relay_connect_admission.clone(),
            active_relay_put_txs: self.active_relay_put_txs.clone(),
            related_fetches: self.related_fetches.clone(),
            active_relay_subscribe_txs: self.active_relay_subscribe_txs.clone(),
            active_relay_connect_txs: self.active_relay_connect_txs.clone(),
            recent_relay_connect_requests: self.recent_relay_connect_requests.clone(),
            inflight_client_ops: self.inflight_client_ops.clone(),
            inflight_client_op_deadlines: self.inflight_client_op_deadlines.clone(),
            shutting_down: self.shutting_down.clone(),
            outbound_target_peers: self.outbound_target_peers.clone(),
            live_bandwidth: self.live_bandwidth.clone(),
            telemetry_control: self.telemetry_control.clone(),
        }
    }
}

impl OpManager {
    /// The peer that sent this node the CONNECT request `tx`, while a relay
    /// driver runs for it.
    pub(crate) fn relay_connect_upstream(&self, tx: &Transaction) -> Option<SocketAddr> {
        self.active_relay_connect_txs.get(tx).map(|addr| *addr)
    }
}

/// RAII guard counting client-originated drivers in flight.
///
/// Construct via [`OpManager::client_op_guard`] at the start of each
/// `run_client_*` task and let it drop when the task exits — every
/// terminal path (happy path, infrastructure error, panic propagated
/// through the spawn) decrements the counter exactly once, so missing
/// a branch can't leak count.
///
/// The shutdown drain in `ShutdownHandle::shutdown` reads the counter
/// and waits for it to reach zero before letting the node tear down,
/// or until every op still counted is past its drain deadline in
/// [`ClientOpDeadlines`] (#5838).
pub(crate) struct ClientOpGuard {
    counter: Arc<AtomicUsize>,
    deadlines: Arc<ClientOpDeadlines>,
    id: u64,
}

struct InflightPutEntry {
    count: usize,
    /// Dropped when `count` reaches 0, waking any `watch::Receiver<()>`
    /// waiting for in-flight PUTs on this contract to complete.
    done_tx: tokio::sync::watch::Sender<()>,
}

/// RAII guard tracking an in-flight PUT for a specific contract on this node
/// (#6513).
///
/// Construct via [`OpManager::track_inflight_put`] before spawning a PUT
/// driver (or entering `put_contract`) and hold it for the driver's lifetime.
/// Dropping the last guard for a contract removes the map entry and closes its
/// completion watch channel so waiting SUBSCRIBE relays wake promptly.
#[must_use = "dropping InflightPutGuard immediately clears the in-flight PUT entry"]
pub(crate) struct InflightPutGuard {
    inflight_puts: Arc<DashMap<ContractInstanceId, InflightPutEntry>>,
    instance_id: ContractInstanceId,
    /// The client's streaming-PUT permit (#6679), when the PUT took one.
    /// Riding on this guard releases it wherever the guard is dropped: before
    /// the follow-up subscription, or when the driver ends.
    client_put_permit: Option<crate::client_events::client_put_admission::ClientPutPermit>,
}

impl InflightPutGuard {
    /// Hold `permit` until this guard is dropped.
    pub(crate) fn hold_client_put_permit(
        &mut self,
        permit: crate::client_events::client_put_admission::ClientPutPermit,
    ) {
        self.client_put_permit = Some(permit);
    }
}

impl Drop for InflightPutGuard {
    fn drop(&mut self) {
        let removed = match self.inflight_puts.entry(self.instance_id) {
            dashmap::mapref::entry::Entry::Occupied(mut entry) => {
                debug_assert!(entry.get().count > 0);
                let next = entry.get().count.saturating_sub(1);
                if next == 0 {
                    Some(entry.remove())
                } else {
                    entry.get_mut().count = next;
                    None
                }
            }
            dashmap::mapref::entry::Entry::Vacant(_) => None,
        };
        // Drop `done_tx` outside the DashMap shard guard so waking waiters
        // never runs while holding the tracker shard lock.
        drop(removed);
    }
}

/// How long the shutdown drain may still wait for each in-flight
/// client-originated driver, keyed by a monotonically increasing id.
///
/// Each op gets a drain deadline of admission time plus
/// [`DEFAULT_CLIENT_OP_DRAIN_WINDOW`] (`OPERATION_TTL`). Past it, the op
/// is retrying, or still waiting on a peer that never answered, and the
/// drain stops waiting for it. A driver in a phase that can legitimately
/// take longer (a streaming PUT transfer, a GET stream assembly) pushes
/// its deadline out with [`note_client_op_progress`] each time that
/// phase makes progress. A summary-first PUT probe that never got a
/// reply makes none: that is what held the #5838 stop (see #5839).
///
/// Issue #5838: a SIGTERM caught 14 River PUTs that were 68-119 s old,
/// waiting on summary-first probes; the drain waited its full 30 s for
/// them and 8 were still running when it gave up.
///
/// Locked when an op starts and ends, about once a second per streaming
/// op while it streams, and once per 200 ms drain poll.
#[derive(Default)]
pub(crate) struct ClientOpDeadlines {
    inner: Mutex<ClientOpDeadlinesInner>,
}

#[derive(Default)]
struct ClientOpDeadlinesInner {
    next_id: u64,
    /// id -> drain deadline
    ops: std::collections::HashMap<u64, tokio::time::Instant>,
}

/// Drain window for a client op whose driver does not set one:
/// `OPERATION_TTL`, the attempt deadline of every non-streaming
/// operation. The ops the drain exists for (a `freenet-git` mirror
/// push caught by a release restart) are seconds old when the signal
/// arrives.
pub(crate) const DEFAULT_CLIENT_OP_DRAIN_WINDOW: std::time::Duration = crate::config::OPERATION_TTL;

impl ClientOpDeadlines {
    pub(crate) fn register(&self, window: std::time::Duration) -> u64 {
        let deadline = tokio::time::Instant::now() + window;
        let mut inner = self.inner.lock();
        let id = inner.next_id;
        inner.next_id += 1;
        inner.ops.insert(id, deadline);
        id
    }

    /// Push op `id`'s drain deadline out to at least `window` from now.
    /// Never pulls it in. Returns whether the op was found (production
    /// ignores it: an op that has already finished needs nothing).
    pub(crate) fn extend_from_now(&self, id: u64, window: std::time::Duration) -> bool {
        let until = tokio::time::Instant::now() + window;
        let mut inner = self.inner.lock();
        let Some(deadline) = inner.ops.get_mut(&id) else {
            return false;
        };
        if *deadline < until {
            *deadline = until;
        }
        true
    }

    /// Set op `id`'s drain deadline to exactly `window` from now, for
    /// the end of a phase whose longer window should not carry over.
    /// `now + window` is never earlier than the admission deadline as
    /// long as `window >= DEFAULT_CLIENT_OP_DRAIN_WINDOW`.
    pub(crate) fn set_from_now(&self, id: u64, window: std::time::Duration) {
        if let Some(deadline) = self.inner.lock().ops.get_mut(&id) {
            *deadline = tokio::time::Instant::now() + window;
        }
    }

    pub(crate) fn unregister(&self, id: u64) {
        self.inner.lock().ops.remove(&id);
    }

    /// The latest drain deadline among in-flight ops, if any.
    pub(crate) fn latest_deadline(&self) -> Option<tokio::time::Instant> {
        self.inner.lock().ops.values().copied().max()
    }
}

impl ClientOpGuard {
    pub(super) fn new(counter: Arc<AtomicUsize>, deadlines: Arc<ClientOpDeadlines>) -> Self {
        // Register BEFORE the counter bump: a drain that sees this op
        // through the SeqCst counter load must also find its deadline,
        // or it would treat the op as not worth waiting for. Pinned by
        // `client_op_deadline_registered_while_counted`.
        let id = deadlines.register(DEFAULT_CLIENT_OP_DRAIN_WINDOW);
        // SeqCst, not Relaxed — the increment participates in a
        // two-atomic Dekker-style handshake with `shutting_down`
        // (see `OpManager::admit_client_op`). Under a relaxed model
        // both threads could read each other's stores as stale,
        // letting a new driver spawn after the drain has completed.
        // Codex + skeptical r3 finding. The cost is negligible
        // (once per client request, not in a hot loop).
        counter.fetch_add(1, Ordering::SeqCst);
        Self {
            counter,
            deadlines,
            id,
        }
    }

    /// Handle that lets this op's driver extend its own drain deadline
    /// through [`note_client_op_progress`]. Install it with
    /// [`with_client_op_drain`] around the driver future.
    pub(crate) fn drain_handle(&self) -> ClientOpDrainHandle {
        ClientOpDrainHandle {
            deadlines: self.deadlines.clone(),
            id: self.id,
            last_noted: std::cell::Cell::new(None),
        }
    }
}

/// The in-flight client op whose driver is running on the current task,
/// for [`note_client_op_progress`].
#[derive(Clone)]
pub(crate) struct ClientOpDrainHandle {
    deadlines: Arc<ClientOpDeadlines>,
    id: u64,
    /// The deadline this task last set, so a stream's per-fragment
    /// wakeups take the shared lock only when they move it by a second.
    last_noted: std::cell::Cell<Option<tokio::time::Instant>>,
}

tokio::task_local! {
    static CLIENT_OP_DRAIN: ClientOpDrainHandle;
}

/// Run a client-op driver with its drain handle installed, so phases
/// deep in the driver can call [`note_client_op_progress`] without the
/// handle being threaded through every signature.
pub(crate) async fn with_client_op_drain<F: std::future::Future>(
    handle: ClientOpDrainHandle,
    driver: F,
) -> F::Output {
    CLIENT_OP_DRAIN.scope(handle, driver).await
}

/// Drain window for the tail of a client op after a streaming phase ends
/// (finalize, deliver the result, a blocking subscribe): the same
/// `OPERATION_TTL` a freshly admitted op gets (#5838).
pub(crate) const CLIENT_OP_TAIL_DRAIN_WINDOW: std::time::Duration = crate::config::OPERATION_TTL;

/// Minimum extra reach before a task takes the shared lock again, so a
/// fast stream's per-fragment wakeups do not each take it.
const CLIENT_OP_PROGRESS_NOTE_SPACING: std::time::Duration = std::time::Duration::from_secs(1);

/// Called by a client-op driver when a long-running phase starts or makes
/// progress: a streaming PUT attempt, a GET stream claim or assembly, or
/// the reply or completion that ends one. These can legitimately outlast
/// [`DEFAULT_CLIENT_OP_DRAIN_WINDOW`] (#5838). `window` is that phase's
/// own liveness rule: the timeout after which the phase itself would
/// declare the stream dead (a phase end uses
/// [`note_client_op_phase_end`] instead). The shutdown drain then keeps
/// waiting for the op for at least `window` from now, so it never gives
/// up on a phase sooner than the phase itself would, and stops waiting
/// once the phase has gone quiet for that long.
///
/// A call that would move the deadline less than
/// [`CLIENT_OP_PROGRESS_NOTE_SPACING`] past the last one this task made
/// is skipped; to cover that, every note reaches one spacing past
/// `window`, so the deadline is always at least `now + window`.
///
/// A no-op outside a `with_client_op_drain` scope: relay drivers share
/// the streaming code, and sub-op GETs (including the contract fetches a
/// client UPDATE or SUBSCRIBE may wait on) run on their own spawned tasks.
pub(crate) fn note_client_op_progress(window: std::time::Duration) {
    let _outside_a_client_op = CLIENT_OP_DRAIN.try_with(|h| {
        // Every note reaches one spacing further than asked, so a call the
        // throttle skips (it would have moved the deadline by less than
        // the spacing) never leaves the deadline short of `now + window`.
        let reach = window + CLIENT_OP_PROGRESS_NOTE_SPACING;
        let until = tokio::time::Instant::now() + reach;
        if h.last_noted
            .get()
            .is_some_and(|last| until < last + CLIENT_OP_PROGRESS_NOTE_SPACING)
        {
            return;
        }
        h.last_noted.set(Some(until));
        h.deadlines.extend_from_now(h.id, reach);
    });
}

/// Called when a streaming phase ends (a PUT attempt's reply, ceiling or
/// stall, a GET assembly's completion): sets the op's drain deadline to
/// [`CLIENT_OP_TAIL_DRAIN_WINDOW`] from now, replacing the phase's longer
/// window, so the tail (finalize, deliver, a blocking subscribe, or the
/// retry a rejection leads to) gets exactly the window a fresh op gets
/// (#5838). Never throttled. A no-op outside a client-op scope.
pub(crate) fn note_client_op_phase_end() {
    let _outside_a_client_op = CLIENT_OP_DRAIN.try_with(|h| {
        h.last_noted.set(Some(
            tokio::time::Instant::now() + CLIENT_OP_TAIL_DRAIN_WINDOW,
        ));
        h.deadlines.set_from_now(h.id, CLIENT_OP_TAIL_DRAIN_WINDOW);
    });
}

impl Drop for ClientOpGuard {
    fn drop(&mut self) {
        // Decrement does NOT participate in the admission handshake
        // (it announces "I'm done" to a drain that's already
        // polling). Relaxed is sufficient: the only consequence of a
        // late observation is an extra 200ms poll interval before
        // the drain notices counter==0.
        self.counter.fetch_sub(1, Ordering::Relaxed);
        // Unregister AFTER the decrement, so a counted op always has a
        // deadline. The reverse order lets a drain poll see a counted
        // op with no deadline and log that the remaining ops were
        // abandoned when this one had in fact just finished.
        self.deadlines.unregister(self.id);
    }
}

/// Remembers which `ContractCode` blobs passed [`VerifiedCode::verify`].
///
/// What is remembered is the allocation, not the hash: a blob's own `hash()` is
/// only a claim, so another blob claiming the same hash is verified for itself.
/// A `Weak` keeps the allocation's address from being reused, and not the WASM
/// bytes alive.
pub(crate) struct VerifiedCode(Mutex<lru::LruCache<CodeHash, Weak<ContractCode<'static>>>>);

impl VerifiedCode {
    const REMEMBERED: std::num::NonZeroUsize = std::num::NonZeroUsize::new(1024).unwrap();

    fn new() -> Self {
        Self(Mutex::new(lru::LruCache::sparse(Self::REMEMBERED)))
    }

    /// Whether `code` is valid WASM without debug sections whose bytes hash to
    /// `code.hash()`.
    pub(crate) fn check(&self, code: &Arc<ContractCode<'static>>) -> bool {
        self.check_with(code, Self::verify)
    }

    fn verify(code: &ContractCode<'_>) -> bool {
        crate::contract::wasm_is_valid_without_debug_sections(code.data()).is_ok()
            && CodeHash::from_code(code.data()) == *code.hash()
    }

    fn check_with(
        &self,
        code: &Arc<ContractCode<'static>>,
        verify: impl FnOnce(&ContractCode<'static>) -> bool,
    ) -> bool {
        let remembered = self
            .0
            .lock()
            .get(code.hash())
            .is_some_and(|seen| std::ptr::eq(seen.as_ptr(), Arc::as_ptr(code)));
        if remembered {
            return true;
        }
        // Not under the lock: this reads the whole WASM.
        let sound = verify(code);
        if sound {
            self.0.lock().put(*code.hash(), Arc::downgrade(code));
        }
        sound
    }
}

/// Result of looking up locally held verified WASM bytes by `CodeHash` (#5707).
#[derive(Debug)]
pub(crate) enum LocalCodeLookup {
    /// Verified WASM bytes are present locally.
    Hit(Arc<ContractCode<'static>>),
    /// This node does not hold WASM bytes for `code_hash`.
    Miss,
    /// Contract handler queue was saturated; caller should surface overload
    /// rather than reporting a false miss (`NeedCode`).
    Overloaded,
}

impl OpManager {
    // `pub(crate)` (widened from `pub(super)`) so in-crate unit tests outside
    // `crate::node` can stand up a real `OpManager` — specifically the
    // `RuntimePool` eviction→retraction test in
    // `contract::executor::runtime::pool`, which must drive
    // `RuntimePool::remove_contract` against a genuine `OpManager`. Constructor
    // only; no behavior change.
    pub(crate) fn new<ER: NetEventRegister + Clone>(
        notification_channel: EventLoopNotificationsSender,
        ch_outbound: ContractHandlerChannel<SenderHalve>,
        config: &NodeConfig,
        event_register: ER,
        connection_manager: ConnectionManager,
        result_router_tx: mpsc::Sender<(Transaction, HostResult)>,
        task_monitor: &super::background_task_monitor::BackgroundTaskMonitor,
    ) -> anyhow::Result<Self> {
        // Monotonic per-process instance id. `Relaxed` is sufficient: the only
        // requirement is uniqueness, not ordering against other memory.
        static NEXT_NODE_IDENTITY: std::sync::atomic::AtomicUsize =
            std::sync::atomic::AtomicUsize::new(1);
        let node_identity = NEXT_NODE_IDENTITY.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ring = Ring::new(
            config,
            notification_channel.clone(),
            event_register,
            config.is_gateway,
            connection_manager,
            task_monitor,
        )?;
        let ops = Arc::new(Ops::default());

        let (new_transactions, rx) = tokio::sync::mpsc::channel(100);
        let current_span = tracing::Span::current();
        let garbage_span = if current_span.is_none() {
            tracing::info_span!("garbage_cleanup_task")
        } else {
            tracing::info_span!(parent: current_span, "garbage_cleanup_task")
        };
        let connect_forward_estimator = Arc::new(RwLock::new(ConnectForwardEstimator::new()));
        let request_router = Arc::new(OnceLock::new());
        let ch_outbound = Arc::new(ch_outbound);
        let contract_waiters: Arc<
            Mutex<std::collections::HashMap<ContractInstanceId, Vec<oneshot::Sender<()>>>>,
        > = Arc::new(Mutex::new(std::collections::HashMap::new()));
        let pending_contract_fetches: Arc<DashMap<ContractInstanceId, u64>> =
            Arc::new(crate::util::compact_dashmap());
        let active_relay_get_txs: Arc<crate::util::CompactDashSet<Transaction>> = Arc::new(
            crate::util::CompactDashSet::with_shard_amount(crate::util::HOT_DASHMAP_SHARDS),
        );
        let active_relay_update_txs: Arc<crate::util::CompactDashSet<Transaction>> = Arc::new(
            crate::util::CompactDashSet::with_shard_amount(crate::util::HOT_DASHMAP_SHARDS),
        );
        let active_relay_put_txs: Arc<crate::util::CompactDashSet<Transaction>> =
            Arc::new(crate::util::CompactDashSet::new());
        let active_relay_subscribe_txs: Arc<crate::util::CompactDashSet<Transaction>> =
            Arc::new(crate::util::CompactDashSet::new());
        let active_relay_connect_txs: Arc<DashMap<Transaction, SocketAddr>> =
            Arc::new(crate::util::compact_dashmap());
        let broadcast_dedup_cache = Arc::new(crate::operations::update::BroadcastDedupCache::new());
        // The InterestManager and BroadcastDedupCache sweep draw their clock from
        // the same injectable source as HostingManager so simulations advancing
        // `hosting_time_source_override` keep dedup insertion and expiry aligned.
        let interest_time_source: crate::util::time_source::DynTimeSource = config
            .hosting_time_source_override
            .clone()
            .unwrap_or_else(|| Arc::new(InstantTimeSrc::new()));

        // Verify-soon checks of this node's own originated UPDATEs (#6143).
        // Started here so every node builder gets it; the task reaches the
        // OpManager through the ring once `attach_op_manager` has run.
        task_monitor.register(
            "verify_soon",
            GlobalExecutor::spawn(crate::operations::update::verify_soon::run_verify_soon(
                ring.clone(),
            )),
        );
        task_monitor.register(
            "broadcast_tree_lazy_offers",
            GlobalExecutor::spawn(
                crate::operations::update::broadcast_tree::run_lazy_offer_flusher(ring.clone()),
            ),
        );

        task_monitor.register(
            "garbage_cleanup",
            GlobalExecutor::spawn(
                garbage_cleanup_task(
                    rx,
                    ops.clone(),
                    ring.live_tx_tracker.clone(),
                    notification_channel.clone(),
                    result_router_tx.clone(),
                    request_router.clone(),
                    contract_waiters.clone(),
                    pending_contract_fetches.clone(),
                    active_relay_get_txs.clone(),
                    active_relay_update_txs.clone(),
                    active_relay_put_txs.clone(),
                    active_relay_subscribe_txs.clone(),
                    active_relay_connect_txs.clone(),
                    broadcast_dedup_cache.clone(),
                    interest_time_source.clone(),
                )
                .instrument(garbage_span),
            ),
        );

        // Gateways are ready immediately (peer_id set from config)
        // Regular peers become ready after first handshake
        let is_gateway = config.is_gateway;
        let peer_ready = Arc::new(AtomicBool::new(is_gateway));

        if is_gateway {
            tracing::debug!("Gateway node: peer_ready set to true immediately");
        } else {
            tracing::debug!("Regular peer node: peer_ready will be set after first handshake");
        }

        let neighbor_hosting = Arc::new(NeighborHostingManager::new());
        // `interest_time_source` was constructed above so `garbage_cleanup_task`
        // sweeps `broadcast_dedup_cache` on the exact same clock as `InterestManager`.
        // See #4642 piece A.
        let interest_manager = Arc::new(
            crate::ring::interest::InterestManager::new_with_memory_limit(
                interest_time_source,
                config.effective_memory_limit_bytes(
                    crate::ring::interest::INTEREST_DELTA_CACHE_FALLBACK_TOTAL_RAM_BYTES,
                ),
            ),
        );

        // Start background sweep task for interest expiration
        task_monitor.register(
            "interest_sweep",
            crate::ring::interest::InterestManager::start_sweep_task(interest_manager.clone()),
        );

        // Extract streaming config from NodeConfig
        let streaming_threshold = config.config.network_api.streaming_threshold;

        tracing::info!(
            streaming_threshold_bytes = streaming_threshold,
            "Streaming transport enabled for large transfers"
        );

        // Create orphan stream registry and start GC task
        let orphan_stream_registry = Arc::new(OrphanStreamRegistry::new());
        task_monitor.register(
            "orphan_stream_gc",
            OrphanStreamRegistry::start_gc_task(orphan_stream_registry.clone()),
        );

        // Bounded periodic UPDATE-propagation summary emitter (#4281). The
        // background task drains the per-contract counters and logs a single
        // INFO summary line (plus a capped number of per-contract lines) per
        // window, restoring the operator liveness signal lost to #4272's
        // DEBUG demotions without re-introducing per-event log volume. It runs
        // for the node's lifetime, so its handle is registered with the
        // BackgroundTaskMonitor rather than dropped fire-and-forget.
        let update_propagation_stats =
            Arc::new(crate::operations::update::propagation_stats::UpdatePropagationStats::new());
        task_monitor.register(
            "update_propagation_summary",
            update_propagation_stats.clone().start_summary_task(),
        );
        let configured_gateways: Vec<PeerKeyLocation> = config
            .gateways
            .iter()
            .flat_map(crate::node::InitPeerNode::peers)
            .collect();
        let bootstrap_pacer = Arc::new(Mutex::new(
            crate::operations::connect::bootstrap::BootstrapPacer::new(
                ring.connection_manager.transient_ttl(),
            ),
        ));

        Ok(Self {
            ring,
            ops,
            to_event_listener: notification_channel,
            ch_outbound,
            new_transactions,
            result_router_tx,
            connect_forward_estimator,
            peer_ready,
            is_gateway,
            contract_waiters,
            inflight_puts: Arc::new(crate::util::compact_dashmap()),
            client_put_admission: Arc::new(Default::default()),
            delegate_puts: Arc::new(Default::default()),
            contract_store_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            neighbor_hosting,
            outbound_mix: Arc::new(
                crate::node::network_bridge::outbound_message_mix::OutboundMix::new(),
            ),
            payload_mix: Arc::new(
                crate::node::network_bridge::broadcast_payload_mix::PayloadMix::new(),
            ),
            interest_manager,
            broadcast_dedup_cache,
            stream_offers: Arc::new(
                crate::operations::update::stream_offer::StreamOfferRegistry::new(),
            ),
            contract_code_cache: crate::wasm_runtime::new_code_cache(
                crate::contract::executor::SOURCE_CODE_CACHE_MAX_BYTES,
            ),
            verified_code: Arc::new(VerifiedCode::new()),
            contract_code_dir: Arc::new(OnceLock::new()),
            broadcast_tree: Arc::new(
                crate::operations::update::broadcast_tree::BroadcastTreeManager::new(),
            ),
            broadcast_coverage: Arc::new(
                crate::ring::broadcast_coverage::BroadcastCoverageStore::new(),
            ),
            verify_soon: Arc::new(crate::operations::update::verify_soon::VerifySoon::new()),
            summary_cache: Arc::new(OnceLock::new()),
            // The spacing waits on tokio time (`tokio::time::sleep`), so
            // it reads the same clock rather than the hosting override, which
            // sims advance by hand.
            broadcast_spacing: Arc::new(
                crate::node::network_bridge::broadcast_spacing::BroadcastSpacing::new(Arc::new(
                    InstantTimeSrc::new(),
                )),
            ),
            broadcast_budget: Arc::new(
                crate::node::network_bridge::broadcast_budget::BroadcastBudget::new(Arc::new(
                    InstantTimeSrc::new(),
                ))
                .with_idle_share(|| crate::transport::TRANSPORT_METRICS.cumulative_bytes_sent()),
            ),
            update_propagation_stats,
            pending_broadcasts: Arc::new(
                crate::operations::update::pending_broadcast::PendingBroadcastStore::new(),
            ),
            request_router,
            delegate_capabilities: Arc::new(OnceLock::new()),
            outbound_target_peers: Arc::new(crate::util::compact_dashmap()),
            live_bandwidth: Arc::new(parking_lot::RwLock::new(None)),
            telemetry_control: Arc::new(parking_lot::RwLock::new(None)),
            orphan_stream_registry,
            stream_progress_registry: Arc::new(StreamProgressRegistry::new()),
            attempt_hop_registry: Arc::new(
                crate::operations::route_attempt::AttemptHopRegistry::new(),
            ),
            streaming_threshold,
            gateway_backoff: Arc::new(Mutex::new(PeerConnectionBackoff::with_optional_base(
                config.connect_backoff_base,
            ))),
            connect_backoff_base: config.connect_backoff_base,
            gateway_backoff_cleared: Arc::new(tokio::sync::Notify::new()),
            bootstrap_pacer,
            blocked_addresses: config
                .blocked_addresses
                .as_ref()
                .map(|a| Arc::new(a.clone())),
            gateway_dials: Arc::new(crate::operations::bootstrap::GatewayDials::new(
                &configured_gateways,
                config.key_pair.public(),
            )),
            configured_gateways: Arc::new(configured_gateways),
            pending_contract_fetches,
            node_identity,
            active_relay_get_txs,
            piped_code: Arc::default(),
            outbound_payload_budget:
                super::outbound_budget::OutboundPayloadBudget::for_memory_limit(
                    config.effective_memory_limit_bytes(
                        super::outbound_budget::OUTBOUND_PAYLOAD_FALLBACK_TOTAL_RAM_BYTES,
                    ),
                ),
            active_relay_update_txs,
            recent_relay_update_requests: Arc::new(
                crate::operations::update::recent_requests::RecentRelayedRequests::new(),
            ),
            relay_put_stream_admission: Arc::new(
                crate::operations::put::stream_admission::RelayStreamAdmission::new(),
            ),
            relay_driver_admission: Arc::new(
                crate::operations::relay_admission::RelayDriverAdmission::new(),
            ),
            relay_connect_admission: Arc::new(
                crate::operations::relay_admission::RelayDriverAdmission::for_connect(),
            ),
            active_relay_put_txs,
            related_fetches: Arc::new(crate::contract::related_fetch::RelatedFetches::default()),
            active_relay_subscribe_txs,
            active_relay_connect_txs,
            recent_relay_connect_requests: Arc::new(
                crate::operations::update::recent_requests::RecentRelayedRequests::with_limits(
                    crate::operations::connect::CONNECT_RECENT_TX_RETENTION,
                    crate::operations::connect::CONNECT_RECENT_TX_GENERATION_CAP,
                ),
            ),
            inflight_client_ops: Arc::new(AtomicUsize::new(0)),
            inflight_client_op_deadlines: Arc::new(ClientOpDeadlines::default()),
            shutting_down: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Re-register local-hosting interest for every restored hosted contract
    /// on restart (#4780).
    ///
    /// Startup restore repopulates the hosting cache
    /// ([`Ring::load_hosting_cache`]) and the advertised-host set
    /// ([`NeighborHostingManager::initialize_from_hosting_cache`]), but NOT the
    /// [`InterestManager`](crate::ring::interest::InterestManager). Both the
    /// client-GET serve gate (`client_events::should_serve_local_copy`, which
    /// keys on `InterestManager::has_local_interest`) AND the InterestSync
    /// anti-entropy heartbeat (`node::handle_interest_sync_message`, which keys
    /// on `has_local_interest` / `get_matching_contracts` — i.e. the interest
    /// hash index) read the InterestManager. So without this call a restored,
    /// still-hosted contract silently fell out of BOTH local serving and
    /// anti-entropy: after a restart with connections re-established (so the
    /// serve gate's `connection_count == 0` escape hatch no longer applies) and
    /// no live subscription, every subsequent client GET routed the whole
    /// request through the network (slow), and the copy never re-joined the
    /// update mesh. serve-DURING (`hosting-invariants.md` invariant 1) requires
    /// the reverse: serve the local copy immediately and re-link it in the
    /// background.
    ///
    /// Registering `hosting = true` (the same reason the GET/PUT host-formation
    /// paths register on first cache) is exactly what restores both: the serve
    /// gate answers locally, and the contract re-enters the interest index so
    /// the ~5-min InterestSync heartbeat heals it and neighbors learn we
    /// co-host it (live fan-out).
    ///
    /// Register-after-state (#4782): a restored key whose state is NOT on disk
    /// is skipped, so we never create a phantom interested-but-stateless entry
    /// (#4440).
    ///
    /// **Backend scope of the state gate.** `Ring::contract_state_present` is a
    /// REAL state-store existence check only on the **redb** backend (the
    /// production default): it looks the key up in `ReDb`'s in-memory index
    /// of the state table. On the **sqlite** backend, and whenever the storage handle
    /// is unset, it conservatively returns `true` — the same conservative shape
    /// as the #4610 summarize gate and #4782 register-after-state. So on sqlite
    /// a restored *metadata-only* key with no on-disk state WOULD be registered
    /// here. That is:
    /// - **pre-existing and shared** with the summarize gate, not introduced by
    ///   this method;
    /// - **moot in production**, which runs redb and sets the storage handle
    ///   (`set_hosting_storage`) before this call, so the check is real; and
    /// - **never a mis-serve**: the client-GET serve gate still requires
    ///   `local_satisfies_request` (valid state actually present), so a
    ///   stateless-but-interested entry can enroll in anti-entropy but can
    ///   never cause a read to be answered from absent state.
    ///
    /// Tightening the shared `contract_state_present` gate to a real check on
    /// sqlite is a whole-system change out of scope here (tracked separately);
    /// do NOT special-case it in this method.
    ///
    /// Returns the number of contracts for which interest was (re-)registered.
    pub(crate) fn rehydrate_local_hosting_interest(&self) -> usize {
        let mut rehydrated = 0usize;
        for key in self.ring.hosting_contract_keys() {
            if self.ring.contract_state_present(&key) {
                self.interest_manager.register_local_hosting(&key);
                rehydrated += 1;
            }
        }
        if rehydrated > 0 {
            tracing::info!(
                rehydrated,
                "Rehydrated local-hosting interest for restored contracts on restart (#4780)"
            );
        }
        rehydrated
    }

    /// Cloneable handle to the shutting-down flag. Used by
    /// `ShutdownHandle` to flip the gate before starting the drain
    /// wait. Callers checking the flag should use
    /// [`OpManager::admit_client_op`] instead of reading directly,
    /// because the check-then-bump shape has a TOCTOU window that
    /// `admit_client_op` closes.
    pub(crate) fn shutting_down_handle(&self) -> Arc<AtomicBool> {
        self.shutting_down.clone()
    }

    /// Bump the in-flight client-op counter without checking the
    /// admission gate. **Do not call from `start_client_*` paths** —
    /// use [`OpManager::admit_client_op`] there so the gate check
    /// and counter bump are atomic. Kept module-private for the
    /// `admit_client_op` implementation.
    fn client_op_guard(&self) -> ClientOpGuard {
        ClientOpGuard::new(
            self.inflight_client_ops.clone(),
            self.inflight_client_op_deadlines.clone(),
        )
    }

    /// Atomically check the shutdown admission gate AND bump the
    /// in-flight client-op counter in a single operation. Returns
    /// `None` if the node is shutting down (counter NOT bumped, no
    /// spawn should follow).
    ///
    /// # The race we close
    ///
    /// Prior shape (`if is_shutting_down() { return Err; } let g =
    /// client_op_guard();`) had a TOCTOU window: the gate check
    /// could observe `false`, then `ShutdownHandle` could set the
    /// gate AND read the still-zero counter AND return from the
    /// drain (the drain has an `initial == 0` fast path) all before
    /// the caller bumped the counter. The driver would then spawn
    /// into a node that has already past the drain. Codex r2.
    ///
    /// Fix is bump-first-then-check: increment the counter, then
    /// check the gate. If the gate is set, drop the guard (auto-
    /// decrement) and return `None`. From the
    /// `ShutdownHandle::shutdown` side, any drain `load` that
    /// happens-after our `fetch_add` observes `counter > 0` and the
    /// drain waits.
    ///
    /// # Why SeqCst
    ///
    /// The two participating atomics (`shutting_down`,
    /// `inflight_client_ops`) form a two-variable Dekker-style
    /// handshake. `Relaxed` does NOT establish a happens-before edge
    /// across distinct atomic locations — both threads could
    /// observe each other's writes as stale, letting a new driver
    /// spawn after the drain completed. **All four sites that
    /// participate in the handshake MUST use `SeqCst`**:
    ///
    /// 1. `ClientOpGuard::new` — `counter.fetch_add(SeqCst)`
    /// 2. `OpManager::admit_client_op` — `shutting_down.load(SeqCst)`
    /// 3. `ShutdownHandle::shutdown` Phase 1 —
    ///    `shutting_down.store(true, SeqCst)`
    /// 4. `ShutdownHandle::wait_for_drain` —
    ///    `counter.load(SeqCst)` (BOTH the `initial` read and
    ///    every poll-loop read)
    ///
    /// Source-grep pin `seqcst_used_for_admission_handshake_atomics`
    /// catches any accidental downgrade. Codex r3 + skeptical r3.
    ///
    /// # Behavioural side effects
    ///
    /// If the gate is set AFTER our bump but BEFORE our check, the
    /// drain observes our transient bump and waits. We then drop
    /// the guard; the next 200ms poll sees `0` and proceeds.
    /// Worst-case extra latency per racing reject is one poll
    /// interval.
    ///
    /// Pair with `move`-ing the guard into the spawned `run_client_*`
    /// future so the counter tracks the driver task, not the
    /// synchronous `start_client_*` caller. See [`ClientOpGuard`] for
    /// the broader shutdown-drain contract.
    pub(crate) fn admit_client_op(&self) -> Option<ClientOpGuard> {
        // Order matters: bump BEFORE check. Reversing this re-opens
        // the Codex r2 TOCTOU. The source-grep pin
        // `admit_client_op_bumps_before_checking_gate` rejects the
        // reversed order at CI time.
        let guard = self.client_op_guard();
        if self.shutting_down.load(Ordering::SeqCst) {
            // Drop decrements the counter back to whatever it was.
            // The drain may observe the transient bump on a poll —
            // acceptable: it waits one extra interval, then sees the
            // counter clear on the next poll. Correct, never starves.
            drop(guard);
            return None;
        }
        Some(guard)
    }

    /// Cloneable handle to the in-flight client-op counter. Used by
    /// `ShutdownHandle` to read the counter from a separate task
    /// without holding an `Arc<OpManager>` across the drain wait.
    pub(crate) fn inflight_client_ops_handle(&self) -> Arc<AtomicUsize> {
        self.inflight_client_ops.clone()
    }

    /// Cloneable handle to the in-flight client ops' drain deadlines,
    /// read by the shutdown drain alongside the counter (#5838).
    pub(crate) fn inflight_client_op_deadlines_handle(&self) -> Arc<ClientOpDeadlines> {
        self.inflight_client_op_deadlines.clone()
    }

    /// Set once by the executor pool; later calls are ignored.
    pub(crate) fn set_delegate_capabilities(
        &self,
        caps: &Arc<crate::contract::delegate_capabilities::DelegateCapabilities>,
    ) {
        if self
            .delegate_capabilities
            .set(Arc::downgrade(caps))
            .is_err()
        {
            tracing::debug!("delegate capabilities already set; ignoring repeat wiring");
        }
    }

    pub(crate) fn delegate_capabilities(
        &self,
    ) -> Option<Arc<crate::contract::delegate_capabilities::DelegateCapabilities>> {
        self.delegate_capabilities
            .get()
            .and_then(std::sync::Weak::upgrade)
    }

    /// Wire this node's live upload bandwidth cap controller (#6375).
    pub(crate) fn set_live_bandwidth(
        &self,
        control: Arc<crate::transport::live_bandwidth::LiveBandwidthControl>,
    ) {
        *self.live_bandwidth.write() = Some(control);
    }

    /// Return this node's live upload bandwidth cap controller, if wired.
    pub(crate) fn live_bandwidth(
        &self,
    ) -> Option<Arc<crate::transport::live_bandwidth::LiveBandwidthControl>> {
        self.live_bandwidth.read().clone()
    }

    /// Wire this node's dashboard telemetry preference controller (#6516).
    pub(crate) fn set_telemetry_control(
        &self,
        control: Arc<crate::tracing::telemetry::TelemetryControl>,
    ) {
        *self.telemetry_control.write() = Some(control);
    }

    /// Return this node's dashboard telemetry preference controller, if wired.
    pub(crate) fn telemetry_control(
        &self,
    ) -> Option<Arc<crate::tracing::telemetry::TelemetryControl>> {
        self.telemetry_control.read().clone()
    }

    /// Set the request router for cleaning up stale entries when operations complete.
    ///
    /// This is called from client_event_handling after the request_router is created.
    /// Without this, completed operations leave stale entries in the request router's
    /// resource_to_transaction map, causing subsequent requests to hang forever.
    pub fn set_request_router(&self, router: Arc<RequestRouter>) {
        if self.request_router.set(router).is_err() {
            tracing::warn!("Request router already set - ignoring duplicate set");
        }
    }

    /// Send a result to the client via the result router.
    ///
    /// Uses try_send to avoid blocking the caller (which may be the node
    /// event loop). If the result router channel is full, the result is
    /// dropped and the client will see a timeout.
    pub(crate) fn send_client_result(&self, tx: Transaction, host_result: HostResult) {
        if let Err(err) = self.result_router_tx.try_send((tx, host_result)) {
            tracing::error!(
                %tx,
                error = %err,
                "failed to dispatch operation result to client \
                 (result router channel full or closed)"
            );
            return;
        }

        if let Err(err) = self
            .to_event_listener
            .notifications_sender
            .try_send(Either::Right(NodeEvent::TransactionCompleted(tx)))
        {
            tracing::warn!(
                %tx,
                error = %err,
                "failed to notify event loop about transaction completion"
            );
        }
    }

    /// Wake a parked op whose awaited `peer` was just pruned (#4313).
    ///
    /// Emits `NodeEvent::TransactionOrphaned`; the event-loop handler
    /// delivers `WaiterReply::PeerDisconnected` into the waiter channel
    /// *before* dropping the sender, so the parked driver reads the cause
    /// deterministically — no side registry, no race. Best-effort and
    /// non-blocking (runs on the event loop, where `send().await` could
    /// deadlock): a dropped event under backpressure leaves the driver to
    /// its `OPERATION_TTL` fallback (#4154). See
    /// [`notify_orphaned_transaction_on`] for the underlying send logic.
    pub(crate) fn notify_orphaned_transaction(&self, tx: Transaction, peer: SocketAddr) {
        notify_orphaned_transaction_on(&self.to_event_listener.notifications_sender, tx, peer);
    }

    /// Timeout for sending notifications to the event loop.
    /// If the channel is full for this long, the event loop is stuck and sending will never succeed.
    ///
    /// `pub(crate)` so the renewal outer-cancel deadline in
    /// [`crate::ring::Ring`] can reserve enough headroom for a worst-case
    /// backpressured `release_pending_op_slot` cleanup (issue #4350).
    pub(crate) const NOTIFICATION_SEND_TIMEOUT: Duration = Duration::from_secs(30);

    // `notify_op_change` (legacy state-machine re-entry primitive)
    // is gone: every op routes outbound messages through
    // `op_execution_sender` and owns its state in task locals.

    // An early, fast path, return for communicating events in the node to the main message handler,
    // without any transmission in the network whatsoever and avoiding any state transition.
    //
    // Useful when we want to notify connection attempts, or other events that do not require any
    // network communication with other nodes.
    pub async fn notify_node_event(&self, msg: NodeEvent) -> Result<(), OpError> {
        tracing::debug!(event = %msg, "notify_node_event: queuing node event");
        notify_node_event_on(
            self.to_event_listener.notifications_sender(),
            Self::NOTIFICATION_SEND_TIMEOUT,
            msg,
        )
        .await
    }

    /// Non-blocking variant of [`Self::notify_node_event`] for best-effort
    /// broadcast / heartbeat events whose loss is recoverable.
    ///
    /// Use when:
    ///   1. The caller would otherwise block the WASM commit / executor
    ///      path on the event-loop notification channel (issue #4145: a
    ///      30-second `notify_node_event(...).await` from `runtime.rs` on
    ///      every UPDATE was the primary back-pressure path that wedged
    ///      both nova and vega gateways on 2026-05-24).
    ///   2. Dropping the broadcast is acceptable — typically because a
    ///      subsequent state apply, periodic renewal, or summary-mismatch
    ///      `SyncStateToPeer` round will cover the missed signal.
    ///
    /// Returns `Ok(())` when the event was enqueued and
    /// `Err(OpError::NotificationError)` (after logging at warn level)
    /// when the channel was full or closed. **Callers should treat the
    /// error as advisory and continue.**
    pub fn try_notify_node_event(&self, msg: NodeEvent) -> Result<(), OpError> {
        tracing::debug!(event = %msg, "try_notify_node_event: queuing node event (non-blocking)");
        // #6143: a dropped fan-out or heal is a whole UPDATE that never left
        // this node, and the drop below logs at debug only. Count it in the
        // propagation summary so release builds can see it.
        let dropped_event = propagation_drop_event(&msg);
        // The events for which the event loop would take #5147 coverage.
        let takes_coverage = if let NodeEvent::BroadcastStateChange {
            key,
            is_retry: false,
            is_reemit: false,
            ..
        } = &msg
        {
            Some(*key.id())
        } else {
            None
        };
        let result = try_notify_node_event_on(
            self.to_event_listener.notifications_sender(),
            self.to_event_listener.notification_channel_pending(),
            self.to_event_listener.notifications_sender().capacity(),
            msg,
        );
        if result.is_err() {
            if let Some((contract, ev)) = dropped_event {
                crate::operations::update::propagation_stats::record_propagation_event(
                    self, &contract, ev,
                );
            }
            // The fan-out this event asked for will never run. Say so, or the
            // store waits for it, and a later relayed update can skip peers
            // that never got this state.
            if let Some(contract) = takes_coverage {
                self.broadcast_coverage.fan_out_dropped(&contract);
            }
        }
        result
    }

    /// Register a write whose fan-out must reach every co-host, because nobody
    /// is known to have it already (#5147).
    ///
    /// Hold the guard across the write and `keep()` it if the state changed.
    /// Without it, the write's fan-out can take the covered list of a relayed
    /// update in flight for the same contract, and skip peers that never got
    /// this write.
    pub(crate) fn register_local_write(
        &self,
        key: &ContractKey,
    ) -> crate::ring::broadcast_coverage::CoverageRegistration<'_> {
        crate::ring::broadcast_coverage::CoverageRegistration::new(
            &self.broadcast_coverage,
            *key.id(),
            crate::ring::broadcast_coverage::BroadcastOrigin::local(),
        )
    }

    // The blocking `notify_node_event` is still used by callers that
    // require delivery (or, in the case of `announce_contract_hosted`,
    // need a delivery error rather than silent drop because the caller
    // has already consumed a one-shot transition). See
    // `try_notify_node_event` and `.claude/rules/channel-safety.md` for
    // the broader pattern.

    /// Re-broadcast a fresh-contract state that earlier found no targets, now
    /// that the first viable broadcast target for `key` has appeared.
    ///
    /// Issue #4359: a never-before-seen contract id loses the race between the
    /// broadcast give-up window (~6 s) and the much slower interest/
    /// subscription/proximity resolve. When the broadcast handler gives up it
    /// records the contract in [`Self::pending_broadcasts`]. This is called on the
    /// **first viable-target signal** for the contract — see the call-site list
    /// in the trigger-completeness note below — so the deferred state is
    /// re-emitted as a `BroadcastStateChange { is_retry: false, is_reemit: true }`,
    /// which now finds the just-appeared target and propagates.
    ///
    /// ## State is read at flush time
    ///
    /// [`Self::pending_broadcasts`] holds only the contract id and the stash
    /// time, never state bytes (#5551). This re-reads the **current** local
    /// state for the contract and broadcasts that, so a newer locally-applied
    /// UPDATE is never clobbered. If the contract is no longer held locally
    /// the broadcast is skipped and counted (a node must not re-serve a copy it
    /// no longer hosts).
    ///
    /// ## Trigger completeness (issue #4359 re-review, MUST-FIX 1)
    ///
    /// Since #4642 step 9, `get_broadcast_targets_update` resolves targets from
    /// a SINGLE source — the proximity cache of advertised co-hosts (Source 1).
    /// The *first viable target* for a cold id therefore appears when a
    /// connected neighbor newly announces it hosts one of our contracts:
    ///
    /// * **Source 1 — proximity cache** (`neighbors_with_contract`):
    ///   - `node.rs` NeighborHosting overlap path, when a neighbor newly
    ///     announces hosting one of our contracts (the neighbor just became a
    ///     `neighbors_with_contract` target) — live, or reconciled by the
    ///     ~5-min InterestSync anti-entropy heartbeat
    ///     (`ring.rs::interest_heartbeat`, #4722).
    ///
    /// The interest-registration flush sites remain wired even though an
    /// interest-only peer is no longer a broadcast target (Source 2 was removed
    /// in #4642 step 9): a flush that finds no Source-1 target simply re-stashes
    /// or lets the entry expire — harmless and cheap, and it keeps the eager
    /// #4359 wakeup for the case where an interest registration coincides with
    /// the peer's advertisement. Those sites are (`register_peer_interest`
    /// is_new):
    ///   - `subscribe::register_downstream_subscriber` (downstream subscriber)
    ///   - `subscribe::finalize_originator_subscribe` (originator upstream)
    ///   - `get::op_ctx_task` remote GET `subscribe=false` (requester interest)
    ///   - `node.rs` Interests / Summaries interest-sync handlers
    ///
    /// That set is the complete first-viable-target signal: a never-seen id can
    /// only gain a broadcast target by a connected neighbor announcing it hosts
    /// the id (Source 1). The give-up path itself also re-checks targets
    /// immediately after stashing (`pending_broadcast_stash_recheck`) to close
    /// the stash-after-flush race. A grep pin test
    /// (`pending_broadcast_flush_wired_at_all_interest_sites`) guards against a
    /// future `register_peer_interest` call site forgetting the flush.
    ///
    /// Best-effort via [`Self::try_notify_node_event`]: if the channel is full
    /// the id is re-stashed for the next signal. No-op (no read, no emit)
    /// when nothing is pending for the contract — the overwhelmingly common
    /// case, kept cheap by checking membership before any contract-handler read.
    pub(crate) async fn flush_pending_broadcast_on_interest(&self, key: &ContractKey) {
        flush_pending_broadcast_on_interest_on(
            &self.pending_broadcasts,
            self.to_event_listener.notifications_sender(),
            self.to_event_listener.notification_channel_pending(),
            self.to_event_listener.notifications_sender().capacity(),
            key,
            // Live read of the CURRENT local state, evaluated lazily so the
            // fast path (nothing stashed) never touches the contract handler.
            || self.read_current_contract_state(key),
        )
        .await;
    }

    /// Read the current local state for `key` from the contract handler. Used
    /// by the #4359 deferred re-broadcast flush, which stores no state bytes.
    /// Only a handler answer of "no state" is [`StateRead::NotHeld`]; a timeout,
    /// queue refusal, dropped channel or store error is [`StateRead::Error`],
    /// which the flush treats as transient.
    async fn read_current_contract_state(&self, key: &ContractKey) -> StateRead {
        use crate::contract::ContractHandlerEvent;
        match self
            .notify_contract_handler(ContractHandlerEvent::GetQuery {
                instance_id: *key.id(),
                return_contract_code: false,
            })
            .await
        {
            Ok(ContractHandlerEvent::GetResponse {
                response: Ok(store_response),
                ..
            }) => match store_response.state {
                Some(state) => StateRead::Held(state),
                None => StateRead::NotHeld,
            },
            _ => StateRead::Error,
        }
    }

    /// Get all active subscriptions.
    /// In the simplified lease-based model, this returns contracts we're actively subscribed to.
    /// Note: We no longer track per-contract subscriber lists.
    pub fn get_network_subscriptions(&self) -> Vec<(ContractKey, Vec<PeerKeyLocation>)> {
        // Return contracts we're subscribed to with an empty peer list
        // (no longer tracking individual subscribers in the new model)
        self.ring
            .get_subscribed_contracts()
            .into_iter()
            .map(|contract_key| (contract_key, Vec::new()))
            .collect()
    }

    /// Build a [`reconcile::ReconcileInputs`] snapshot for `contract` from live
    /// node state (keystone step-2, #4642, shadow-mode wiring), or `None` when
    /// the snapshot would be DISTANCE-BLIND and therefore unmeasurable.
    ///
    /// Reads the live maps ONCE into plain values so `reconcile` stays a pure
    /// function. Behavior-preserving: this only reads state; it drives nothing.
    /// Hosting is binary — `state_present` is `true` only when this peer holds
    /// the FULL contract (code + params + state), never a partial tier.
    ///
    /// Returns `None` when our OWN ring location is unknown (startup / no observed
    /// address yet): without it the distance-derived fields — the computed
    /// upstream, the verified-root check, and the strict-farther downstream gate —
    /// are ALL unmeasurable. Defaulting the strict gate in that state would MASK
    /// the mutual-co-host divergence the telemetry exists to reveal, so the caller
    /// SKIPS the shadow comparison for that contract this tick rather than
    /// recording noise. A later flip-time builder must handle unknown-location
    /// explicitly (e.g. defer the reconcile), never count-all.
    pub(crate) fn build_reconcile_inputs(
        &self,
        contract: &ContractKey,
    ) -> Option<reconcile::ReconcileInputs> {
        // Distance-blind guard: resolve our own location once up front; if it is
        // unknown the whole snapshot is unmeasurable (see doc above).
        let my_location = self.ring.connection_manager.own_location().location()?;

        let instance_id = *contract.id();
        let hosting_neighbors = self
            .neighbor_hosting
            .neighbors_with_contract_id(&instance_id);
        let computed_upstream = self
            .ring
            .most_keyward_hosting_neighbor(&instance_id, &hosting_neighbors);

        Some(reconcile::ReconcileInputs {
            computed_upstream,
            has_local_client: self.ring.has_client_subscriptions(contract),
            has_farther_downstream_subscriber: self
                .has_farther_downstream_subscriber(contract, my_location),
            // Recent local GET/PUT access is REAL demand (invariant 3): a
            // read-only / PUT-only contract (River UI container, web/UI
            // containers) has no subscription, so without this the collapse
            // gate would tear it out of the update mesh. The renewal gate
            // (`reconcile_wants_renewal`) reads the same signal itself.
            has_recent_local_client_access: self.ring.has_recent_local_client_access(contract),
            state_present: self.ring.contract_state_present(contract),
            is_subscribed: self.ring.is_subscribed(contract),
            is_advertised: self.neighbor_hosting.is_hosted_locally(contract),
            is_verified_root: self.ring.is_subscription_root(contract),
            // STEP-3 / piece-D hook: no on-`main` source for the acquiring-
            // transient state yet (`spawn_host_state_sync_retry` is a piece-D
            // addition), so this is always false in shadow mode. See
            // `ReconcileInputs::actively_acquiring`.
            actively_acquiring: false,
        })
    }

    /// Whether at least one lease-valid downstream subscriber is STRICTLY FARTHER
    /// from the contract key than this peer — the piece-D H2 interest gate.
    ///
    /// `my_location` is this peer's ring location, resolved ONCE by the caller
    /// ([`build_reconcile_inputs`](Self::build_reconcile_inputs), which returns
    /// `None` and skips the whole comparison when it is unknown). Resolves each
    /// lease-valid downstream subscriber to its location and keeps only those
    /// strictly farther from the key than us (the closer/upstream peer is
    /// EXCLUDED, so mutual co-hosts cannot perpetuate each other's leases; see
    /// [`has_strictly_farther`]). The distance filter uses EXACT `Distance`
    /// ordering, never epsilon `==`.
    fn has_farther_downstream_subscriber(
        &self,
        contract: &ContractKey,
        my_location: Location,
    ) -> bool {
        let subscribers = self.ring.downstream_subscriber_peers(contract);
        if subscribers.is_empty() {
            return false;
        }
        // A leaf is never anyone's upstream, so it depends on us wherever its
        // address would place it (#7074).
        let connections = &self.ring.connection_manager;
        if subscribers
            .iter()
            .any(|peer| connections.is_leaf_key(&peer.0))
        {
            return true;
        }
        let contract_location = Location::from(contract);
        let my_distance: Distance = my_location.distance(contract_location);
        // A subscriber we can't currently resolve to a connected location (it
        // disconnected but its lease has not expired) is skipped, not assumed
        // farther. Known dilution edge: the case the strict filter targets — a
        // CONNECTED closer co-host that is our upstream — always resolves, so
        // skipping stragglers is safe.
        let subscriber_distances = subscribers.iter().filter_map(|peer| {
            self.ring
                .connection_manager
                .get_peer_by_pub_key(&peer.0)
                .and_then(|pkl| pkl.location())
                .map(|loc| loc.distance(contract_location))
        });
        has_strictly_farther(my_distance, subscriber_distances)
    }

    /// Reconcile-controller FLIP of the RENEWAL-site interest gate (#4642
    /// keystone, sub-task 3 "the flip"; demand-driven-hosting design doc §5a).
    ///
    /// This is the first driver-backed reconcile decision: it no longer records a
    /// shadow divergence, it DRIVES. Given a contract the renewal loop is about to
    /// renew, it reads the demand signals from the live maps in the same tick that
    /// spawns the renewal (the TOCTOU revalidation guard) and
    /// applies the controller's interest gate [`reconcile::in_demand`] =
    /// design §5a `contract_in_use`: renew iff a **local client**, a
    /// **STRICTLY-farther** downstream subscriber (piece D: a downstream counts
    /// only when strictly farther from the key, so two mutual co-hosts cannot renew
    /// each other forever), OR **recent local GET/PUT access** (invariant 3:
    /// reads/PUTs are permanent demand — a read-only / PUT-only contract like the
    /// River UI container must stay renewed even without a subscription) depends on
    /// this peer hosting.
    ///
    /// Returns `false` when the contract is no longer `contract_in_use` under that
    /// strict gate. The renewal loop then SKIPS the spawn; the lease lapses and the
    /// chain collapses inward. This is the load-bearing piece-D behavior:
    /// **non-renewal IS the collapse primitive** (§5a), so live subscriptions track
    /// ACTIVE demand rather than accumulated cache — the #3763 renewal-storm fix.
    /// The previous (ANY-downstream, renew-everything) gate is what
    /// `contracts_needing_renewal` still uses to build the candidate set; this
    /// narrows it to the strict gate at drive time. It gates on DEMAND only, never
    /// on lease/upstream/root state, so an in-use keyward root (or a peer still
    /// acquiring its first lease) renews too — dropping those would strand a
    /// demanded contract's lease.
    ///
    /// Fails **SAFE** (`true`, keep renewing) when the snapshot is distance-blind
    /// (own ring location unknown at startup): collapsing a chain on an
    /// unmeasurable snapshot is exactly the last-holder-on-a-stale-snapshot bug the
    /// spec's at-emission-revalidation hardening exists to prevent. Behavior at
    /// startup is therefore unchanged (renew everything in the set).
    ///
    /// # Per-contract rate cap
    ///
    /// The renewal wire action is already per-contract rate-capped by the two gates
    /// the loop applies before this one: `can_request_subscription` (per-contract
    /// exponential backoff) and `mark_subscription_pending` (blocks a second
    /// concurrent renewal for the same contract until the prior one's guard
    /// releases). Those ARE the "per-contract wire-action rate cap" the spec's
    /// reconcile hardening requires for the driven renewal, so this flip adds no
    /// redundant cap. (A dedicated cap is still owed for the destructive
    /// `Unsubscribe` wire action when it is later flipped, since that path does not
    /// pass through `can_request_subscription`.)
    pub(crate) fn reconcile_wants_renewal(&self, contract: &ContractKey) -> bool {
        let Some(my_location) = self.ring.connection_manager.own_location().location() else {
            // Distance-blind: never collapse a chain on a blind read.
            return true;
        };
        // The controller's interest gate (design §5a `contract_in_use`). This
        // wrapper only supplies the three demand signals; the decision lives in
        // the pure reconcile core. It builds no `ReconcileInputs`: the other
        // fields play no part here and cost extra lookups per contract, while the
        // renewal loop runs this for every due candidate (#5564).
        reconcile::in_demand(
            self.ring.has_client_subscriptions(contract),
            || self.ring.has_recent_local_client_access(contract),
            || self.has_farther_downstream_subscriber(contract, my_location),
        )
    }

    /// Whether a lease that just expired was still needed (#5564): a local
    /// client or a strictly farther downstream subscriber depended on it. A
    /// lease held only by closer co-hosts is meant to lapse (that is how a
    /// chain collapses), so it does not count. Neither does recent local
    /// GET/PUT access alone: `contracts_needing_renewal` does not renew such a
    /// lease ahead of expiry, it re-subscribes the contract afterwards. (With a
    /// closer downstream as well it is renewed ahead, and its lapse goes
    /// uncounted.) A
    /// banned contract is never renewed, so its lease does not count either.
    pub(crate) fn lapsed_lease_was_needed(&self, contract: &ContractKey) -> bool {
        if self.ring.contract_ban_list.is_banned(contract.id()) {
            return false;
        }
        self.ring.has_client_subscriptions(contract)
            || self
                .ring
                .connection_manager
                .own_location()
                .location()
                .is_some_and(|mine| self.has_farther_downstream_subscriber(contract, mine))
    }

    /// Reconcile-controller FLIP of the COLLAPSE-site interest gate (keystone P6,
    /// #4642; design doc §5a / §6). The exact INVERSE of
    /// [`reconcile_wants_renewal`](Self::reconcile_wants_renewal): whether the
    /// active teardown (`send_unsubscribe_upstream`) should fire for this contract.
    ///
    /// The three collapse-decision sites — the maintenance loop's downstream-expiry
    /// teardown (`Ring::recover_orphaned_subscriptions`), the client-disconnect
    /// teardown (`client_events`), and the inbound-unsubscribe teardown
    /// (`subscribe::handle_unsubscribe_inbound`) — now gate on THIS instead of the
    /// legacy ANY-downstream `Ring::should_unsubscribe_upstream` predicate. It
    /// builds a FRESH [`reconcile::ReconcileInputs`] snapshot AT EMISSION time and
    /// applies the controller's interest gate [`reconcile::wants_collapse`] =
    /// `!contract_in_use`: tear down iff NO local client AND NO **STRICTLY-farther**
    /// downstream subscriber (piece D: a downstream counts only when strictly
    /// farther from the key, so two mutual co-hosts cannot perpetuate each other's
    /// leases forever — the #3763 hollow-relay-storm fix). The teardown it gates
    /// still drives the wire `Unsubscribe` toward the **STORED** `is_upstream`
    /// upstream (the narrow flip KEEPS the stored flag; see
    /// `send_unsubscribe_upstream`).
    ///
    /// Fails **SAFE** (`false`, DO NOT collapse) when the snapshot is distance-blind
    /// (own ring location unknown at startup) — the mirror of
    /// `reconcile_wants_renewal`'s fail-safe (which keeps renewing): neither ever
    /// tears a chain down on an unmeasurable snapshot. Because renewal keeps
    /// renewing AND collapse does not fire while distance-blind, the contract simply
    /// stays hosted through startup, unchanged from prior behavior.
    ///
    /// Relative to the recent-access-aware baseline below, the strict gate is a
    /// SUPERSET of the legacy gate (`!has_any_downstream ⟹ !has_farther_downstream`),
    /// so it can only collapse MORE, never less — it never leaks a chain the legacy
    /// predicate would have cleaned up. The only added collapses are the
    /// mutual-co-host case the strict gate targets, which v0.2.93 shadow measured at
    /// ~0% divergence from the legacy predicate (the "collapse diff" ship-gate
    /// falsifier). Recent local GET/PUT access is a demand term (invariant 3) shared
    /// by BOTH gates: it holds a read-only / PUT-only contract open, so relative to
    /// the raw subscriptions-only `should_unsubscribe_upstream` the gate collapses
    /// LESS for such contracts. That term is factored out of the divergence counter
    /// (the baseline ANDs in `!has_recent_local_client_access`) so the counter still
    /// isolates the strict-farther difference.
    ///
    /// # Post-flip legibility counter
    ///
    /// Records how often the driven strict-farther gate DISAGREES with the legacy
    /// predicate it replaced (the "collapse diff" ship-gate falsifier, ~0% in
    /// v0.2.93 shadow), so the metric stays legible in `router_snapshot` telemetry
    /// after the flip — repurposed exactly as the RENEWAL counter was. The `site`
    /// argument preserves the pre-flip per-site counter mapping: the maintenance-loop
    /// and client-disconnect teardowns record on `Collapse` (both went through
    /// `send_unsubscribe_upstream`'s `Collapse` shadow before the flip), the
    /// inbound-unsubscribe teardown records on `InboundUnsubscribe` (its own
    /// focused-`Collapse` shadow before the flip). Skips recording (like the shadow
    /// builder) when distance-blind, to avoid noise.
    pub(crate) fn reconcile_wants_collapse(
        &self,
        contract: &ContractKey,
        site: crate::node::network_status::ReconcileShadowSite,
    ) -> bool {
        let Some(inputs) = self.build_reconcile_inputs(contract) else {
            // Distance-blind snapshot: never actively tear down a chain on a blind
            // read (fail SAFE = do not collapse). Do not record — no measurable
            // comparison exists at startup (mirrors the shadow builder's skip).
            return false;
        };
        let wants = reconcile::wants_collapse(&inputs);

        // Post-flip legibility: measure the driven strict-farther gate against the
        // legacy ANY-downstream predicate it replaced (the "collapse diff"
        // ship-gate falsifier, ~0% in v0.2.93 shadow). Recorded on the SAME per-site
        // counter the pre-flip shadow used, so the metric is continuous across the
        // flip. The recent-GET/PUT-access demand term (invariant 3) is factored out
        // of BOTH sides (`&& !has_recent_local_client_access`) so this counter keeps
        // isolating the ONE difference it measures — strict-farther vs ANY-downstream
        // — rather than double-counting the read/PUT demand both gates now honor.
        let legacy = self.ring.should_unsubscribe_upstream(contract)
            && !self.ring.has_recent_local_client_access(contract);
        let divergence = if wants != legacy {
            reconcile::ReconcileActionDivergence {
                collapse: true,
                ..Default::default()
            }
        } else {
            reconcile::ReconcileActionDivergence::default()
        };
        crate::node::network_status::record_reconcile_shadow_comparison(site, divergence);
        if wants != legacy {
            tracing::debug!(
                contract = %contract,
                ?site,
                reconcile_wants_collapse = wants,
                legacy_should_unsubscribe = legacy,
                "collapse gate: driven strict-farther gate disagrees with legacy \
                 ANY-downstream predicate (#4642 P6 flip; expected ~0%)"
            );
        }
        wants
    }

    /// Send an Unsubscribe message to the upstream peer for a contract — the
    /// interest-gated COLLAPSE teardown.
    ///
    /// Finds the upstream peer from the interest manager, resolves its address,
    /// and sends a fire-and-forget Unsubscribe message via the operation routing
    /// mechanism. Also removes the local active subscription and interest tracking.
    ///
    /// FLIP (keystone P6, #4642): the DECISION to fire this teardown is now driven
    /// by the reconcile controller — every caller gates on
    /// [`reconcile_wants_collapse`](Self::reconcile_wants_collapse) (`!contract_in_use`,
    /// the strict-farther interest gate), replacing the legacy ANY-downstream
    /// `should_unsubscribe_upstream`. The UPSTREAM IDENTITY, however, stays on the
    /// stored `is_upstream` flag: the narrow flip does NOT compute-upstream-
    /// everywhere, so the wire `Unsubscribe` still targets the stored upstream and
    /// the computed-vs-stored divergence (#4671) stays under the SHADOW telemetry
    /// recorded below (`record_upstream_divergence_comparison`), unflipped.
    pub async fn send_unsubscribe_upstream(&self, contract: &ContractKey) {
        // Find the upstream peer for this contract
        let upstream = self
            .interest_manager
            .get_interested_peers(contract)
            .into_iter()
            .find(|(_, interest)| interest.is_upstream);

        // Behavior-preserving divergence telemetry (#4642 piece D / #4671).
        // Compute the demand-driven-hosting upstream in PARALLEL and record how
        // often it disagrees with the stored `is_upstream` flag this function
        // still consults. The stored flag continues to drive the decision below;
        // the reconcile-core keystone will later compute upstream everywhere and
        // delete the drifting flag — this first step only measures the drift so
        // it is legible in production telemetry (`router_snapshot`). Computed
        // before the stored-flag early-return so the "stored None but computed
        // Some" (and vice-versa) cases are also counted. Cheap: this path runs on
        // client-unsubscribe / chain-collapse, not a hot loop.
        //
        // CAVEAT — the recorded divergence rate is NOISY AT THE EDGES. A counted
        // divergence means genuine stored-flag drift (#4671) OR one of two edge
        // artifacts: (a) a transient `own_location == None` (early startup / a
        // dropped self-location) makes `most_keyward_hosting_neighbor` return
        // `None` while the stored flag is still `Some`, and (b) the `comparisons`
        // denominator also counts non-divergent `None == None` calls (no upstream
        // either way), diluting the ratio. So do NOT read
        // `upstream_computed_vs_stored_*` as pure flag-drift: attribute startup /
        // edge noise before concluding the flag has drifted.
        {
            let instance_id = *contract.id();
            let hosting_neighbors = self
                .neighbor_hosting
                .neighbors_with_contract_id(&instance_id);
            let computed = self
                .ring
                .most_keyward_hosting_neighbor(&instance_id, &hosting_neighbors);
            let stored_pk = upstream.as_ref().map(|(peer_key, _)| &peer_key.0);
            let computed_pk = computed.as_ref().map(|pkl| &pkl.pub_key);
            let diverged = stored_pk != computed_pk;
            crate::node::network_status::record_upstream_divergence_comparison(diverged);
            if diverged {
                tracing::debug!(
                    contract = %contract,
                    stored_upstream = ?stored_pk,
                    computed_upstream = ?computed_pk,
                    "computed upstream diverges from stored is_upstream flag (#4642 piece D / #4671)"
                );
            }
        }

        // NOTE (keystone P6 flip, #4642): the reconcile COLLAPSE decision no longer
        // lives here as a record-only shadow — it DRIVES, one level up. Every caller
        // of `send_unsubscribe_upstream` now gates on `reconcile_wants_collapse`
        // (the strict-farther `!contract_in_use` gate), which also owns the
        // repurposed `Collapse` reconcile counter (driven strict-vs-legacy
        // divergence). So this function performs the teardown it is asked to; the
        // only shadow it still records is the upstream-IDENTITY comparison above
        // (stored vs computed), which stays UNFLIPPED per the narrow-flip scope.

        let Some((peer_key, _)) = upstream else {
            tracing::debug!(
                contract = %contract,
                "No upstream peer found for unsubscribe"
            );
            self.ring.unsubscribe(contract);
            return;
        };

        // Resolve peer address
        let Some(peer_location) = self
            .ring
            .connection_manager
            .get_peer_by_pub_key(&peer_key.0)
        else {
            tracing::debug!(
                contract = %contract,
                "Upstream peer address not found, cleaning up locally"
            );
            self.ring.unsubscribe(contract);
            self.interest_manager.remove_peer_interest_for(
                contract,
                &peer_key,
                crate::ring::interest::InterestRemovalCause::Unsubscribe,
            );
            return;
        };

        let Some(&target_addr) = peer_location.peer_addr.as_known() else {
            tracing::debug!(
                contract = %contract,
                "Upstream peer has no known address, cleaning up locally"
            );
            self.ring.unsubscribe(contract);
            self.interest_manager.remove_peer_interest_for(
                contract,
                &peer_key,
                crate::ring::interest::InterestRemovalCause::Unsubscribe,
            );
            return;
        };

        let instance_id = *contract.id();
        let tx = Transaction::new::<crate::operations::subscribe::SubscribeMsg>();
        let msg = NetMessage::from(crate::operations::subscribe::SubscribeMsg::Unsubscribe {
            id: tx,
            instance_id,
        });

        // Fire-and-forget the Unsubscribe wire message through
        // `OpCtx`. The op-execution channel routes directly to
        // `OutboundMessageWithTarget` given `Some(target_addr)`, so no
        // operation state is required (Unsubscribe has no reply).
        let mut ctx = self.op_ctx(tx);
        match ctx.send_fire_and_forget(target_addr, msg).await {
            Ok(()) => {
                tracing::debug!(
                    contract = %contract,
                    target = %target_addr,
                    "Sent Unsubscribe upstream"
                );
            }
            Err(e) => {
                tracing::warn!(
                    contract = %contract,
                    error = %e,
                    "Failed to send Unsubscribe upstream"
                );
            }
        }

        // Clean up local state regardless of send result.
        self.ring.unsubscribe(contract);
        self.interest_manager.remove_peer_interest_for(
            contract,
            &peer_key,
            crate::ring::interest::InterestRemovalCause::Unsubscribe,
        );
    }

    /// Build a per-transaction [`OpCtx`] bound to `tx`.
    ///
    /// Construct an [`OpCtx`] for `tx`. Clones the event-loop
    /// `op_execution_sender`; the only supported way to obtain an
    /// `OpCtx` outside this crate's unit tests.
    pub fn op_ctx(&self, tx: Transaction) -> OpCtx {
        OpCtx::new(tx, self.to_event_listener.op_execution_sender.clone())
    }

    /// Send an event to the contract handler and await a response event from it if successful.
    ///
    /// Defaults to [`Priority::DEFAULT`] (`NetworkRelay`). Local-client callers
    /// should use [`notify_contract_handler_prioritized`] with
    /// [`Priority::ClientLocal`], and background callers with
    /// [`Priority::Background`] (#4534).
    pub async fn notify_contract_handler(
        &self,
        msg: ContractHandlerEvent,
    ) -> Result<ContractHandlerEvent, ContractError> {
        self.ch_outbound.send_to_handler(msg).await
    }

    /// Send an event to the contract handler at an explicit priority class and
    /// await its response (#4534).
    pub async fn notify_contract_handler_prioritized(
        &self,
        msg: ContractHandlerEvent,
        priority: crate::contract::Priority,
    ) -> Result<ContractHandlerEvent, ContractError> {
        self.ch_outbound
            .send_to_handler_prioritized(msg, priority)
            .await
    }

    /// Send an event to the contract handler with a custom timeout.
    ///
    /// Use shorter timeouts for broadcast-path callers (e.g., delta
    /// computation) to prevent tasks from accumulating when the handler is slow.
    pub async fn notify_contract_handler_with_timeout(
        &self,
        msg: ContractHandlerEvent,
        timeout: std::time::Duration,
    ) -> Result<ContractHandlerEvent, ContractError> {
        self.ch_outbound
            .send_to_handler_with_timeout(msg, timeout, crate::contract::Priority::DEFAULT)
            .await
    }

    /// Send a relay driver's event to the contract handler and await the
    /// answer for at most [`RELAY_HANDLER_TIMEOUT`] (ANT-2026-K0YQ8CG4).
    ///
    /// A relay driver holds its relay-lane slot and its driver permit while
    /// it waits, and its upstream gives up at `OPERATION_TTL` anyway, so it
    /// waits no longer than that rather than the handler's 300 s default.
    pub async fn notify_contract_handler_relay(
        &self,
        msg: ContractHandlerEvent,
    ) -> Result<ContractHandlerEvent, ContractError> {
        #[cfg(any(test, feature = "testing"))]
        if crate::operations::relay_admission::sim_overload::is_saturated(
            self.ring.connection_manager.get_own_addr(),
        ) {
            return crate::contract::queue_full_response_for(&msg)
                .ok_or(ContractError::NoEvHandlerResponse);
        }
        self.ch_outbound
            .send_to_handler_with_timeout(
                msg,
                RELAY_HANDLER_TIMEOUT,
                crate::contract::Priority::NetworkRelay,
            )
            .await
    }

    /// Fire-and-forget notification to the contract handler at an explicit
    /// priority class (#4534). Used for maintenance events (e.g. EvictContract)
    /// where no response is needed and the caller must not block. Returns
    /// whether the event was queued.
    #[must_use = "a refused event is lost unless the caller re-queues it"]
    pub fn notify_contract_handler_fire_and_forget_prioritized(
        &self,
        ev: ContractHandlerEvent,
        priority: crate::contract::Priority,
    ) -> bool {
        let sent = self
            .ch_outbound
            .send_to_handler_fire_and_forget_prioritized(ev, priority);
        match &sent {
            Ok(()) => {}
            // A full lane: already counted, and logged at powers of two.
            Err(e @ ContractError::NoEvHandlerResponse) => {
                tracing::debug!(error = %e, "contract handler refused a fire-and-forget event");
            }
            Err(e) => {
                tracing::warn!(error = %e, "failed to send fire-and-forget event to contract handler");
            }
        }
        sent.is_ok()
    }

    /// Install the executor's shared summary cache for non-blocking
    /// pre-enqueue summary lookups in broadcast dispatch, with the stored-state
    /// hashes of the store the same executor writes. First call wins.
    pub(crate) fn set_summary_cache(
        &self,
        cache: crate::contract::executor::SharedSummaryCache,
        stored: crate::wasm_runtime::StoredStateHashes,
    ) {
        if self.summary_cache.set((cache, stored)).is_err() {
            tracing::debug!("summary_cache was already initialized");
        }
    }

    /// Return the installed shared summary cache handle for tests.
    #[cfg(test)]
    pub(crate) fn summary_cache_handle(
        &self,
    ) -> Option<&crate::contract::executor::SharedSummaryCache> {
        self.summary_cache.get().map(|(cache, _)| cache)
    }

    /// Look up our cached summary for `(key, state)` without blocking on the
    /// contract loop or invoking WASM.
    ///
    /// Hits only when the executor's shared summary cache already holds an entry
    /// matching `state_hash(state)`, which a commit that fans out puts there
    /// (`Executor::warm_summary_for_fan_out`). Otherwise `None`, so callers fall
    /// back conservatively without invoking WASM.
    ///
    /// Also `None` unless `state` is the state now stored. Broadcast events are
    /// best-effort, so `state` can be an older commit whose successor's event
    /// was dropped on a full channel. A caller that skipped a peer for already
    /// holding `state` would then leave it without the newer state, which a
    /// queued leg would have read and sent.
    ///
    /// Event-loop bounds:
    /// - Reads the stored-state hash first, so a state not summarized since it
    ///   was written is never hashed here.
    /// - Refuses states larger than `ASYNC_HASH_OFFLOAD_THRESHOLD` so hashing
    ///   never stalls the caller.
    /// - Hashes `state` BEFORE acquiring the shared summary-cache mutex, and
    ///   compares hashes under the lock so misses never clone a summary.
    /// - Refuses cached summaries larger than `ASYNC_HASH_OFFLOAD_THRESHOLD`
    ///   so an oversized summary is never cloned under the mutex.
    pub(crate) fn cached_summary_for_state(
        &self,
        key: &ContractKey,
        state: &WrappedState,
    ) -> Option<freenet_stdlib::prelude::StateSummary<'static>> {
        let limit = crate::operations::update::stream_offer::ASYNC_HASH_OFFLOAD_THRESHOLD;
        if state.as_ref().len() > limit {
            return None;
        }
        let (cache, stored) = self.summary_cache.get()?;
        let stored_hash = stored.get(key)?;
        let hash = crate::wasm_runtime::state_hash(state);
        if hash != stored_hash {
            return None;
        }
        let guard = crate::contract::executor::lock_fast_path_cache(cache);
        let (cached_hash, summary) = guard.peek(key)?;
        if *cached_hash != hash || summary.as_ref().len() > limit {
            return None;
        }
        Some(summary.clone())
    }

    /// The `state_hash` of the state now stored for `key` and its summary, if the
    /// executor's shared cache holds it. Never waits for the contract loop or runs WASM.
    ///
    /// This is the contract loop's own fast path
    /// (`bridged_summarize_contract_state`) read from outside it: the
    /// stored-state hash is absent after a write until that state is
    /// summarized, so a match proves the summary describes the stored state.
    pub(crate) fn cached_stored_summary(
        &self,
        key: &ContractKey,
    ) -> Option<(u64, freenet_stdlib::prelude::StateSummary<'static>)> {
        let (cache, stored) = self.summary_cache.get()?;
        let stored_hash = stored.get(key)?;
        let guard = crate::contract::executor::lock_fast_path_cache(cache);
        let (cached_hash, summary) = guard.peek(key)?;
        (*cached_hash == stored_hash).then(|| (stored_hash, summary.clone()))
    }

    /// Record the on-disk `contracts/` directory owned by `RuntimePool` so
    /// `lookup_local_code` can offload cold `.wasm` reads + BLAKE3 verification
    /// to `tokio::task::spawn_blocking` instead of blocking `contract_handling`
    /// (#5707).
    pub(crate) fn set_contract_code_dir(&self, dir: std::path::PathBuf) {
        if self.contract_code_dir.set(dir).is_err() {
            tracing::debug!("contract_code_dir was already initialized");
        }
    }

    /// Cache a verified `ContractCode` blob in the shared `contract_code_cache`
    /// keyed by its BLAKE3 `CodeHash` (#5707).
    ///
    /// Enforces `len <= MAX_MODULE_BYTES`, `CodeHash::from_code(data) == hash`,
    /// and structural WASM validity without `.debug_*` sections at runtime so
    /// unverified, oversized, or non-WASM blobs can never poison or evict the
    /// shared `ContractStore` cache.
    pub(crate) fn cache_recent_code(&self, code: Arc<ContractCode<'static>>) {
        let code_hash = *code.hash();
        if !self.verified_code.check(&code) {
            tracing::debug!(
                code_hash = %code_hash,
                size_bytes = code.data().len(),
                "Skipping contract_code_cache insert for unverified, oversized, or non-WASM blob"
            );
            return;
        }
        self.contract_code_cache.insert(code_hash, code);
    }

    /// Look up verified WASM bytes for `code_hash` locally (#5707):
    /// 1. Check `contract_code_cache` first (O(1), lock-free, shared with
    ///    `ContractStore`; entries are verified at insertion time).
    /// 2. If `contract_code_dir` is set (production `RuntimePool`), offload the
    ///    disk read + BLAKE3 check via `tokio::task::spawn_blocking` so the
    ///    single-threaded `contract_handling` loop is never blocked by multi-MB
    ///    file I/O.
    /// 3. Otherwise (in-memory/mock simulation runtimes), query the contract
    ///    handler with `FetchCodeByHash` at the caller's `priority`.
    pub(crate) async fn lookup_local_code(
        &self,
        code_hash: CodeHash,
        priority: crate::contract::Priority,
    ) -> LocalCodeLookup {
        if let Some(cached) = self.contract_code_cache.get(&code_hash) {
            if *cached.hash() == code_hash
                && cached.data().len() <= crate::wasm_runtime::MAX_MODULE_BYTES
            {
                return LocalCodeLookup::Hit(cached);
            }
            self.contract_code_cache.invalidate(&code_hash);
        }

        if let Some(dir) = self.contract_code_dir.get().cloned() {
            let cache = self.contract_code_cache.clone();
            return match tokio::task::spawn_blocking(move || {
                crate::wasm_runtime::ContractStore::fetch_code_by_hash_from(
                    &cache, &dir, &code_hash,
                )
            })
            .await
            {
                Ok(Some(code)) => LocalCodeLookup::Hit(code),
                Ok(None) => LocalCodeLookup::Miss,
                Err(err) => {
                    tracing::warn!(
                        code_hash = %code_hash,
                        error = %err,
                        "spawn_blocking failed during local code lookup"
                    );
                    LocalCodeLookup::Miss
                }
            };
        }

        let res = match priority {
            crate::contract::Priority::NetworkRelay => {
                self.notify_contract_handler_relay(ContractHandlerEvent::FetchCodeByHash {
                    code_hash,
                })
                .await
            }
            other @ (crate::contract::Priority::ClientLocal
            | crate::contract::Priority::Background) => {
                self.notify_contract_handler_prioritized(
                    ContractHandlerEvent::FetchCodeByHash { code_hash },
                    other,
                )
                .await
            }
        };
        match res {
            Ok(ContractHandlerEvent::FetchCodeByHashResponse { code: Some(c) }) => {
                if c.data().len() <= crate::wasm_runtime::MAX_MODULE_BYTES
                    && CodeHash::from_code(c.data()) == code_hash
                    && *c.hash() == code_hash
                {
                    self.contract_code_cache.insert(code_hash, c.clone());
                    return LocalCodeLookup::Hit(c);
                }
                LocalCodeLookup::Miss
            }
            Ok(ContractHandlerEvent::FetchCodeByHashResponse { code: None }) => {
                LocalCodeLookup::Miss
            }
            Ok(other) => {
                tracing::warn!(
                    code_hash = %code_hash,
                    response = %other,
                    "Unexpected response to FetchCodeByHash"
                );
                LocalCodeLookup::Miss
            }
            Err(
                crate::contract::ContractError::NoEvHandlerResponse
                | crate::contract::ContractError::HandlerTimeout(_),
            ) => LocalCodeLookup::Overloaded,
            Err(error) => {
                tracing::debug!(
                    code_hash = %code_hash,
                    error = %error,
                    "FetchCodeByHash query failed"
                );
                LocalCodeLookup::Miss
            }
        }
    }

    /// Peek at the next hop address for an outbound initial request.
    ///
    /// Always returns `None` — every op now runs on a driver
    /// driver that owns routing decisions in task locals, so there is
    /// no DashMap entry to consult here. Retained as a stable API
    /// surface for `p2p_protoc::handle_notification_msg`, which falls
    /// back to the connection-manager lookup chain when this returns
    /// `None`.
    pub fn peek_next_hop_addr(&self, _id: &Transaction) -> Option<std::net::SocketAddr> {
        None
    }

    /// Register the target peer (including public key) for an outbound
    /// self-initiated CONNECT transaction so `p2p_protoc` can dial an
    /// unconnected non-gateway peer (such as a cached peer).
    pub(crate) fn register_target_peer(&self, id: Transaction, peer: PeerKeyLocation) {
        self.outbound_target_peers.insert(id, peer);
    }

    /// Remove any registered target peer for `id`.
    pub(crate) fn unregister_target_peer(&self, id: &Transaction) {
        self.outbound_target_peers.remove(id);
    }

    /// Peek at the full target peer (including public key) for an
    /// outbound initial request.
    ///
    /// Returns the peer registered via [`Self::register_target_peer`], if any.
    /// When absent, `p2p_protoc` falls back to
    /// `connection_manager.get_peer_location_by_addr` and the configured
    /// gateway list to recover the public key needed for the handshake.
    pub fn peek_target_peer(&self, id: &Transaction) -> Option<PeerKeyLocation> {
        self.outbound_target_peers
            .get(id)
            .map(|entry| entry.value().clone())
    }

    /// Emit a `NodeEvent::TransactionCompleted(tx)` to the event loop,
    /// triggering cleanup of any `pending_op_results` entry keyed by `tx`.
    ///
    /// Releases the per-attempt callback slot in
    /// `p2p_protoc::pending_op_results` after each
    /// `OpCtx::send_and_await` round-trip finishes. Without this,
    /// attempt-tx entries accumulate until the 60 s sweep —
    /// `test_pending_op_results_bounded` is the regression guard.
    ///
    /// Distinct from [`Self::send_client_result`], which also emits
    /// this event but additionally pushes a `HostResult` through
    /// `result_router_tx`. The driver has many attempt txs
    /// per client tx, so per-attempt cleanup can't go through
    /// `send_client_result` (that would publish N duplicate results to
    /// the client).
    ///
    /// # Blocking vs non-blocking send
    ///
    /// Uses `send().await` wrapped in [`Self::NOTIFICATION_SEND_TIMEOUT`]
    /// rather than `try_send` because the cleanup is load-bearing: a
    /// dropped `TransactionCompleted` on a transiently-full notification
    /// channel would leave the `pending_op_results` slot in place until
    /// the 60 s periodic sweep runs, which
    /// `test_pending_op_results_bounded` is designed to catch. Since this
    /// method is only called from spawned task bodies (never from an
    /// event loop), `send().await` is within the `.claude/rules/channel-safety.md`
    /// rules. The 30 s timeout guards against a genuinely wedged event
    /// loop — the same timeout [`Self::notify_op_change`] uses.
    ///
    /// # Side effects on other `TransactionCompleted` consumers
    ///
    /// The `p2p_protoc::handle_notification_message` branch for
    /// `TransactionCompleted` (lines 2030–2036) also calls
    /// `state.tx_to_client.pop(&tx)`. For per-attempt txs this
    /// is a tolerated no-op: `tx_to_client` is only populated on
    /// client-visible txs via `ch_outbound.waiting_for_subscription_result`
    /// / `waiting_for_transaction_result`. If a future change starts
    /// keying `tx_to_client` by attempt tx, this eager cleanup will
    /// silently drop mappings and must be revisited.
    pub(crate) async fn release_pending_op_slot(&self, tx: Transaction) {
        release_pending_op_slot_on(
            self.to_event_listener.notifications_sender(),
            tx,
            Self::NOTIFICATION_SEND_TIMEOUT,
        )
        .await
    }

    // `has_{connect,get,update,put,subscribe}_op` were the legacy
    // relay dispatch gates; all gone with their DashMaps. Every wire
    // variant now spawns its driver unconditionally and the dedup
    // gate lives in `active_relay_{op}_txs`.

    pub fn completed(&self, id: Transaction) {
        self.ring.live_tx_tracker.remove_finished_transaction(id);
        self.ops.under_progress.remove(&id);
        self.outbound_target_peers.remove(&id);

        // Clean up request router to prevent stale entries from blocking subsequent requests
        if let Some(router) = self.request_router.get() {
            router.complete_operation(id);
        }
    }

    /// Notify the operation manager that a transaction is being transacted over the network.
    pub fn sending_transaction(&self, peer: &PeerKeyLocation, msg: &NetMessage) {
        let transaction = msg.id();
        // With hop-by-hop routing, record the request using the peer we're sending to
        // and the message's requested location (contract location)
        if let Some(target_loc) = msg.requested_location() {
            self.ring
                .record_request(peer.clone(), target_loc, transaction.transaction_type());
        }
        if let Some(peer_addr) = peer.socket_addr() {
            self.ring
                .live_tx_tracker
                .add_transaction(peer_addr, *transaction);
        }
    }

    /// Register to be notified when a contract is stored.
    /// Returns a receiver that will be signaled when the contract is stored.
    /// Used by a subscription that arrives before the contract has been
    /// propagated via PUT, or that is fetching the contract with a GET.
    pub fn wait_for_contract(&self, instance_id: ContractInstanceId) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        let mut waiters = self.contract_waiters.lock();
        waiters.entry(instance_id).or_default().push(tx);
        rx
    }

    /// Notify all waiters that a contract has been stored.
    /// Every operation that stores a contract must call this once the store
    /// accepted it: a PUT (`put_contract`) and a GET that keeps its reply
    /// (`cache_contract_locally`). Otherwise a waiter sleeps out its timeout.
    ///
    /// Note: Stale waiters (from timed-out operations) are automatically cleaned up
    /// here when we remove all senders for the key. The send() will fail silently
    /// for dropped receivers, which is harmless.
    pub fn notify_contract_stored(&self, key: &ContractKey) {
        self.contract_store_seq
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        let mut waiters = self.contract_waiters.lock();
        if let Some(senders) = waiters.remove(key.id()) {
            let count = senders.len();
            for sender in senders {
                // Receiver may already be dropped (e.g., operation timed out)
                #[allow(clippy::let_underscore_must_use)]
                let _ = sender.send(());
            }
            if count > 0 {
                tracing::debug!(
                    %key,
                    count,
                    "Notified waiters that contract has been stored"
                );
            }
        }
    }

    /// Returns pending operation counts: [connect, put, get, subscribe,
    /// update]. All slots are always 0 (operations run as standalone
    /// driver tasks); retained for API stability with the home-page
    /// renderer and telemetry consumers.
    pub fn pending_op_counts(&self) -> [u32; 5] {
        [0; 5]
    }

    /// Returns the number of entries in the contract_waiters map.
    pub fn contract_waiters_count(&self) -> u32 {
        self.contract_waiters.lock().len() as u32
    }

    pub(crate) fn contract_store_seq(&self) -> u64 {
        self.contract_store_seq
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Whether this node's own clients may read its copy of `key`: it has local
    /// interest in the contract, or a delegate here has just PUT it and the
    /// publish that makes this node a host is still on its way (#6409).
    pub(crate) fn has_local_interest_or_pending_put(&self, key: &ContractKey) -> bool {
        self.interest_manager.has_local_interest(key)
            || (self.delegate_puts.is_pending(key.id())
                && !self.ring.contract_ban_list.is_banned(key.id()))
    }

    /// Mark a PUT for `instance_id` as in flight on this node until the
    /// returned [`InflightPutGuard`] is dropped (#6513).
    ///
    /// Concurrent PUTs for the same contract share a refcounted entry; the
    /// entry is removed and its completion watch channel closed only when the
    /// last guard drops.
    pub(crate) fn track_inflight_put(&self, instance_id: ContractInstanceId) -> InflightPutGuard {
        match self.inflight_puts.entry(instance_id) {
            dashmap::mapref::entry::Entry::Occupied(mut entry) => {
                entry.get_mut().count = entry
                    .get()
                    .count
                    .checked_add(1)
                    .expect("inflight_puts refcount overflow");
            }
            dashmap::mapref::entry::Entry::Vacant(entry) => {
                let (done_tx, _rx) = tokio::sync::watch::channel(());
                entry.insert(InflightPutEntry { count: 1, done_tx });
            }
        }
        InflightPutGuard {
            inflight_puts: self.inflight_puts.clone(),
            instance_id,
            client_put_permit: None,
        }
    }

    /// Returns `true` if at least one PUT for `instance_id` is currently in
    /// flight on this node (#6513).
    pub(crate) fn has_inflight_put(&self, instance_id: &ContractInstanceId) -> bool {
        self.inflight_puts.contains_key(instance_id)
    }

    /// Subscribe to completion of the currently in-flight PUT(s) for
    /// `instance_id`, if any (#6513).
    ///
    /// Returns `None` when no PUT for `instance_id` is in flight. When `Some`,
    /// `rx.changed().await` resolves as soon as the last guard for that entry
    /// drops (closing the sender).
    pub(crate) fn subscribe_inflight_put_done(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Option<tokio::sync::watch::Receiver<()>> {
        self.inflight_puts
            .get(instance_id)
            .map(|entry| entry.done_tx.subscribe())
    }

    #[cfg(test)]
    pub(crate) fn inflight_puts_len(&self) -> usize {
        self.inflight_puts.len()
    }

    /// Returns a reference to the orphan stream registry.
    ///
    /// Used by operations layer to claim orphan streams when RequestStreaming
    /// or ResponseStreaming metadata messages arrive.
    #[allow(dead_code)] // Phase 3 infrastructure - will be used when streaming handlers are implemented
    pub fn orphan_stream_registry(&self) -> &Arc<OrphanStreamRegistry> {
        &self.orphan_stream_registry
    }

    /// Returns a reference to the streaming-PUT progress registry (#4001).
    ///
    /// The retry loop inserts/removes a `StreamProgressHandle` keyed by the
    /// attempt `Transaction`; the originator-loopback relay-streaming driver
    /// looks it up to record per-fragment progress.
    pub(crate) fn stream_progress_registry(&self) -> &Arc<StreamProgressRegistry> {
        &self.stream_progress_registry
    }

    /// Per-attempt first-hop registry for originator route attribution
    /// (#5657). See `operations::route_attempt::AttemptHopRegistry`.
    pub(crate) fn attempt_hop_registry(
        &self,
    ) -> &Arc<crate::operations::route_attempt::AttemptHopRegistry> {
        &self.attempt_hop_registry
    }

    /// Determines if streaming should be used for a payload of the given size.
    ///
    /// Returns `true` if the payload size exceeds the streaming threshold.
    #[allow(dead_code)] // Phase 3 infrastructure - will be used when streaming handlers are implemented
    pub fn should_use_streaming(&self, payload_size: usize) -> bool {
        payload_size > self.streaming_threshold
    }

    /// Builds the messages we need to send to a peer that just joined the ring,
    /// so it learns which contracts we're subscribed to and our cached state.
    pub(crate) fn on_ring_connection_established(
        &self,
        peer_addr: SocketAddr,
        pub_key: &TransportPublicKey,
    ) -> Vec<(SocketAddr, NetMessage)> {
        // Cancel any pending deferred interest removal for this peer.
        // If the peer reconnected within the grace period, their interests
        // are preserved — no re-registration needed via heartbeat.
        self.interest_manager
            .cancel_deferred_removal(&PeerKey::from(pub_key.clone()));

        let mut messages = Vec::with_capacity(2);

        let interest_hashes = self.interest_manager.get_all_interest_hashes();
        if !interest_hashes.is_empty() {
            messages.push((
                peer_addr,
                NetMessage::V1(NetMessageV1::InterestSync {
                    message: InterestMessage::Interests {
                        hashes: interest_hashes,
                    },
                }),
            ));
        }

        if let Some(cache_msg) = self
            .neighbor_hosting
            .on_ring_connection_established(pub_key)
        {
            messages.push((
                peer_addr,
                NetMessage::V1(NetMessageV1::NeighborHosting { message: cache_msg }),
            ));
        }

        // If we're already ready, tell the new peer immediately
        if self.ring.connection_manager.is_self_ready()
            && self.ring.connection_manager.min_ready_connections > 0
        {
            messages.push((
                peer_addr,
                NetMessage::V1(NetMessageV1::ReadyState { ready: true }),
            ));
        }

        messages
    }

    /// Handles a peer leaving the ring.
    ///
    /// Proximity cache is cleared immediately. Interest removal is deferred for
    /// `INTEREST_DISCONNECT_GRACE_PERIOD` to survive transient disconnects.
    /// Downstream subscriber entries in the hosting manager are NOT removed here —
    /// they have lease-based TTL and will be cleaned up by the periodic
    /// `expire_stale_downstream_subscribers` sweep, which also decrements the
    /// interest manager's `downstream_subscriber_count` and triggers upstream
    /// unsubscribe when appropriate.
    pub(crate) fn on_ring_connection_lost(&self, pub_key: &TransportPublicKey) {
        // CONNECTION-DROP re-root FLIP (#4642 piece F). Capture the contracts the
        // dropped peer co-hosted BEFORE `on_peer_disconnected` clears them, so the
        // post-drop computed-upstream recomputation below already excludes it.
        let dropped_contracts = self.neighbor_hosting.contracts_for_peer(pub_key);

        // Production disconnect bookkeeping (unchanged).
        let peer_key = PeerKey::from(pub_key.clone());
        self.neighbor_hosting.on_peer_disconnected(pub_key);
        self.broadcast_tree
            .on_peer_disconnected(self, pub_key, &dropped_contracts);
        // Evict cached interest-hash digest view and per-peer digest/request
        // throttles immediately on disconnect (#5157): reconnects always send
        // fresh `Interests`, so retaining this cache for the 90s grace period
        // only wastes RAM and lets churning peers pin cache capacity.
        self.interest_manager
            .evict_peer_interest_hash_cache(&peer_key);
        self.interest_manager.schedule_deferred_removal(&peer_key);

        // FLIP: this site used to only RECORD a shadow ("production never re-roots
        // on a connection drop today"). It now DRIVES a storm-safe PROMPT re-root —
        // piece F's event-driven re-subscribe, which reacts to the drop rather than
        // waiting for the lease-expiry timer (invariant 4). Every storm-safety guard
        // lives in `spawn_prompt_reroots`: interest-gated (only contracts the
        // reconcile controller would `ReRootSearch`), single-target strictly-closer
        // (one `run_renewal_subscribe` toward the key), make-before-break (fresh
        // subscribe, no teardown-first), per-drop cap + jitter + per-contract
        // backoff/dedup, and a zero-connection guard. Contracts beyond the per-drop
        // cap are re-rooted by the ordinary ~30s renewal loop at its own rate cap,
        // so a mass disconnect degrades to a bounded trickle, never the O(contracts)
        // burst the #3763 hollow-relay firefight fought.
        //
        // The candidate set is still the dropped peer's co-hosted instance-ids
        // resolved to OUR `ContractKey`s via `subscribed_keys_in` (lease-holders):
        // a state-present, in-use, no-upstream contract we host WITHOUT an active
        // lease is still MISSED by the prompt path (narrow, transient) but is
        // covered by the renewal loop's own re-root — same bias the shadow noted.
        if !dropped_contracts.is_empty() {
            if let Some(op_manager) = self.ring.upgrade_op_manager() {
                let shutdown = self.ring.shutdown_token();
                self.spawn_prompt_reroots(&dropped_contracts, &op_manager, &shutdown);
            }
        }
    }

    /// Whether the reconcile controller would `ReRootSearch` this contract right
    /// now — the interest gate for the connection-drop PROMPT re-root (#4642 piece
    /// F flip; mirrors [`reconcile_wants_renewal`](Self::reconcile_wants_renewal)
    /// and [`reconcile_wants_collapse`](Self::reconcile_wants_collapse)).
    ///
    /// Builds a FRESH [`reconcile::ReconcileInputs`] snapshot at emission time and
    /// returns `true` iff [`reconcile::reconcile`] emits [`reconcile::Action::ReRootSearch`]:
    /// demand is intact (`contract_in_use`), the computed upstream is gone
    /// (strictly-closer connected co-host vanished), we are NOT the verified root,
    /// and we are not already acquiring. This is the partition-vs-collapse
    /// distinction — a demandless copy reconciles to a `Collapse`/`Retract`
    /// teardown, never `ReRootSearch`, so it is never re-rooted (the anti-storm
    /// property).
    ///
    /// Fails **SAFE** (`false`, DO NOT prompt-re-root) when the snapshot is
    /// distance-blind (own ring location unknown at startup): we cannot tell
    /// whether the upstream was truly lost, and spuriously re-rooting on a blind
    /// read would add subscribe traffic; the ordinary renewal loop re-roots this
    /// contract on a later tick once our location is known.
    ///
    /// # Post-flip legibility counter
    ///
    /// Repurposes the pre-flip `ConnectionDrop` shadow counter exactly as the
    /// RENEWAL/COLLAPSE flips repurposed theirs: every evaluation bumps the
    /// `comparisons` denominator and a driven prompt re-root sets `reroot_search`,
    /// so `ConnectionDrop` reads in `router_snapshot` telemetry as "of N
    /// drop-affected in-use candidates evaluated, K drove a prompt re-root".
    pub(crate) fn reconcile_wants_reroot(&self, contract: &ContractKey) -> bool {
        let Some(inputs) = self.build_reconcile_inputs(contract) else {
            // Distance-blind: skip the prompt re-root (fail closed, storm-safe).
            // Do not record — no measurable snapshot at startup (mirrors the other
            // gates' distance-blind skip).
            return false;
        };
        let wants = reconcile::reconcile(&inputs).contains(&reconcile::Action::ReRootSearch);
        let divergence = if wants {
            reconcile::ReconcileActionDivergence {
                reroot_search: true,
                ..Default::default()
            }
        } else {
            reconcile::ReconcileActionDivergence::default()
        };
        crate::node::network_status::record_reconcile_shadow_comparison(
            crate::node::network_status::ReconcileShadowSite::ConnectionDrop,
            divergence,
        );
        wants
    }

    /// Re-root a contract a stranded-holder recovery just made this peer a host
    /// of (#5846, design §5d(b)), so the chain toward the key keeps forming
    /// without waiting for the lease to come due (~6 min per hop).
    ///
    /// The recovery made the stranded holder our downstream, so the contract is
    /// in use here; if no connected co-host is closer to the key and we are not
    /// the root, we are now the stranded one and re-root the same way (the
    /// reconcile `ReRootSearch` gate). Bounded by the recovery rate limit (at
    /// most one re-root per recovery, so 20 a minute node-wide). Returns whether
    /// a re-root was spawned; see [`spawn_host_reroot`](Self::spawn_host_reroot).
    pub(crate) fn spawn_stranded_recovery_reroot(self: &Arc<Self>, key: ContractKey) -> bool {
        self.spawn_host_reroot(key, None)
    }

    /// Link a host toward the key promptly after it answered a relay SUBSCRIBE
    /// from `requester` out of its local copy (#6841).
    ///
    /// That copy is often a transit PUT store with no link toward the key, and
    /// answering stamps it subscribed with a fresh lease, so without this the
    /// host does not subscribe anywhere until that lease comes due (~6 min).
    /// Until then every update the requester sends stays on the requester and
    /// this host. The requester is now our downstream, which is demand, so act
    /// now unless we are the verified root or already hold an upstream link:
    /// with no closer co-host we re-root (`ReRootSearch`); with a closer co-host
    /// but no upstream interest registered (it is just another unlinked copy)
    /// we subscribe toward it, which is a local hit there and links it the same
    /// way, one hop at a time.
    ///
    /// Rate limited per requester and node-wide
    /// ([`try_admit_local_hit_reroot`](crate::ring::stranded_recovery::StrandedRecoveryLimiter::try_admit_local_hit_reroot)),
    /// so one peer subscribing to many cached contracts cannot fan out a re-root
    /// per contract; a refused one waits for the lease renewal as before.
    pub(crate) fn spawn_local_hit_reroot(
        self: &Arc<Self>,
        key: ContractKey,
        requester: std::net::SocketAddr,
    ) -> bool {
        self.spawn_host_reroot(key, Some(requester))
    }

    /// Shared body of the two prompt host re-roots above. Same guards as
    /// [`select_prompt_reroots`](Self::select_prompt_reroots) for one key
    /// (connections, ban, event-loop pressure, per-contract backoff and
    /// in-flight dedup, the reconcile gate) and the same shared spawn path, so
    /// its jitter and outer deadline apply. Neither caller is bounded by the
    /// renewal loop's per-cycle cap; each has its own rate limit, and the
    /// per-contract dedup keeps a contract to one re-root at a time however many
    /// subscribes arrive. `local_hit` is the requester of a local-hit SUBSCRIBE,
    /// `None` for a recovery.
    ///
    /// The reconcile gate is evaluated here directly rather than through
    /// [`reconcile_wants_reroot`](Self::reconcile_wants_reroot), which records
    /// every evaluation on the connection-drop counter.
    fn spawn_host_reroot(
        self: &Arc<Self>,
        key: ContractKey,
        local_hit: Option<std::net::SocketAddr>,
    ) -> bool {
        let skip = |reason: &str| {
            tracing::debug!(contract = %key, reason, ?local_hit, "stranded host re-root: skipped");
            false
        };
        if self.ring.open_connections() == 0 {
            return skip("no connections");
        }
        if self.ring.contract_ban_list.is_banned(key.id()) {
            return skip("banned");
        }
        // The same backpressure the renewal loop applies: with the event loop's
        // notification channel over half full it cuts its batch, and this extra
        // re-root simply waits for that loop instead.
        let sender = self.to_event_listener.notifications_sender();
        if sender.capacity()
            < sender.max_capacity() / crate::ring::Ring::RENEWAL_DEFER_CAPACITY_FRACTION
        {
            return skip("event loop under pressure");
        }
        if !self.ring.can_request_subscription(&key) {
            return skip("backoff or already in flight");
        }
        // Distance-blind (own location unknown): do not re-root, the renewal
        // loop will once the location is known.
        let Some(inputs) = self.build_reconcile_inputs(&key) else {
            return skip("own location unknown");
        };
        let wants_reroot = reconcile::reconcile(&inputs).contains(&reconcile::Action::ReRootSearch);
        // A local hit with a closer co-host still needs a link if that co-host
        // is not our upstream: answering stamped us subscribed, so reconcile
        // sees `is_subscribed` and emits neither `Subscribe` nor `ReRootSearch`.
        // Same demand gate as reconcile (`contract_in_use`: a local client,
        // recent local access or a strictly farther downstream; a requester
        // closer to the key is not demand) and the same holding guard.
        let unlinked_below_cohost = local_hit.is_some()
            && reconcile::contract_in_use(&inputs)
            && (inputs.state_present || inputs.is_subscribed)
            && !inputs.is_verified_root
            && !inputs.actively_acquiring
            && inputs.computed_upstream.as_ref().is_some_and(|upstream| {
                !self
                    .interest_manager
                    .get_peer_interest(
                        &key,
                        &crate::ring::PeerKey::from(upstream.pub_key().clone()),
                    )
                    .is_some_and(|interest| interest.is_upstream)
            });
        if !wants_reroot && !unlinked_below_cohost {
            // Root, or linked toward a closer co-host already.
            tracing::debug!(contract = %key, ?inputs, "stranded host re-root: reconcile inputs");
            return skip("already linked toward the key, or the root");
        }
        if let Some(requester) = local_hit {
            if !self
                .ring
                .stranded_recovery_limiter
                .try_admit_local_hit_reroot(requester)
            {
                return skip("local-hit re-root rate limited");
            }
        }
        if !self.ring.mark_subscription_pending(key) {
            return skip("already in flight");
        }
        tracing::info!(
            contract = %key,
            ?local_hit,
            unlinked_below_cohost,
            "stranded host re-root: in use with no link toward the key, linking (re-root, or subscribe to a closer unlinked co-host)"
        );
        crate::ring::Ring::spawn_renewal_subscribe_task(
            self.clone(),
            key,
            self.ring.shutdown_token(),
        );
        true
    }

    /// Drive storm-safe PROMPT re-roots for the in-use contracts a just-dropped
    /// co-host peer left stranded (#4642 piece F). The connection-drop FLIP's whole
    /// storm-safety lives here; `on_ring_connection_lost` is a thin caller.
    ///
    /// The guards, in order, and which prompt requirement each satisfies:
    /// 1. **Zero-connection guard.** No ring connections ⇒ nowhere to route a
    ///    re-subscribe ⇒ return (wait for re-bootstrap).
    /// 2. **Bounded candidate scan.** `subscribed_keys_in` caps both the scan
    ///    (`SCAN_CAP`) and the matches (`SAMPLE_CAP`), so losing one co-host on a
    ///    near-key gateway cannot become an O(subscribed-set) sweep.
    /// 3. **Per-drop cap (THE storm bound).** At most `MAX_PROMPT_REROOTS_PER_DROP`
    ///    prompt re-roots per drop, however many contracts routed through the
    ///    dropped peer; the rest are re-rooted by the ordinary renewal loop.
    /// 4. **Ban + per-contract backoff + dedup.** Banned contracts are skipped;
    ///    `can_request_subscription` respects exponential backoff and
    ///    `mark_subscription_pending` blocks a second concurrent re-root/renewal —
    ///    together these stop repeated drops (a mass disconnect firing many
    ///    `on_ring_connection_lost` calls) from re-firing the SAME contract.
    /// 5. **Interest gate + single-target.** `reconcile_wants_reroot` re-roots only
    ///    a contract the controller would `ReRootSearch` (real demand, upstream
    ///    lost, not root); a demandless every-hop copy is NEVER re-rooted.
    /// 6. **Make-before-break + jitter.** The shared `spawn_renewal_subscribe_task`
    ///    issues a fresh SUBSCRIBE toward the key (single strictly-closer target,
    ///    no fan-out, no teardown-first) after up-to-15s jitter that spreads even
    ///    the bounded batch.
    pub(crate) fn spawn_prompt_reroots(
        &self,
        dropped_contracts: &HashSet<ContractInstanceId>,
        op_manager: &Arc<Self>,
        shutdown: &tokio_util::sync::CancellationToken,
    ) {
        let selected = self.select_prompt_reroots(dropped_contracts);

        let mut spawned = 0usize;
        for key in selected {
            // Guard 6: make-before-break — claim the pending slot, then spawn a
            // fresh subscribe via the SHARED renewal path (no teardown-first). The
            // claim can lose to a concurrent renewal that grabbed the slot between
            // selection and here; that key is simply left to the renewal loop.
            if self.ring.mark_subscription_pending(key) {
                crate::ring::Ring::spawn_renewal_subscribe_task(
                    op_manager.clone(),
                    key,
                    shutdown.clone(),
                );
                spawned += 1;
            }
        }

        // Simulation-test observability (no-op in production — gated on a current
        // network name): record this drop's prompt re-root batch so the
        // re-root-storm falsifier can assert `max_reroot_batch <=
        // MAX_PROMPT_REROOTS_PER_DROP` per node. Skip a zero batch (it never raises
        // the per-node max).
        if spawned > 0 {
            if let Some(addr) = self.ring.connection_manager.get_own_addr() {
                crate::ring::topology_registry::record_reroot_batch(addr, spawned as u64);
            }
        }
    }

    /// The storm-safe SELECTION half of the connection-drop prompt re-root (#4642
    /// piece F): pick the at-most-`MAX_PROMPT_REROOTS_PER_DROP` contracts to
    /// promptly re-root after a co-host peer dropped, applying every non-spawning
    /// guard. Pure selection (no task spawning, no pending-mark), so the storm
    /// bound and interest gate are DETERMINISTICALLY unit-testable on the returned
    /// list. [`spawn_prompt_reroots`](Self::spawn_prompt_reroots) is the thin
    /// driver that marks + spawns each returned key.
    ///
    /// Guard order (see `spawn_prompt_reroots` doc for the prompt-requirement each
    /// serves): zero-connection → bounded scan → per-drop cap → ban → per-contract
    /// backoff/pending → interest gate (`reconcile_wants_reroot`).
    pub(crate) fn select_prompt_reroots(
        &self,
        dropped_contracts: &HashSet<ContractInstanceId>,
    ) -> Vec<ContractKey> {
        // Guard 1: zero-connection — nowhere to route a re-subscribe.
        if self.ring.open_connections() == 0 {
            return Vec::new();
        }

        // Guard 2: bounded candidate scan (our lease-holders the dropped peer
        // co-hosted). Caps BOTH the scan and the number of matches.
        let candidates = self.ring.subscribed_keys_in(
            dropped_contracts,
            CONNECTION_DROP_SHADOW_SCAN_CAP,
            CONNECTION_DROP_SHADOW_SAMPLE_CAP,
        );

        let mut selected = Vec::new();
        for key in candidates {
            // Guard 3: per-drop cap — THE re-root-storm bound. However many
            // contracts routed through the dropped peer, select at most
            // MAX_PROMPT_REROOTS_PER_DROP; the rest are re-rooted by the renewal
            // loop at its own rate cap.
            if selected.len() >= MAX_PROMPT_REROOTS_PER_DROP {
                break;
            }
            // Guard 4a: never re-subscribe a banned contract.
            if self.ring.contract_ban_list.is_banned(key.id()) {
                continue;
            }
            // Guard 4b: per-contract backoff + in-flight dedup — stops repeated
            // drops from re-firing the SAME contract.
            if !self.ring.can_request_subscription(&key) {
                continue;
            }
            // Guard 5: interest gate — only re-root what the controller would
            // ReRootSearch (demand intact, upstream lost, not root); a demandless
            // copy reconciles to a teardown and is never re-rooted (anti-storm).
            if !self.reconcile_wants_reroot(&key) {
                continue;
            }
            selected.push(key);
        }
        selected
    }
}

/// Emit `NodeEvent::TransactionCompleted(tx)` through a provided
/// notification sender, timeout-wrapped so a wedged event loop does not
/// hang the caller forever.
///
/// Extracted from [`OpManager::release_pending_op_slot`] so the channel
/// interaction can be unit-tested in isolation without building a full
/// `OpManager` (review finding T-3). The `OpManager` method is a thin
/// wrapper around this free function.
///
/// Uses `send().await` (wrapped in `timeout`) rather than
/// `try_send`. The caller runs in a `GlobalExecutor::spawn`'d task,
/// so a short blocking wait is within the channel-safety rules;
/// dropping the event on transient backpressure would re-introduce
/// the `test_pending_op_results_bounded` leak.
async fn release_pending_op_slot_on(
    notifications_sender: &mpsc::Sender<Either<NetMessage, NodeEvent>>,
    tx: Transaction,
    timeout: Duration,
) {
    match tokio::time::timeout(
        timeout,
        notifications_sender.send(Either::Right(NodeEvent::TransactionCompleted(tx))),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(_)) => {
            tracing::warn!(
                %tx,
                "release_pending_op_slot: notification channel closed; \
                 pending_op_results entry will be reclaimed by 60s sweep"
            );
        }
        Err(_) => {
            tracing::error!(
                %tx,
                timeout_secs = timeout.as_secs(),
                "release_pending_op_slot: notification channel full for too long; \
                 event loop may be stuck; pending_op_results entry will be \
                 reclaimed by 60s sweep"
            );
        }
    }
}

/// Non-blocking emit of `NodeEvent::TransactionOrphaned { tx, peer }` on
/// the event-loop notification channel; returns `true` when enqueued.
///
/// Extracted from [`OpManager::notify_orphaned_transaction`] so it can be
/// exercised in unit tests without building a full `OpManager`. Best-effort:
/// a momentarily-full channel produces a debug-level log (benign back-
/// pressure under load — per-occurrence WARN flooded gateways at 30K+/hr,
/// see #4238); a closed channel produces a warn-level log (receiver torn
/// down). Either arm leaves the parked driver to fall back to its
/// `OPERATION_TTL` timeout (#4154).
fn notify_orphaned_transaction_on(
    notifications_sender: &mpsc::Sender<Either<NetMessage, NodeEvent>>,
    tx: Transaction,
    peer: SocketAddr,
) -> bool {
    match notifications_sender.try_send(Either::Right(NodeEvent::TransactionOrphaned { tx, peer }))
    {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(_)) => {
            tracing::debug!(
                %tx,
                %peer,
                "notify_orphaned_transaction: notification channel full; \
                 driver will wait for OPERATION_TTL timeout"
            );
            false
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::warn!(
                %tx,
                %peer,
                "notify_orphaned_transaction: notification channel closed; \
                 receiver likely dropped"
            );
            false
        }
    }
}

/// Blocking emit of a [`NodeEvent`] on the event-loop notification
/// channel, bounded by `timeout`.
///
/// Extracted from [`OpManager::notify_node_event`] so the
/// timeout-on-saturation path is testable in isolation without building
/// a full `OpManager`. Returns:
///   - `Ok(())` on successful enqueue,
///   - `Err(OpError::from(SendError))` if the channel is closed,
///   - `Err(OpError::NotificationChannelError(...))` after the timeout
///     elapses (a strong signal the event loop is stuck).
///
/// Diagnostic enrichment (channel pending / remaining slots) is sampled
/// INSIDE the error arm so the logged values reflect the channel state
/// at the moment of timeout, not the moment of the call. (Per PR #4231
/// third-pass review.)
async fn notify_node_event_on(
    notifications_sender: &mpsc::Sender<Either<NetMessage, NodeEvent>>,
    timeout: Duration,
    msg: NodeEvent,
) -> Result<(), OpError> {
    match tokio::time::timeout(timeout, notifications_sender.send(Either::Right(msg))).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.into()),
        Err(_) => {
            // Sample current channel state — accurate at log-emission
            // time, not 30s stale (M1 from PR #4231 third-pass review).
            let channel_remaining = notifications_sender.capacity();
            let channel_pending = notifications_sender
                .max_capacity()
                .saturating_sub(channel_remaining);
            tracing::error!(
                timeout_secs = timeout.as_secs(),
                channel_pending,
                channel_remaining,
                "notify_node_event: Notification channel full for too long, event loop may be stuck"
            );
            Err(OpError::NotificationChannelError(
                "notification channel send timed out — event loop is likely stuck".into(),
            ))
        }
    }
}

/// The contract and [`PropagationEvent`] to count if `msg` is dropped by
/// [`OpManager::try_notify_node_event`]: a fan-out or a targeted heal, which
/// carry UPDATE propagation, and nothing else.
///
/// [`PropagationEvent`]: crate::operations::update::propagation_stats::PropagationEvent
fn propagation_drop_event(
    msg: &NodeEvent,
) -> Option<(
    ContractInstanceId,
    crate::operations::update::propagation_stats::PropagationEvent,
)> {
    use crate::operations::update::propagation_stats::PropagationEvent;
    #[allow(
        clippy::wildcard_enum_match_arm,
        reason = "only the two UPDATE-propagation events are counted; every \
                  other node event is unrelated to propagation"
    )]
    match msg {
        NodeEvent::BroadcastStateChange { key, .. } => {
            Some((*key.id(), PropagationEvent::FanoutEventDropped))
        }
        NodeEvent::SyncStateToPeer { key, .. } => {
            Some((*key.id(), PropagationEvent::HealEventDropped))
        }
        _ => None,
    }
}

/// Non-blocking emit of a [`NodeEvent`] on the event-loop notification
/// channel.
///
/// Extracted from [`OpManager::try_notify_node_event`] so the try-send
/// path is testable in isolation without building a full `OpManager`.
/// On `Full` the event is dropped at debug level (benign back-pressure
/// under fan-out — was flooding gateways at 30K+/hr, see #4238); on
/// `Closed` it is dropped at warn level (receiver torn down). Either
/// arm returns `Err(OpError::NotificationError)`. Best-effort by
/// design — see the OpManager method doc for the wedge (#4145) this
/// prevents.
///
/// `channel_pending` and `channel_remaining` are passed by the caller
/// purely for log enrichment; they are read at the call site to avoid
/// requiring the wrapper type here. `channel_remaining` is the value
/// returned by `tokio::sync::mpsc::Sender::capacity()`, which is the
/// *current* available slot count, not the channel's max capacity.
fn try_notify_node_event_on(
    notifications_sender: &mpsc::Sender<Either<NetMessage, NodeEvent>>,
    channel_pending: usize,
    channel_remaining: usize,
    msg: NodeEvent,
) -> Result<(), OpError> {
    match notifications_sender.try_send(Either::Right(msg)) {
        Ok(()) => Ok(()),
        Err(mpsc::error::TrySendError::Full(_)) => {
            // Benign back-pressure under sustained fan-out (best-
            // effort broadcast emission). Each occurrence isn't
            // actionable — the aggregate is, and the rate-limited
            // `notify_node_event: Notification channel full for too
            // long` error above is the alert operators should care
            // about. Per-occurrence WARN here flooded production
            // gateways post-HN-spike (#4238).
            tracing::debug!(
                channel_pending,
                channel_remaining,
                "try_notify_node_event: event-loop notification channel full; \
                 dropping best-effort broadcast event (#4145)"
            );
            Err(OpError::NotificationError)
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::warn!(
                "try_notify_node_event: event-loop notification channel closed; \
                 receiver likely dropped"
            );
            Err(OpError::NotificationError)
        }
    }
}

/// Orchestration-core of [`OpManager::flush_pending_broadcast_on_interest`],
/// extracted as a free function so its three branches are unit-testable against
/// a raw store + notifier + a stubbed "read current state" step, without
/// building a full `OpManager` (same pattern as [`emit_pending_broadcast_reemit_on`]
/// / [`release_pending_op_slot_on`]).
///
/// Issue #4359 (re-review, SHOULD-FIX 4 stale-state safety + fast-path):
///
/// 1. **Fast path / no-op** — nothing stashed for `key` (the common case: most
///    interest registrations are on already-propagated contracts). Returns
///    without invoking `read_current_state` or emitting anything, so the
///    contract handler is never touched on the hot path.
/// 2. **take()-None** — the membership check passed but `take()` lost the entry
///    to a concurrent drain (TTL expiry, a targets-found take, another flush);
///    again a no-op.
/// 3. **stashed → re-read current state** — re-broadcast the CURRENT local
///    state (`StateRead::Held`); the store holds no bytes. `NotHeld` skips and
///    counts; a failed read (`StateRead::Error`) re-stashes the id under its
///    original TTL so a transient failure does not lose the broadcast.
///
/// `read_current_state` is a closure returning the read future so it is only
/// polled once a stash entry is actually drained (preserving the fast path).
async fn flush_pending_broadcast_on_interest_on<F, Fut>(
    pending: &crate::operations::update::pending_broadcast::PendingBroadcastStore,
    notifications_sender: &mpsc::Sender<Either<NetMessage, NodeEvent>>,
    channel_pending: usize,
    channel_remaining: usize,
    key: &ContractKey,
    read_current_state: F,
) where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = StateRead>,
{
    // Fast path: nothing stashed for this contract. Avoid the take()/contract-
    // handler read entirely.
    if !pending.contains(key.id()) {
        return;
    }
    // Drain the stash marker. If it raced away (TTL expiry, a concurrent
    // targets-found take, or another flush) there is nothing to do.
    let Some(stashed_at_ms) = pending.take_stamped(key.id()) else {
        return;
    };

    // The store holds no state bytes: read the CURRENT local state. A
    // definitive "not held" (evicted) skips and counts rather than re-serving a
    // copy this node does not host. A failed read says nothing about whether
    // it is held, so the entry goes back under its original TTL.
    let state = match read_current_state().await {
        StateRead::Held(state) => state,
        StateRead::NotHeld => {
            pending.note_flush_skipped_not_held(key.id());
            return;
        }
        StateRead::Error => {
            pending.restash_after_failed_read(*key.id(), stashed_at_ms);
            return;
        }
    };

    emit_pending_broadcast_reemit_on(
        notifications_sender,
        channel_pending,
        channel_remaining,
        pending,
        key,
        state,
    );
}

/// Emit a deferred fresh-contract re-broadcast for `key` carrying `state` on the
/// event-loop notification channel, re-stashing the contract id in `pending` if the
/// channel can't accept it. The emit-core of
/// [`OpManager::flush_pending_broadcast_on_interest`], extracted as a free
/// function so the channel-full re-stash mechanics are unit-testable against a
/// raw notifier + store without building a full `OpManager` (same pattern as
/// [`release_pending_op_slot_on`] / [`try_notify_node_event_on`]).
///
/// Issue #4359: when the broadcast handler gives up on a never-before-seen id
/// (no targets), it records the contract id in `pending`. The caller has already
/// drained the entry and resolved the (current) `state` to broadcast; this
/// re-emits it as `BroadcastStateChange { is_retry: false, is_reemit: true }`
/// so the now-present target receives it instead of the state staying
/// locally-hosted only. `is_reemit` suppresses #4281 no_targets double-counting
/// on a still-no-target re-emission.
///
/// Best-effort: if the channel is full the state is re-stashed so a later
/// signal retries it (losing it would re-open the bug).
fn emit_pending_broadcast_reemit_on(
    notifications_sender: &mpsc::Sender<Either<NetMessage, NodeEvent>>,
    channel_pending: usize,
    channel_remaining: usize,
    pending: &crate::operations::update::pending_broadcast::PendingBroadcastStore,
    key: &ContractKey,
    state: WrappedState,
) {
    tracing::debug!(
        contract = %key,
        phase = "pending_broadcast_flush",
        "Re-broadcasting deferred fresh-contract state now that an interested peer/target appeared (#4359)"
    );
    let msg = NodeEvent::BroadcastStateChange {
        key: *key,
        new_state: state.clone(),
        is_retry: false,
        is_reemit: true,
    };
    if try_notify_node_event_on(
        notifications_sender,
        channel_pending,
        channel_remaining,
        msg,
    )
    .is_err()
    {
        // Re-emit dropped (channel full / closed). Put the state back so a
        // later signal can retry — losing it here would re-open the
        // locally-hosted-only failure this fix closes.
        pending.stash(*key.id());
        tracing::debug!(
            contract = %key,
            "emit_pending_broadcast_reemit_on: re-emit dropped; re-stashed for the next signal"
        );
    }
}

/// Notify the event loop about a timed-out transaction without blocking.
///
/// Uses `try_send` instead of `.send().await` to avoid blocking the garbage
/// cleanup task when the notification channel is full. The GC task already
/// cleans up the transaction from the ops maps — this notification only
/// lets the event loop clean up its `tx_to_client` map, so dropping it
/// when the channel is congested is acceptable.
fn notify_transaction_timeout(
    event_loop_notifier: &EventLoopNotificationsSender,
    tx: Transaction,
) -> bool {
    match event_loop_notifier
        .notifications_sender
        .try_send(Either::Right(NodeEvent::TransactionTimedOut(tx)))
    {
        Ok(()) => true,
        Err(mpsc::error::TrySendError::Full(_)) => {
            // Benign back-pressure on the same event-loop notification
            // channel as the two `try_*` helpers above: the GC sweep
            // already removed the tx from the ops maps; this
            // notification only lets the event loop clean up its
            // `tx_to_client` map, so dropping it is tolerated. Per-
            // occurrence WARN here would re-introduce the #4238 spam
            // class during sustained back-pressure.
            tracing::debug!(
                tx = %tx,
                "Notification channel full, skipping timeout notification for event loop"
            );
            false
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::warn!(
                tx = %tx,
                "Notification channel closed, receiver likely dropped"
            );
            false
        }
    }
}

// Per-op GC sweep helpers (`remove_*_and_report_failure` /
// `notify_subscription_timeout`) are gone — each non-CONNECT op
// owns its own timeout reporting in its driver via
// `RetryLoopOutcome::Exhausted` → `result_router_tx`, and relay
// drivers expire their inflight guards naturally.

// `record_connect_uphill_timeout` and the per-op GC-sweep CONNECT
// branch are gone with `ops.connect`. The CONNECT driver
// (`start_relay_connect`) now owns its own uphill-timeout reporting
// via the `Relay*InflightGuard` failure path; the GC sweep no longer
// has a `ConnectOp` to inspect.

#[allow(clippy::too_many_arguments)]
async fn garbage_cleanup_task(
    mut new_transactions: tokio::sync::mpsc::Receiver<Transaction>,
    ops: Arc<Ops>,
    live_tx_tracker: LiveTransactionTracker,
    event_loop_notifier: EventLoopNotificationsSender,
    _result_router_tx: mpsc::Sender<(Transaction, HostResult)>,
    request_router: Arc<OnceLock<Arc<RequestRouter>>>,
    contract_waiters: Arc<
        Mutex<std::collections::HashMap<ContractInstanceId, Vec<oneshot::Sender<()>>>>,
    >,
    pending_contract_fetches: Arc<DashMap<ContractInstanceId, u64>>,
    active_relay_get_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    active_relay_update_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    active_relay_put_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    active_relay_subscribe_txs: Arc<crate::util::CompactDashSet<Transaction>>,
    active_relay_connect_txs: Arc<DashMap<Transaction, SocketAddr>>,
    broadcast_dedup_cache: Arc<crate::operations::update::BroadcastDedupCache>,
    interest_time_source: crate::util::time_source::DynTimeSource,
) {
    const CLEANUP_INTERVAL: Duration = Duration::from_secs(5);
    /// How often to clean up stale contract_waiters entries (every N ticks).
    const WAITER_CLEANUP_EVERY_N_TICKS: u32 = 12; // every 60s at 5s interval
    let mut tick = tokio::time::interval(CLEANUP_INTERVAL);
    tick.tick().await;
    let mut tick_count: u32 = 0;

    let mut ttl_set = BTreeSet::new();

    let mut delayed = vec![];
    loop {
        crate::deterministic_select! {
            tx = new_transactions.recv() => {
                match tx {
                    Some(tx) => {
                        ttl_set.insert(Reverse(tx));
                    }
                    // Every `OpManager` (each holds a sender) has been dropped,
                    // so nothing is left to clean up for. `recv()` would return
                    // `None` immediately on every later poll, so staying in the
                    // loop would spin at 100% CPU (#6766). Stop the loop and
                    // park below.
                    None => {
                        tracing::debug!("OpManager dropped; garbage cleanup loop ending (parking)");
                        break;
                    }
                }
            },
            _ = tick.tick() => {
                tick_count = tick_count.wrapping_add(1);

                // Opt-in periodic memory-stats dump. Gated by env var so the
                // hot path stays quiet in prod. Intended for local / CI sim
                // runs where we want to correlate RSS growth with retained
                // state in OpManager.
                if std::env::var("FREENET_MEMORY_STATS").is_ok() {
                    use std::sync::atomic::Ordering;
                    let ops_sizes = ops.sizes();
                    let pending_fetches = pending_contract_fetches.len();
                    let waiters_len = contract_waiters.lock().len();
                    let relay_inflight =
                        crate::operations::get::op_ctx_task::RELAY_INFLIGHT
                            .load(Ordering::Relaxed);
                    let relay_spawned =
                        crate::operations::get::op_ctx_task::RELAY_SPAWNED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_completed =
                        crate::operations::get::op_ctx_task::RELAY_COMPLETED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_dedup_rejects =
                        crate::operations::get::op_ctx_task::RELAY_DEDUP_REJECTS
                            .load(Ordering::Relaxed);
                    let relay_active_txs = active_relay_get_txs.len();
                    let relay_update_inflight =
                        crate::operations::update::op_ctx_task::RELAY_UPDATE_INFLIGHT
                            .load(Ordering::Relaxed);
                    let relay_update_spawned =
                        crate::operations::update::op_ctx_task::RELAY_UPDATE_SPAWNED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_update_completed =
                        crate::operations::update::op_ctx_task::RELAY_UPDATE_COMPLETED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_update_dedup_rejects =
                        crate::operations::update::op_ctx_task::RELAY_UPDATE_DEDUP_REJECTS
                            .load(Ordering::Relaxed);
                    let relay_update_active_txs = active_relay_update_txs.len();
                    let relay_put_inflight =
                        crate::operations::put::op_ctx_task::RELAY_PUT_INFLIGHT
                            .load(Ordering::Relaxed);
                    let relay_put_spawned =
                        crate::operations::put::op_ctx_task::RELAY_PUT_SPAWNED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_put_completed =
                        crate::operations::put::op_ctx_task::RELAY_PUT_COMPLETED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_put_dedup_rejects =
                        crate::operations::put::op_ctx_task::RELAY_PUT_DEDUP_REJECTS
                            .load(Ordering::Relaxed);
                    let relay_put_active_txs = active_relay_put_txs.len();
                    let relay_subscribe_inflight =
                        crate::operations::subscribe::op_ctx_task::RELAY_SUBSCRIBE_INFLIGHT
                            .load(Ordering::Relaxed);
                    let relay_subscribe_spawned =
                        crate::operations::subscribe::op_ctx_task::RELAY_SUBSCRIBE_SPAWNED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_subscribe_completed =
                        crate::operations::subscribe::op_ctx_task::RELAY_SUBSCRIBE_COMPLETED_TOTAL
                            .load(Ordering::Relaxed);
                    let relay_subscribe_dedup_rejects =
                        crate::operations::subscribe::op_ctx_task::RELAY_SUBSCRIBE_DEDUP_REJECTS
                            .load(Ordering::Relaxed);
                    let relay_subscribe_active_txs = active_relay_subscribe_txs.len();
                    let relay_connect_active_txs = active_relay_connect_txs.len();
                    tracing::info!(
                        target: "memory_stats",
                        tick = tick_count,
                        // No DashMaps for ops_connect / ops_get /
                        // ops_put / ops_update / ops_subscribe —
                        // always 0.
                        ops_connect = 0,
                        ops_put = 0,
                        ops_get = 0,
                        ops_subscribe = 0,
                        ops_update = 0,
                        ops_under_progress = ops_sizes.under_progress,
                        pending_contract_fetches = pending_fetches,
                        contract_waiters = waiters_len,
                        relay_inflight = relay_inflight,
                        relay_spawned = relay_spawned,
                        relay_completed = relay_completed,
                        relay_dedup_rejects = relay_dedup_rejects,
                        relay_active_txs = relay_active_txs,
                        relay_update_inflight = relay_update_inflight,
                        relay_update_spawned = relay_update_spawned,
                        relay_update_completed = relay_update_completed,
                        relay_update_dedup_rejects = relay_update_dedup_rejects,
                        relay_update_active_txs = relay_update_active_txs,
                        relay_put_inflight = relay_put_inflight,
                        relay_put_spawned = relay_put_spawned,
                        relay_put_completed = relay_put_completed,
                        relay_put_dedup_rejects = relay_put_dedup_rejects,
                        relay_put_active_txs = relay_put_active_txs,
                        relay_subscribe_inflight = relay_subscribe_inflight,
                        relay_subscribe_spawned = relay_subscribe_spawned,
                        relay_subscribe_completed = relay_subscribe_completed,
                        relay_subscribe_dedup_rejects = relay_subscribe_dedup_rejects,
                        relay_subscribe_active_txs = relay_subscribe_active_txs,
                        relay_connect_active_txs = relay_connect_active_txs,
                        "memory stats"
                    );
                }

                // Periodically clean up stale contract_waiters entries where the
                // receiver has been dropped (e.g., operation timed out). Without this,
                // the map grows unboundedly under sustained load (#2928).
                if tick_count % WAITER_CLEANUP_EVERY_N_TICKS == 0 {
                    let mut waiters = contract_waiters.lock();
                    let before = waiters.len();
                    waiters.retain(|_id, senders| {
                        // Remove senders whose receiver was dropped
                        senders.retain(|sender| !sender.is_closed());
                        !senders.is_empty()
                    });
                    let after = waiters.len();
                    if before != after {
                        tracing::info!(
                            before,
                            after,
                            removed = before - after,
                            "Cleaned up stale contract_waiters entries"
                        );
                    }
                }


                // Periodically clean up stale pending_contract_fetches,
                // expired BroadcastDedupCache entries, and live-tracker
                // entries for transactions that never completed, every 60s.
                if tick_count % 12 == 0 {
                    let cooldown_ms = crate::operations::update::CONTRACT_FETCH_COOLDOWN_MS;
                    let now_ms = crate::config::GlobalSimulationTime::read_time_ms();
                    pending_contract_fetches.retain(|_, ts| {
                        now_ms.saturating_sub(*ts) < cooldown_ms * 2
                    });
                    broadcast_dedup_cache.sweep_expired(interest_time_source.now());
                    // #4565: the only removal path for transactions that are
                    // sent but never reach `completed()` (relayed UPDATE
                    // broadcasts, gossip's `Transaction::NULL`) on a peer that
                    // stays connected.
                    let swept = live_tx_tracker.sweep_expired();
                    if swept > 0 {
                        tracing::debug!(
                            swept,
                            tracked = live_tx_tracker.tracked_transaction_count(),
                            "Swept live transactions past their retention"
                        );
                    }
                }

                let old_missing = std::mem::take(&mut delayed);
                // An op deferred last tick (still `under_progress`, inside the
                // 5x TTL cutoff) is timed out now. Every op runs on a driver
                // that owns its own timeout reporting (via
                // `Relay*InflightGuard` failure paths or
                // `RetryLoopOutcome::Exhausted`), so nothing is re-deferred.
                for tx in old_missing {
                    ops.under_progress.remove(&tx);
                    tracing::info!(
                        tx = %tx,
                        tx_type = ?tx.transaction_type(),
                        elapsed_ms = tx.elapsed().as_millis(),
                        ttl_ms = crate::config::OPERATION_TTL.as_millis(),
                        "Transaction timed out"
                    );

                    notify_transaction_timeout(&event_loop_notifier, tx);
                    live_tx_tracker.remove_finished_transaction(tx);

                    // Clean up request router to prevent stale entries from blocking
                    // subsequent requests for the same resource after timeout
                    if let Some(router) = request_router.get() {
                        router.complete_operation(tx);
                    }
                }

                // notice the use of reverse so the older transactions are removed instead of the newer ones
                let older_than: Reverse<Transaction> = Reverse(Transaction::ttl_transaction());
                // Absolute cutoff for under_progress ops: 5× normal TTL (5 minutes).
                // Without this, operations stuck in under_progress are exempt from GC forever.
                let absolute_cutoff: Reverse<Transaction> =
                    Reverse(Transaction::ttl_transaction_with_multiplier(
                        crate::config::UNDER_PROGRESS_TTL_MULTIPLIER,
                    ));
                for Reverse(tx) in ttl_set.split_off(&older_than).into_iter() {
                    if ops.under_progress.contains(&tx) {
                        // Allow extended lifetime unless absolute timeout exceeded.
                        // Reverse flips ordering: Reverse(tx) < absolute_cutoff means
                        // tx is newer than the 5× TTL cutoff, so keep it alive.
                        if Reverse(tx) < absolute_cutoff {
                            delayed.push(tx);
                            continue;
                        }
                        tracing::warn!(tx = %tx, "Cleaning up under_progress op that exceeded absolute timeout (5× TTL)");
                        ops.under_progress.remove(&tx);
                    }
                    // Every op owns its own timeout reporting, so the GC
                    // sweep has nothing else to remove per op. Live-tracker
                    // entries are swept by age above (#4565).
                }
            },
        }
    }
    // Do NOT return: this task is registered with `BackgroundTaskMonitor`,
    // whose `wait_for_any_exit` treats a clean return as a fatal "task exited
    // unexpectedly". Per the #4292 convention a monitored task whose work has
    // ended parks on a future that never completes and holds no CPU.
    std::future::pending::<()>().await;
}

#[cfg(test)]
mod tests {
    use super::super::network_bridge::event_loop_notification_channel;
    use super::*;
    use crate::config::GlobalSimulationTime;
    use crate::node::network_bridge::EventLoopNotificationsReceiver;
    use either::Either;
    use tokio::time::{Duration, Instant, timeout};

    /// ANT-2026-OZWLXLHH: `OpManager::completed` used to insert every finished
    /// transaction into a set that nothing read and nothing removed from (the
    /// sweep that drained it has had no sender since #4110), so a long-running
    /// node grew by one entry per client operation, forever. A source-level
    /// pin, because the fix is the absence of a field: no behaviour is left to
    /// observe.
    #[test]
    fn completed_does_not_record_finished_transactions_in_an_unbounded_set() {
        const SRC: &str = include_str!("op_state_manager.rs");
        let prod = &SRC[..SRC.find("#[cfg(test)]\nmod tests {").expect("test module")];
        let start = prod.find("pub fn completed(").expect("completed() exists");
        let body = &prod[start..start + prod[start..].find("\n    }\n").expect("end of fn")];
        assert!(
            !body.contains(".insert("),
            "completed() must not accumulate transactions: {body}"
        );
        // Needles are split so this test does not match itself.
        assert!(
            !prod.contains(&["ops.", "completed"].concat()),
            "no production code may touch an ops.completed set"
        );
        assert!(
            !prod.contains(&["completed: ", "DashSet"].concat()),
            "Ops must not hold a completed set"
        );
    }

    /// Piece-D H2 pin (keystone step-2, #4642): the strictly-farther
    /// downstream-subscriber filter the reconcile input-builder delegates to
    /// (`has_farther_downstream_subscriber` → [`has_strictly_farther`]) MUST
    /// EXCLUDE a subscriber at exactly our distance (bit-identical) and use
    /// EXACT `Distance` ordering, never the epsilon-fuzzy `PartialEq`. A
    /// closer/equal (upstream) peer counting as farther demand would let mutual
    /// co-hosts perpetuate each other's leases so collapse never terminates
    /// (hosting-invariants piece-D, design §4/§6). Feeds bit-identical distances
    /// exactly as the H2 obligation on the builder requires.
    #[test]
    fn has_strictly_farther_excludes_equal_uses_exact_ordering() {
        let my = Distance::new(0.3);

        // Bit-identical (exactly our distance) ⇒ excluded.
        assert!(
            !has_strictly_farther(my, std::iter::once(Distance::new(0.3))),
            "a subscriber at exactly our distance must be excluded (the closer/upstream peer)"
        );
        // Strictly closer ⇒ excluded.
        assert!(
            !has_strictly_farther(my, std::iter::once(Distance::new(0.2))),
            "a strictly-closer subscriber must be excluded"
        );
        // Strictly farther ⇒ included.
        assert!(
            has_strictly_farther(my, std::iter::once(Distance::new(0.4))),
            "a strictly-farther subscriber must be included"
        );

        // Epsilon boundary: one ULP FARTHER than `my` is epsilon-`==` to it (a
        // fuzzy `==` filter would wrongly treat it as equal ⇒ excluded) but
        // EXACT `cmp` orders it Greater ⇒ included. This is the exact-vs-epsilon
        // bug the guard prevents (`ring/location.rs:223-243`).
        let one_ulp_farther = Distance::new(f64::from_bits(0.3_f64.to_bits() + 1));
        assert_eq!(
            one_ulp_farther, my,
            "one ULP apart is epsilon-equal under Distance PartialEq"
        );
        assert!(
            has_strictly_farther(my, std::iter::once(one_ulp_farther)),
            "exact cmp includes a one-ULP-farther subscriber that a fuzzy `==` would exclude"
        );

        // Mixed sets: any strictly-farther member triggers; equal + closer alone
        // do not.
        assert!(
            has_strictly_farther(
                my,
                [Distance::new(0.3), Distance::new(0.2), Distance::new(0.45)].into_iter()
            ),
            "any strictly-farther subscriber in the set triggers"
        );
        assert!(
            !has_strictly_farther(my, [Distance::new(0.3), Distance::new(0.1)].into_iter()),
            "equal + closer only ⇒ no farther demand"
        );
        // Empty ⇒ false.
        assert!(!has_strictly_farther(my, std::iter::empty()));
    }

    /// Extract the brace-matched `{...}` block that immediately follows `anchor`
    /// in `src` (source-scrape helper for the drives-nothing pins). Panics if the
    /// anchor is absent or the braces are unbalanced.
    fn braced_block_after<'a>(src: &'a str, anchor: &str) -> &'a str {
        let start = src
            .find(anchor)
            .unwrap_or_else(|| panic!("anchor not found: {anchor}"));
        let brace = src[start..]
            .find('{')
            .expect("anchor must be followed by a block");
        let body_start = start + brace + 1;
        let bytes = src.as_bytes();
        let mut depth = 1i32;
        let mut i = body_start;
        while i < bytes.len() {
            match bytes[i] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &src[body_start..i];
                    }
                }
                _ => {}
            }
            i += 1;
        }
        panic!("unbalanced braces after anchor: {anchor}");
    }

    /// FLIP pin (keystone P6, #4642): the collapse teardown
    /// `send_unsubscribe_upstream` still drives the wire `Unsubscribe` off the
    /// STORED `is_upstream` flag and the local `ring.unsubscribe` (the narrow flip
    /// KEEPS the stored upstream identity — it does NOT compute-upstream-
    /// everywhere), and it STILL records the upstream-IDENTITY shadow
    /// (`record_upstream_divergence_comparison`, unflipped). The record-only
    /// reconcile COLLAPSE action-set shadow that used to live inside this function
    /// is GONE — the collapse DECISION now DRIVES one level up
    /// (`reconcile_wants_collapse` at the callers), so the function must no longer
    /// build a reconcile snapshot or run the action-set comparator here.
    #[test]
    fn send_unsubscribe_upstream_drives_off_stored_upstream_after_flip() {
        const SRC: &str = include_str!("op_state_manager.rs");
        let start = SRC
            .find("pub async fn send_unsubscribe_upstream(")
            .expect("send_unsubscribe_upstream must exist");
        // Bound the scan to this function so later functions can't satisfy the
        // markers by accident (next `\n    pub ` item after the signature).
        let rest = &SRC[start + 1..];
        let end = rest
            .find("\n    pub ")
            .map(|e| start + 1 + e)
            .unwrap_or(SRC.len());
        let body = &SRC[start..end];

        // Teardown still uses the STORED upstream identity + local ring.unsubscribe:
        assert!(
            body.contains("interest.is_upstream"),
            "collapse must still locate the upstream via the stored is_upstream flag \
             (narrow flip keeps the stored flag)"
        );
        assert!(
            body.contains("self.ring.unsubscribe(contract)"),
            "collapse must still drop the local lease via ring.unsubscribe"
        );
        // The upstream-IDENTITY shadow (stored vs computed) STAYS wired, unflipped:
        assert!(
            body.contains("record_upstream_divergence_comparison"),
            "the upstream computed-vs-stored IDENTITY shadow must keep running \
             (unflipped per the narrow-flip scope)"
        );
        // The record-only reconcile COLLAPSE action-set shadow is GONE from here —
        // the decision drives at the callers (reconcile_wants_collapse). No reconcile
        // snapshot build and no action-set comparator inside this function.
        assert!(
            !body.contains("build_reconcile_inputs"),
            "the collapse decision drives one level up (reconcile_wants_collapse); \
             send_unsubscribe_upstream must no longer build a reconcile snapshot"
        );
        assert!(
            !body.contains("ReconcileShadowSite::Collapse"),
            "send_unsubscribe_upstream must no longer record the Collapse shadow — \
             the repurposed Collapse counter is recorded in reconcile_wants_collapse"
        );
    }

    /// FLIP pin (keystone P6, #4642): the COLLAPSE decision is DRIVEN by the
    /// reconcile controller. `reconcile_wants_collapse` applies the pure
    /// `reconcile::wants_collapse` gate, fails SAFE (does NOT collapse) on a
    /// distance-blind snapshot, and all three collapse-decision sites gate on it
    /// instead of the legacy ANY-downstream `should_unsubscribe_upstream`.
    #[test]
    fn collapse_decision_is_reconcile_driven() {
        const SRC: &str = include_str!("op_state_manager.rs");
        let gate = braced_block_after(SRC, "pub(crate) fn reconcile_wants_collapse(");
        assert!(
            gate.contains("reconcile::wants_collapse(&inputs)"),
            "reconcile_wants_collapse must apply the pure wants_collapse gate"
        );
        assert!(
            gate.contains("build_reconcile_inputs"),
            "reconcile_wants_collapse must build a FRESH at-emission snapshot"
        );
        // Fail-safe: the distance-blind (`else`) arm must return false (do NOT
        // collapse) — the mirror of reconcile_wants_renewal's keep-renewing default.
        let blind = gate
            .find("build_reconcile_inputs(contract) else")
            .expect("reconcile_wants_collapse must guard the distance-blind snapshot");
        let after = &gate[blind..];
        let arm_end = after.find('}').expect("let-else arm must close");
        assert!(
            after[..arm_end].contains("return false"),
            "reconcile_wants_collapse must FAIL SAFE (return false, do not collapse) \
             when the snapshot is distance-blind"
        );

        // All three collapse-decision sites gate on reconcile_wants_collapse, each
        // passing its pre-flip per-site counter (maintenance-loop + client-disconnect
        // → Collapse; inbound-unsubscribe → InboundUnsubscribe).
        let ring = include_str!("../ring.rs");
        assert!(
            ring.contains("op_manager.reconcile_wants_collapse(")
                && ring.contains("ReconcileShadowSite::Collapse"),
            "the renewal-loop downstream-expiry collapse must gate on \
             reconcile_wants_collapse (Collapse site)"
        );
        let client = include_str!("../client_events.rs");
        assert!(
            client.contains("op_manager.reconcile_wants_collapse(")
                && client.contains("ReconcileShadowSite::Collapse"),
            "the client-disconnect collapse must gate on reconcile_wants_collapse \
             (Collapse site)"
        );
        let sub = include_str!("../operations/subscribe.rs");
        assert!(
            sub.contains("op_manager.reconcile_wants_collapse(")
                && sub.contains("ReconcileShadowSite::InboundUnsubscribe"),
            "the inbound-unsubscribe collapse must gate on reconcile_wants_collapse \
             (InboundUnsubscribe site)"
        );
        // The legacy ANY-downstream predicate must no longer GATE any of the three
        // collapse teardowns (matched on the `ring.should_unsubscribe_upstream(`
        // call form, so the explanatory comments that name it don't false-trip). It
        // survives only as the post-flip legibility baseline inside
        // reconcile_wants_collapse and as a Ring/hosting helper.
        assert!(
            !ring.contains("if ring.should_unsubscribe_upstream(contract)"),
            "the renewal-loop collapse must no longer gate on ring.should_unsubscribe_upstream"
        );
        assert!(
            !client.contains("ring.should_unsubscribe_upstream"),
            "the client-disconnect collapse must no longer gate on ring.should_unsubscribe_upstream"
        );
        assert!(
            !sub.contains("ring.should_unsubscribe_upstream"),
            "the inbound-unsubscribe collapse must no longer gate on ring.should_unsubscribe_upstream"
        );
    }

    /// Wiring pin (Codex P2 fix, #4642): the reconcile input-builder MUST feed
    /// recent local GET/PUT access into `has_recent_local_client_access`, and the
    /// collapse-gate legibility baseline MUST factor it out. Without the builder
    /// wiring, `contract_in_use` (which now ORs the field) would always see it
    /// `false` and the P6 flip would collapse a read-only / PUT-only contract —
    /// the regression this fix closes (invariant 3: reads/PUTs are permanent
    /// demand). The renewal gate reads the signal without the builder; see
    /// `renewal_gate_honours_each_demand_signal` in `ring.rs`.
    #[test]
    fn build_reconcile_inputs_wires_recent_local_client_access() {
        const SRC: &str = include_str!("op_state_manager.rs");
        let builder = braced_block_after(SRC, "pub(crate) fn build_reconcile_inputs(");
        assert!(
            builder.contains("has_recent_local_client_access: self")
                && builder.contains("has_recent_local_client_access(contract)"),
            "build_reconcile_inputs must populate has_recent_local_client_access from \
             ring.has_recent_local_client_access(contract) so the P6 collapse gate \
             honors read/PUT demand (invariant 3)"
        );
        let gate = braced_block_after(SRC, "pub(crate) fn reconcile_wants_collapse(");
        assert!(
            gate.contains("!self.ring.has_recent_local_client_access(contract)"),
            "the collapse-gate legibility baseline must factor out recent-access so the \
             divergence counter isolates the strict-farther difference"
        );
    }

    /// Connection-drop disconnect bookkeeping pin: `on_ring_connection_lost`
    /// keeps its production disconnect bookkeeping alongside its driven re-root.
    #[test]
    fn on_ring_connection_lost_keeps_disconnect_bookkeeping() {
        const SRC: &str = include_str!("op_state_manager.rs");
        let drop_body = braced_block_after(SRC, "pub(crate) fn on_ring_connection_lost(");
        assert!(
            drop_body.contains("on_peer_disconnected")
                && drop_body.contains("schedule_deferred_removal"),
            "on_ring_connection_lost must still do the production disconnect bookkeeping"
        );
    }

    /// FLIP pin (#4642 piece F): the connection-drop re-root is DRIVEN, not a
    /// record-only shadow, AND is interest-gated + storm-safe. This is the
    /// counterpart to `collapse_decision_is_reconcile_driven` for the piece-F flip.
    ///
    /// Asserts, by source scrape:
    /// - `on_ring_connection_lost` drives a prompt re-root via
    ///   `spawn_prompt_reroots` (the old record-only `|_| Vec::new()` arm is gone).
    /// - `spawn_prompt_reroots` carries every storm-safety guard: the zero-connection
    ///   guard, the bounded candidate scan, the per-drop cap
    ///   (`MAX_PROMPT_REROOTS_PER_DROP`), the per-contract backoff/dedup
    ///   (`can_request_subscription` + `mark_subscription_pending`), the interest
    ///   gate (`reconcile_wants_reroot`, so a demandless copy is NOT re-rooted), and
    ///   the shared make-before-break spawn path (`spawn_renewal_subscribe_task`).
    #[test]
    fn connection_drop_re_root_is_driven() {
        const SRC: &str = include_str!("op_state_manager.rs");

        let drop_body = braced_block_after(SRC, "pub(crate) fn on_ring_connection_lost(");
        assert!(
            drop_body.contains("spawn_prompt_reroots"),
            "on_ring_connection_lost must DRIVE a prompt re-root via spawn_prompt_reroots"
        );
        assert!(
            !drop_body.contains("|_| Vec::new()"),
            "the shadow's `production never re-roots` (|_| Vec::new()) arm must be gone"
        );

        // The non-spawning storm-safety guards live in the SELECTION half.
        let select = braced_block_after(SRC, "pub(crate) fn select_prompt_reroots(");
        // Guard 1: zero-connection.
        assert!(
            select.contains("open_connections() == 0"),
            "select_prompt_reroots must have a zero-connection guard"
        );
        // Guards 2 + 3: bounded scan + per-drop storm cap.
        assert!(
            select.contains("subscribed_keys_in") && select.contains("MAX_PROMPT_REROOTS_PER_DROP"),
            "select_prompt_reroots must bound the candidate scan AND cap re-roots per \
             drop (the storm bound)"
        );
        // Guard 4: per-contract backoff.
        assert!(
            select.contains("can_request_subscription"),
            "select_prompt_reroots must apply per-contract backoff"
        );
        // Guard 5: interest gate — demandless copies are NOT re-rooted.
        assert!(
            select.contains("reconcile_wants_reroot"),
            "select_prompt_reroots must be interest-gated via reconcile_wants_reroot"
        );
        // Guard 6 (spawn half): pending-dedup claim + shared make-before-break spawn.
        let reroot = braced_block_after(SRC, "pub(crate) fn spawn_prompt_reroots(");
        assert!(
            reroot.contains("mark_subscription_pending"),
            "spawn_prompt_reroots must claim the per-contract slot (pending-dedup)"
        );
        assert!(
            reroot.contains("spawn_renewal_subscribe_task"),
            "spawn_prompt_reroots must spawn via the shared renewal path \
             (make-before-break, single source of truth)"
        );

        // The interest gate keys on the ReRootSearch action specifically.
        let gate = braced_block_after(SRC, "pub(crate) fn reconcile_wants_reroot(");
        assert!(
            gate.contains("Action::ReRootSearch"),
            "reconcile_wants_reroot must gate on the ReRootSearch action"
        );
        assert!(
            gate.contains("return false"),
            "reconcile_wants_reroot must fail SAFE (do not re-root) on a \
             distance-blind snapshot"
        );
    }

    // ===== Connection-drop PROMPT re-root behavioral tests (#4642 piece F) =====

    /// Build a minimal real `OpManager` (Local mode) for the connection-drop
    /// re-root behavioral tests. Mirrors the executor pool_tests builder. Returns
    /// the op_manager plus a guard box that keeps the receivers + task monitor
    /// alive for the test scope.
    async fn build_reroot_test_op_manager(id: &str) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
        build_reroot_test_op_manager_with_max_connections(id, None).await
    }

    async fn build_reroot_test_op_manager_with_max_connections(
        id: &str,
        max_connections: Option<usize>,
    ) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
        let mut config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        config_args.network_api.max_connections = max_connections;
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (notification_rx, notification_tx) = event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, wait_for_event) =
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
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);
        let guards: Box<dyn std::any::Any> = Box::new((
            notification_rx,
            ch_channel,
            wait_for_event,
            result_router_rx,
            task_monitor,
        ));
        (op_manager, guards)
    }

    /// Give the node a known own address (so reconcile snapshots are not
    /// distance-blind — `own_location().location()` derives from the own address)
    /// plus one live connection (so the zero-connection guard passes). The
    /// connection is NOT announced as co-hosting anything, so it never becomes
    /// anyone's computed upstream.
    fn seed_location_and_one_connection(op_manager: &OpManager) {
        let self_addr: std::net::SocketAddr = "127.0.0.1:12000".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(self_addr);
        assert!(
            op_manager
                .ring
                .connection_manager
                .own_location()
                .location()
                .is_some(),
            "own location must be resolvable so reconcile snapshots are not distance-blind"
        );
        let peer_kp = crate::transport::TransportKeypair::new();
        let peer_addr: std::net::SocketAddr = "127.0.0.1:34567".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.9),
            peer_addr,
            peer_kp.public().clone(),
            false,
        ));
        assert!(op_manager.ring.open_connections() > 0);
    }

    fn reroot_contract_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            freenet_stdlib::prelude::CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    /// Register `hub` as co-hosting every `contracts` instance, returning the set
    /// the disconnect handler would resolve (`contracts_for_peer`).
    fn register_hub_cohosting(
        op_manager: &OpManager,
        hub: &crate::transport::TransportPublicKey,
        contracts: &[ContractInstanceId],
    ) -> HashSet<ContractInstanceId> {
        op_manager.neighbor_hosting.handle_message(
            hub,
            crate::message::NeighborHostingMessage::HostingAnnounce {
                added: contracts.to_vec(),
                removed: vec![],
                is_response: false,
            },
        );
        op_manager.neighbor_hosting.contracts_for_peer(hub)
    }

    /// #7074: a leaf announces to its gateway what it hosts, but is not chosen to
    /// send a request to, even when it is closest to the contract. It does get
    /// the heartbeat that repairs lost updates. A ring peer gets both.
    #[tokio::test(flavor = "current_thread")]
    async fn a_leaf_hosting_a_contract_is_no_target_for_requests() {
        let (op_manager, _guards) =
            build_reroot_test_op_manager_with_max_connections("7074-leaf-host", None).await;
        let connections = &op_manager.ring.connection_manager;
        let leaf: std::net::SocketAddr = "[2001:db8:7074:2::1]:1".parse().unwrap();
        let peer: std::net::SocketAddr = "198.51.100.2:1".parse().unwrap();
        for (addr, seed, is_leaf) in [(leaf, 0x73, true), (peer, 0x74, false)] {
            let location = crate::ring::Location::from_address(&addr);
            let host = crate::transport::TransportKeypair::new().public().clone();
            // A contract that the host is closer to than this node is.
            let own = std::net::SocketAddr::from(([192, 0, 2, 74], 31337));
            connections.set_own_addr_local_for_test(own);
            let own = crate::ring::Location::from_address(&own);
            let key = (0..=u8::MAX)
                .map(|n| {
                    ContractKey::from_id_and_code(
                        ContractInstanceId::new([n.wrapping_add(seed); 32]),
                        freenet_stdlib::prelude::CodeHash::new([n; 32]),
                    )
                })
                .find(|key| {
                    let at = crate::ring::Location::from(key);
                    location.distance(at) < own.distance(at)
                })
                .unwrap();
            if is_leaf {
                connections.add_leaf(addr, host.clone()).unwrap();
            } else {
                assert!(connections.add_connection(location, addr, host.clone(), false));
            }
            register_hub_cohosting(&op_manager, &host, &[*key.id()]);
            let advertised = op_manager.neighbor_hosting.neighbors_with_contract(&key);
            assert_eq!(advertised, std::slice::from_ref(&host));

            let sender = std::net::SocketAddr::from(([192, 0, 2, 75], 1));
            let chosen = [
                crate::operations::consult_advertised_hosts(&op_manager, key.id(), 3, |_| false)
                    .pop()
                    .map(|(peer, _)| peer),
                op_manager
                    .ring
                    .most_keyward_hosting_neighbor(key.id(), &advertised),
                crate::operations::update::op_ctx_task::advertised_update_target(
                    &op_manager,
                    &key,
                    &advertised,
                    sender,
                ),
            ]
            .map(|peer| peer.and_then(|peer| peer.socket_addr()));
            assert_eq!(chosen, [(!is_leaf).then_some(addr); 3]);
            assert!(connections.is_heartbeat_peer(addr, &host));
            assert!(connections.heartbeat_peers().contains(&(addr, host)));
        }
    }

    /// #7074: a leaf depends on its gateway for updates wherever its address
    /// would place it on the ring, so its subscription always keeps the
    /// gateway subscribed. A ring peer's does only when it is farther out.
    #[tokio::test(flavor = "current_thread")]
    async fn a_leaf_counts_as_a_farther_subscriber_at_any_location() {
        let (op_manager, _guards) =
            build_reroot_test_op_manager_with_max_connections("7074-leaf-demand", None).await;
        let connections = &op_manager.ring.connection_manager;
        let leaf: std::net::SocketAddr = "[2001:db8:7074:1::1]:1".parse().unwrap();
        let peer: std::net::SocketAddr = "198.51.100.1:1".parse().unwrap();
        for (addr, seed, is_leaf) in [(leaf, 0x71, true), (peer, 0x72, false)] {
            let key = reroot_contract_key(seed);
            let subscriber = crate::transport::TransportKeypair::new().public().clone();
            // This node is at the key itself, so no peer is closer; then
            // opposite it, so every peer is.
            let at_key = crate::ring::Location::from(&key);
            let opposite = crate::ring::Location::new((at_key.as_f64() + 0.5) % 1.0);
            if is_leaf {
                connections.add_leaf(addr, subscriber.clone()).unwrap();
            } else {
                let location = crate::ring::Location::from_address(&addr);
                assert!(connections.add_connection(location, addr, subscriber.clone(), false));
            }
            assert!(!op_manager.has_farther_downstream_subscriber(&key, at_key));
            op_manager
                .ring
                .add_downstream_subscriber(&key, crate::ring::PeerKey(subscriber));
            assert!(op_manager.has_farther_downstream_subscriber(&key, at_key));
            assert_eq!(
                op_manager.has_farther_downstream_subscriber(&key, opposite),
                is_leaf
            );
        }
    }

    /// Shared fixture for the #5147 target-list tests: an op-manager whose
    /// advertised co-host set for one contract is `count` connected peers.
    ///
    /// Returns the contract key, this node's address, and the co-hosts'
    /// keypairs in the order they were added.
    async fn cohost_fixture(
        id: &str,
        count: usize,
    ) -> (
        Arc<OpManager>,
        Box<dyn std::any::Any>,
        ContractKey,
        std::net::SocketAddr,
        Vec<crate::transport::TransportKeypair>,
    ) {
        let (op_manager, guards) = build_reroot_test_op_manager_with_max_connections(
            id,
            Some(count.max(crate::ring::Ring::DEFAULT_MAX_CONNECTIONS)),
        )
        .await;
        let self_addr: std::net::SocketAddr = "127.0.0.1:12000".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(self_addr);

        let key = reroot_contract_key(0x5B);
        let cid = *key.id();
        let mut keypairs = Vec::with_capacity(count);
        for i in 0..count {
            let kp = crate::transport::TransportKeypair::new();
            let addr: std::net::SocketAddr = format!("127.0.0.1:{}", 21000 + i).parse().unwrap();
            assert!(op_manager.ring.connection_manager.add_connection(
                crate::ring::Location::new(0.1 + (i as f64) * 0.001),
                addr,
                kp.public().clone(),
                false,
            ));
            op_manager.neighbor_hosting.handle_message(
                kp.public(),
                crate::message::NeighborHostingMessage::HostingAnnounce {
                    added: vec![cid],
                    removed: vec![],
                    is_response: false,
                },
            );
            keypairs.push(kp);
        }
        (op_manager, guards, key, self_addr, keypairs)
    }

    fn addr_of(
        op_manager: &OpManager,
        kp: &crate::transport::TransportKeypair,
    ) -> std::net::SocketAddr {
        op_manager
            .ring
            .connection_manager
            .get_peer_by_pub_key(kp.public())
            .and_then(|pkl| pkl.socket_addr())
            .expect("co-host must resolve")
    }

    fn target_addrs(
        result: &crate::operations::update::BroadcastTargetResult,
    ) -> std::collections::HashSet<std::net::SocketAddr> {
        result
            .targets
            .iter()
            .filter_map(|p| p.socket_addr())
            .collect()
    }

    /// The core #5147 property: a relayer drops EXACTLY the peers the
    /// originator named, and nobody else.
    ///
    /// "And nobody else" is the half that matters. Over-suppression is the one
    /// failure this design refuses — a peer silently missing an update until
    /// the ~5-minute heartbeat — so the unlisted co-hosts are asserted present,
    /// not merely the listed ones absent.
    #[tokio::test(flavor = "current_thread")]
    async fn a_relayer_excludes_exactly_the_listed_peers_and_no_others() {
        use crate::ring::broadcast_coverage::{BroadcastOrigin, CoveredPeers};

        let (op_manager, _guards, key, _self_addr, kps) =
            cohost_fixture("5147-exact-exclusion", 5).await;
        let sender_addr: std::net::SocketAddr = "127.0.0.1:20000".parse().unwrap();

        let tx = crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
        let named = [kps[0].public().clone(), kps[2].public().clone()];
        let covered = CoveredPeers::from_targets(&tx, named.iter());
        let resolved = covered.resolve(&tx, kps.iter().map(|kp| kp.public()));
        assert_eq!(resolved.len(), 2, "both named peers must resolve");

        let result = op_manager
            .get_broadcast_targets_update(&key, &BroadcastOrigin::relayed(sender_addr, resolved));
        let got = target_addrs(&result);

        for (i, kp) in kps.iter().enumerate() {
            let addr = addr_of(&op_manager, kp);
            if i == 0 || i == 2 {
                assert!(
                    !got.contains(&addr),
                    "co-host {i} was on the originator's list and must be suppressed"
                );
            } else {
                assert!(
                    got.contains(&addr),
                    "co-host {i} was NOT on the list and MUST still receive the \
                     update — over-suppression is the failure mode this design \
                     refuses, because the peer would not learn of the update \
                     until the ~5-minute interest heartbeat"
                );
            }
        }
        assert_eq!(result.skipped_covered, 2, "the filter counts its own drops");
        assert_eq!(got.len(), 3);
    }

    /// A local apply carries no claim, so nothing is suppressed: byte-for-byte
    /// today's fan-out.
    #[tokio::test(flavor = "current_thread")]
    async fn a_local_apply_suppresses_nothing() {
        use crate::ring::broadcast_coverage::BroadcastOrigin;

        let (op_manager, _guards, key, _self_addr, kps) =
            cohost_fixture("5147-local-apply", 4).await;

        let result = op_manager.get_broadcast_targets_update(&key, &BroadcastOrigin::local());

        assert_eq!(result.targets.len(), kps.len());
        assert_eq!(result.skipped_covered, 0);
        assert_eq!(result.skipped_sender, 0);
    }

    /// The revived sender exclusion (#5147).
    ///
    /// This filter has existed in `get_broadcast_targets_update` since long
    /// before #5147 and was structurally DEAD: the re-fan-out call site had no
    /// sender to pass and handed in its own address, so `sender` never matched
    /// a co-host. A relayer therefore echoed every broadcast straight back to
    /// the peer that had just sent it — a 100%-wasted send on every relayed
    /// broadcast, and one the originator's target list cannot fix, because a
    /// peer never names itself on its own list.
    #[tokio::test(flavor = "current_thread")]
    async fn the_sender_is_excluded_even_when_it_names_no_one() {
        use crate::ring::broadcast_coverage::BroadcastOrigin;

        let (op_manager, _guards, key, _self_addr, kps) =
            cohost_fixture("5147-sender-exclusion", 3).await;
        let sender_addr = addr_of(&op_manager, &kps[1]);

        let result = op_manager.get_broadcast_targets_update(
            &key,
            &BroadcastOrigin::relayed(sender_addr, Default::default()),
        );
        let got = target_addrs(&result);

        assert!(
            !got.contains(&sender_addr),
            "the peer that just delivered this update must not receive it back"
        );
        assert_eq!(result.skipped_sender, 1);
        assert_eq!(got.len(), 2);
    }

    /// Over-cap truncation must lose suppression, never gain it.
    ///
    /// With more co-hosts than [`MAX_COVERED_PEERS`] the list is truncated, so
    /// some genuinely-covered peers are not named and are re-sent to. That is
    /// today's behaviour for those peers — wasted bandwidth, correct delivery.
    /// The failure this guards is the opposite one: a truncated list must never
    /// cause a peer that was NOT named to be dropped.
    #[tokio::test(flavor = "current_thread")]
    async fn over_cap_truncation_degrades_to_partial_suppression() {
        use crate::ring::broadcast_coverage::{BroadcastOrigin, CoveredPeers, MAX_COVERED_PEERS};

        let total = MAX_COVERED_PEERS + 10;
        let (op_manager, _guards, key, _self_addr, kps) =
            cohost_fixture("5147-over-cap", total).await;
        let sender_addr: std::net::SocketAddr = "127.0.0.1:20000".parse().unwrap();

        let tx = crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
        // The originator genuinely delivered to every co-host, but can only
        // name MAX_COVERED_PEERS of them.
        let covered = CoveredPeers::from_targets(&tx, kps.iter().map(|kp| kp.public()));
        assert_eq!(covered.len(), MAX_COVERED_PEERS, "the list is capped");

        let resolved = covered.resolve(&tx, kps.iter().map(|kp| kp.public()));
        let result = op_manager.get_broadcast_targets_update(
            &key,
            &BroadcastOrigin::relayed(sender_addr, resolved.clone()),
        );

        assert_eq!(
            result.skipped_covered, MAX_COVERED_PEERS,
            "exactly the named peers are suppressed"
        );
        assert_eq!(
            result.targets.len(),
            total - MAX_COVERED_PEERS,
            "the un-named remainder still receives the update — a truncated \
             list may only lose suppression, never invent it"
        );
        assert!(
            !result.targets.is_empty(),
            "over-cap must degrade toward today's behaviour, not toward silence"
        );
        // Every surviving target must be one the list did NOT name.
        for target in &result.targets {
            assert!(
                !resolved.contains(&crate::ring::PeerKey::from(target.pub_key().clone())),
                "a named peer leaked into the target set"
            );
        }
    }

    /// The sender exclusion keeps the version gate; the target LIST does not.
    ///
    /// They are deliberately NOT the same gate, and this docstring used to say
    /// they were. Conflating them is what made the whole feature inert once
    /// already: routing the list through the version table too meant a node
    /// that had never learned its gateway's version discarded every list it
    /// received, so the send side opened while the receive side failed closed.
    /// See `a_covered_list_is_honored_even_when_the_sender_version_is_unknown`,
    /// which is the cheap guard against that regression returning.
    ///
    /// The exclusion needs no wire change of its own, so it would ship
    /// unconditionally if nobody gated it — and it has the same unsafe shape as
    /// the list, since excluding the peer that delivered a payload assumes it
    /// holds what we are about to send. This asserts the gate DISCRIMINATES:
    /// pre-floor sender suppresses nothing, at-floor sender excludes the
    /// sender. Without the second half an always-closed gate would pass.
    /// A covered LIST must be honored from a sender whose version we do not know.
    ///
    /// This is the cheap guard for a regression that shipped once and was
    /// caught only by a full 7-node simulation. `31729f41a` gated BOTH halves
    /// of a relayed claim on `supports_broadcast_target_list(sender_addr)` and
    /// returned `local()` when it failed. That reads as symmetric caution, but
    /// a node does not learn its GATEWAY's version until #5167 propagates, so
    /// the lookup fails closed on exactly the highest-degree links — every list
    /// was discarded and suppression went to zero while the send path still
    /// looked healthy.
    ///
    /// The list needs no version lookup because it is self-gating: it can only
    /// arrive on `BroadcastToV2` / `BroadcastToStreamingV2`, so holding a
    /// populated one IS proof the sender supports the feature — the sender's
    /// own act, which is stronger evidence than our record of its version.
    ///
    /// Mutation that must make this red: re-hoist the
    /// `supports_broadcast_target_list` check above the resolve in
    /// `resolve_covered_peers`, or `&&` it into the list half.
    ///
    /// Note the fixture records NO version for the sender, which is what makes
    /// this the unknown-version case rather than a pre-floor one. Both take the
    /// same branch, and both must still honor the list.
    #[tokio::test(flavor = "current_thread")]
    async fn a_covered_list_is_honored_even_when_the_sender_version_is_unknown() {
        use crate::operations::update::UpdateMsg;

        let (op_manager, _guards, key, _self_addr, kps) =
            cohost_fixture("5147-list-unknown-version", 3).await;
        let sender_kp = &kps[1];
        let sender_addr = addr_of(&op_manager, sender_kp);
        let tx = crate::message::Transaction::new::<UpdateMsg>();

        // The originator names two of our co-hosts. No version is recorded for
        // it, so `supports_broadcast_target_list(sender_addr)` is false.
        let named: Vec<_> = kps.iter().take(2).map(|kp| kp.public().clone()).collect();
        let covered = crate::ring::broadcast_coverage::CoveredPeers::from_targets(
            &tx,
            named.iter().collect::<Vec<_>>().into_iter(),
        );
        assert!(
            !covered.is_empty(),
            "premise: the fixture must actually name someone, or this test \
             passes against a gate that discards everything"
        );

        let origin = crate::operations::update::op_ctx_task::resolve_covered_peers(
            &op_manager,
            &key,
            &tx,
            sender_addr,
            &covered,
        );

        assert_eq!(
            origin.sender(),
            None,
            "the sender exclusion keeps its version gate, so an unknown sender \
             must NOT be excluded"
        );

        let result = op_manager.get_broadcast_targets_update(&key, &origin);
        assert_eq!(
            result.skipped_covered,
            named.len(),
            "the covered list must still suppress the peers it named even \
             though the sender's version is unknown. Zero here is the inert-\
             feature regression: the list was discarded because a version \
             lookup failed, on precisely the links where that lookup cannot \
             succeed until #5167 propagates."
        );
        for pk in &named {
            assert!(
                !result.targets.iter().any(|t| t.pub_key() == pk),
                "a named peer survived into the fan-out"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_sender_exclusion_is_version_gated_and_fails_closed() {
        use crate::operations::update::UpdateMsg;

        let (op_manager, _guards, key, _self_addr, kps) =
            cohost_fixture("5147-sender-gate", 3).await;
        let sender_kp = &kps[1];
        let sender_addr = addr_of(&op_manager, sender_kp);
        let tx = crate::message::Transaction::new::<UpdateMsg>();
        let empty = crate::ring::broadcast_coverage::CoveredPeers::empty();

        // No version recorded — the pre-#5161 gateway-link case.
        let origin = crate::operations::update::op_ctx_task::resolve_covered_peers(
            &op_manager,
            &key,
            &tx,
            sender_addr,
            &empty,
        );
        assert_eq!(
            origin.sender(),
            None,
            "a pre-floor or unknown sender must not be excluded — this node's \
             fan-out has to stay byte-for-byte what it is today toward peers \
             that predate the feature"
        );
        let before = op_manager.get_broadcast_targets_update(&key, &origin);
        assert_eq!(before.skipped_sender, 0);
        assert_eq!(before.targets.len(), kps.len());

        // At-floor sender: the exclusion activates.
        op_manager.ring.connection_manager.record_remote_version(
            sender_addr,
            Some(crate::node::BROADCAST_TARGET_LIST_MIN_VERSION),
        );
        let origin = crate::operations::update::op_ctx_task::resolve_covered_peers(
            &op_manager,
            &key,
            &tx,
            sender_addr,
            &empty,
        );
        assert_eq!(
            origin.sender(),
            Some(&sender_addr),
            "the gate must genuinely flip; an always-closed gate would pass the \
             assertion above while the feature was inert"
        );
        let after = op_manager.get_broadcast_targets_update(&key, &origin);
        assert_eq!(after.skipped_sender, 1);
        assert_eq!(after.targets.len(), kps.len() - 1);
    }

    /// A pre-floor peer must receive BYTE-IDENTICAL traffic to today.
    ///
    /// Exercises the real gate through `target_list_for`, then builds both
    /// messages the way `broadcast_to_single_peer` does and compares the
    /// pre-floor one to a hand-built legacy `BroadcastTo`. Asserting on the
    /// serialized BYTES rather than on the variant is the point: a peer on
    /// 0.2.119 has no `BroadcastToV2` variant index, so the failure mode is not
    /// a degraded feature but a decode error that CLOSES the connection —
    /// fleet-wide churn during a staggered rollout, presenting as a transport
    /// fault.
    ///
    /// The companion `legacy_broadcast_to_encoding_is_unchanged_by_the_v2_variants`
    /// pins the encoding itself against a literal; this one pins that the
    /// routing decision actually reaches it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_pre_floor_peer_receives_the_legacy_variant_index() {
        use crate::message::DeltaOrFullState;
        use crate::node::network_bridge::broadcast_queue::target_list_for;
        use crate::operations::update::UpdateMsg;

        let (op_manager, _guards, key, _self_addr, kps) =
            cohost_fixture("5147-pre-floor-bytes", 3).await;

        let recipient_kp = &kps[0];
        let recipient_addr = addr_of(&op_manager, recipient_kp);
        let recipient = crate::ring::PeerKey::from(recipient_kp.public().clone());
        let fanout: std::sync::Arc<Vec<crate::transport::TransportPublicKey>> =
            std::sync::Arc::new(kps.iter().map(|kp| kp.public().clone()).collect());
        let tx = crate::message::Transaction::new::<UpdateMsg>();

        let payload = DeltaOrFullState::Delta(vec![7, 8, 9]);
        let summary = vec![1u8, 2];

        // The fixture never records a remote version, which is exactly the
        // pre-floor / unknown case (and, until #5161 lands, every gateway link).
        assert!(
            target_list_for(&op_manager, &tx, recipient_addr, &recipient, &fanout).is_none(),
            "an unknown peer version must route to the legacy variant"
        );
        let legacy = UpdateMsg::BroadcastTo {
            id: tx,
            key,
            payload: payload.clone(),
            sender_summary_bytes: summary.clone(),
        };
        // What a pre-floor peer receives must still decode as the LEGACY
        // variant, i.e. carry bincode variant index 1.
        //
        // This replaces an assertion that serialized the identical expression
        // twice and compared it to itself — it carried this test's name and no
        // input could make it red. The full field-order byte pin lives in
        // `update.rs::legacy_broadcast_to_encoding_is_unchanged_by_the_v2_variants`,
        // which compares against a hand-built literal; what is worth asserting
        // HERE, next to the gate decision, is that the branch the gate selects
        // is the one an old peer can parse at all.
        let legacy_bytes = bincode::serialize(&legacy).expect("serialize legacy");
        assert_eq!(
            u32::from_le_bytes(legacy_bytes[..4].try_into().expect("variant prefix")),
            1,
            "a pre-floor peer must receive bincode variant index 1 \
             (`BroadcastTo`). Any other index is a message it cannot decode, \
             and a failed decode CLOSES the connection rather than degrading."
        );

        // Now record an at-floor version and confirm the gate genuinely flips —
        // otherwise the assertion above would pass against a gate that is
        // simply always closed, and the feature would be inert.
        op_manager.ring.connection_manager.record_remote_version(
            recipient_addr,
            Some(crate::node::BROADCAST_TARGET_LIST_MIN_VERSION),
        );
        let covered = target_list_for(&op_manager, &tx, recipient_addr, &recipient, &fanout)
            .expect("an at-floor peer must get the target list");
        assert_eq!(
            covered.len(),
            kps.len() - 1,
            "the recipient is excluded from its own list; it obviously has \
             what we are sending it"
        );
        let v2 = UpdateMsg::BroadcastToV2 {
            id: tx,
            key,
            payload,
            sender_summary_bytes: summary,
            covered,
        };
        assert_ne!(
            bincode::serialize(&v2).expect("serialize v2"),
            bincode::serialize(&legacy).expect("serialize legacy"),
            "the gate must be choosing between genuinely different encodings"
        );
    }

    /// One hop only: the list a relayer SENDS is built from its own targets,
    /// never from the list it received.
    ///
    /// This is the property the security rule rests on. If a relayer forwarded
    /// (or unioned into) the claim it received, a peer three hops away would be
    /// acting on an assertion made by someone it never heard from, and a
    /// malicious relayer could suppress fan-out it has no knowledge of. Here
    /// the relayer receives a claim covering peer 0, and the list it emits is
    /// checked to (a) not contain peer 0 — a peer it did not send to cannot be
    /// claimed as covered — and (b) contain exactly the peers it did send to.
    ///
    /// Measured hop-2 suppression is already 0.99, so forwarding would buy
    /// nothing even if it were safe.
    #[tokio::test(flavor = "current_thread")]
    async fn the_list_a_relayer_emits_describes_only_its_own_sends() {
        use crate::ring::broadcast_coverage::{BroadcastOrigin, CoveredPeers};

        let (op_manager, _guards, key, _self_addr, kps) = cohost_fixture("5147-one-hop", 4).await;
        let sender_addr: std::net::SocketAddr = "127.0.0.1:20000".parse().unwrap();

        let inbound_tx = crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
        let inbound = CoveredPeers::from_targets(&inbound_tx, [kps[0].public()]);
        let resolved = inbound.resolve(&inbound_tx, kps.iter().map(|kp| kp.public()));

        let result = op_manager
            .get_broadcast_targets_update(&key, &BroadcastOrigin::relayed(sender_addr, resolved));

        // This is the same derivation the production fan-out uses: the outgoing
        // list is a function of `target_result.targets` and nothing else.
        let outbound_tx =
            crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
        let outbound =
            CoveredPeers::from_targets(&outbound_tx, result.targets.iter().map(|t| t.pub_key()));
        let named = outbound.resolve(&outbound_tx, kps.iter().map(|kp| kp.public()));

        assert!(
            !named.contains(&crate::ring::PeerKey::from(kps[0].public().clone())),
            "peer 0 was covered by the UPSTREAM sender and suppressed here, so \
             this relayer never sent to it and must not claim it did — the \
             list is an attestation of one's OWN sends, which is what makes \
             honoring it from the payload-bearing message alone sufficient"
        );
        assert_eq!(named.len(), 3, "exactly the peers this relayer sent to");
        for kp in &kps[1..] {
            assert!(named.contains(&crate::ring::PeerKey::from(kp.public().clone())));
        }
    }

    /// A list only resolves under the transaction it arrived on.
    ///
    /// The hashes are seeded with the transaction id, so a list lifted from one
    /// broadcast and replayed onto another resolves to nothing and suppresses
    /// nothing. This is the behavioural counterpart to the privacy property:
    /// the same seeding that stops an observer correlating co-host sets across
    /// transactions is what stops a replayed list from taking effect.
    #[tokio::test(flavor = "current_thread")]
    async fn a_list_replayed_onto_another_transaction_suppresses_nothing() {
        use crate::ring::broadcast_coverage::{BroadcastOrigin, CoveredPeers};

        let (op_manager, _guards, key, _self_addr, kps) = cohost_fixture("5147-tx-replay", 4).await;
        let sender_addr: std::net::SocketAddr = "127.0.0.1:20000".parse().unwrap();

        let original_tx =
            crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
        let other_tx = crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
        let covered = CoveredPeers::from_targets(&original_tx, kps.iter().map(|kp| kp.public()));

        let replayed = covered.resolve(&other_tx, kps.iter().map(|kp| kp.public()));
        assert!(replayed.is_empty(), "a replayed list resolves to nothing");

        let result = op_manager
            .get_broadcast_targets_update(&key, &BroadcastOrigin::relayed(sender_addr, replayed));
        assert_eq!(result.targets.len(), kps.len());
        assert_eq!(result.skipped_covered, 0);
    }

    /// Safety proof for #4642 step 9 (remove the Source-2 interest fan-out arm
    /// from live UPDATE propagation). At the `get_broadcast_targets_update`
    /// boundary this asserts the properties the removal must preserve:
    ///
    /// 1. An interest-only peer — registered in the interest manager but NOT
    ///    advertising via the advertisement layer — is EXCLUDED from broadcast
    ///    targets. This is the interest-but-not-yet-advertised (lagged
    ///    advertisement) case; under the old two-source model it WOULD be a
    ///    target via Source 2, and after step 9 it must not be.
    /// 2. An advertised co-host (Source 1) is still INCLUDED.
    /// 3. The advertisement-reconciliation heal restores the lagged peer: once
    ///    our view of it includes the contract it becomes a broadcast target. The
    ///    periodic interest heartbeat sends each neighbor a `HostingStateRequest`;
    ///    the neighbor replies with a `HostingStateResponse` snapshot of its
    ///    hosted set, which we full-replace into our Source-1 view
    ///    (`ring.rs::interest_heartbeat`, #4722).
    ///
    /// This is the unit-level counterpart of the lagged-advertisement
    /// convergence simulation: removing Source-2 is safe precisely because a
    /// peer that is interested-but-not-yet-advertised is reached once its
    /// advertisement lands in Source-1, live or via anti-entropy. See
    /// `.claude/rules/hosting-invariants.md` invariant 1 and
    /// `docs/design/demand-driven-hosting.md`.
    #[tokio::test(flavor = "current_thread")]
    async fn broadcast_targets_are_advertised_cohosts_only_and_heal_via_advertisement() {
        use crate::ring::interest::PeerKey;

        let (op_manager, _guards) =
            build_reroot_test_op_manager("broadcast-targets-source1-only").await;

        // Own address. The UPDATE sender is a DIFFERENT peer, so the self/sender
        // echo-skip never applies to A or B below.
        let self_addr: std::net::SocketAddr = "127.0.0.1:12000".parse().unwrap();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(self_addr);
        let sender_addr: std::net::SocketAddr = "127.0.0.1:20000".parse().unwrap();

        let key = reroot_contract_key(0x5A);
        let cid = *key.id();

        // Peer A: a connected, ADVERTISED co-host (Source 1).
        let kp_a = crate::transport::TransportKeypair::new();
        let addr_a: std::net::SocketAddr = "127.0.0.1:20001".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.3),
            addr_a,
            kp_a.public().clone(),
            false,
        ));
        op_manager.neighbor_hosting.handle_message(
            kp_a.public(),
            crate::message::NeighborHostingMessage::HostingAnnounce {
                added: vec![cid],
                removed: vec![],
                is_response: false,
            },
        );

        // Peer B: a connected peer that has registered INTEREST but has NOT yet
        // advertised (the lagged-advertisement case). It is a valid, resolvable
        // connection, so its exclusion below is due to the Source-2 removal, not
        // an unresolvable peer.
        let kp_b = crate::transport::TransportKeypair::new();
        let addr_b: std::net::SocketAddr = "127.0.0.1:20002".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.6),
            addr_b,
            kp_b.public().clone(),
            false,
        ));
        assert!(
            op_manager.interest_manager.register_peer_interest(
                &key,
                PeerKey(kp_b.public().clone()),
                None,
                false,
            ),
            "interest registration should succeed"
        );

        // BEFORE the heal: only the advertised co-host A is a target.
        let before = op_manager.get_broadcast_targets_update(
            &key,
            &crate::ring::broadcast_coverage::BroadcastOrigin::relayed(
                sender_addr,
                Default::default(),
            ),
        );
        let before_addrs: std::collections::HashSet<std::net::SocketAddr> = before
            .targets
            .iter()
            .filter_map(|p| p.socket_addr())
            .collect();
        assert!(
            before_addrs.contains(&addr_a),
            "advertised co-host (Source 1) must be a broadcast target; got {before_addrs:?}"
        );
        assert!(
            !before_addrs.contains(&addr_b),
            "interest-only peer (former Source 2) must NOT be a broadcast target after \
             #4642 step 9; got {before_addrs:?}"
        );
        assert_eq!(
            before.targets.len(),
            1,
            "exactly one target (A) before heal"
        );
        assert_eq!(before.proximity_found, 1);
        assert_eq!(
            before.interest_found, 0,
            "interest_found is vestigial after Source-2 removal and must report 0"
        );

        // THE HEAL: the periodic interest heartbeat re-pulls B's hosted set. We
        // send B a `HostingStateRequest`; B replies with a `HostingStateResponse`
        // snapshot of what it hosts, which we full-replace into our view of B
        // (`ring.rs::interest_heartbeat`, #4722). That is what moves B into
        // Source-1. (An advertised co-host may also announce proactively via
        // `HostingAnnounce`; either path lands B in the proximity cache.)
        op_manager.neighbor_hosting.handle_message(
            kp_b.public(),
            crate::message::NeighborHostingMessage::HostingStateResponse {
                contracts: vec![cid],
            },
        );

        // AFTER the heal: B is now an advertised co-host and IS a target.
        let after = op_manager.get_broadcast_targets_update(
            &key,
            &crate::ring::broadcast_coverage::BroadcastOrigin::relayed(
                sender_addr,
                Default::default(),
            ),
        );
        let after_addrs: std::collections::HashSet<std::net::SocketAddr> = after
            .targets
            .iter()
            .filter_map(|p| p.socket_addr())
            .collect();
        assert!(
            after_addrs.contains(&addr_a) && after_addrs.contains(&addr_b),
            "after the advertisement heals, BOTH co-hosts must be broadcast targets; \
             got {after_addrs:?}"
        );
        assert_eq!(after.targets.len(), 2, "both A and B after heal");
        assert_eq!(after.proximity_found, 2);
        assert_eq!(after.interest_found, 0);
    }

    /// THE re-root-storm falsifier (#4642 piece F, the load-bearing test). Drop a
    /// hub that co-hosted MANY of this peer's in-use contracts and assert the
    /// prompt re-root batch is bounded by `MAX_PROMPT_REROOTS_PER_DROP` — NOT
    /// O(contracts) simultaneous re-subscribes (the #3763 hollow-relay storm). The
    /// remaining affected contracts are left to the ordinary renewal loop at its
    /// own rate cap. Uses `select_prompt_reroots` (the non-spawning selection half)
    /// so the bound is deterministic, no task scheduling involved.
    #[tokio::test(flavor = "current_thread")]
    async fn connection_drop_prompt_reroot_is_storm_bounded() {
        let (op_manager, _guards) = build_reroot_test_op_manager("reroot-storm").await;
        seed_location_and_one_connection(&op_manager);

        // M >> cap in-use contracts, ALL co-hosted by ONE hub peer. Kept within the
        // per-drop SAMPLE cap so the scan returns them all and it is the per-drop
        // re-root cap (not the scan cap) that does the bounding this test measures.
        const _: () = assert!(MAX_PROMPT_REROOTS_PER_DROP * 3 < CONNECTION_DROP_SHADOW_SAMPLE_CAP);
        let m = MAX_PROMPT_REROOTS_PER_DROP * 3 + 1;
        let mut instance_ids = Vec::new();
        for i in 0..m {
            let key = reroot_contract_key(i as u8);
            let iid = *key.id();
            op_manager.ring.subscribe(key); // active lease → is_subscribed
            op_manager
                .ring
                .add_client_subscription(&iid, crate::client_events::ClientId::FIRST); // local client → in-use
            instance_ids.push(iid);
        }
        let hub = crate::transport::TransportKeypair::new().public().clone();
        let dropped = register_hub_cohosting(&op_manager, &hub, &instance_ids);
        assert_eq!(dropped.len(), m, "hub must co-host all {m} contracts");

        // Simulate the disconnect bookkeeping, then run the storm-safe selection.
        op_manager.neighbor_hosting.on_peer_disconnected(&hub);
        let selected = op_manager.select_prompt_reroots(&dropped);

        // THE STORM BOUND: exactly the per-drop cap, independent of m.
        assert_eq!(
            selected.len(),
            MAX_PROMPT_REROOTS_PER_DROP,
            "a hub drop affecting {m} in-use contracts must yield exactly the per-drop \
             cap ({MAX_PROMPT_REROOTS_PER_DROP}) prompt re-roots, not {m} — the re-root \
             storm bound"
        );
        // Every selected key is one of ours AND a genuine ReRootSearch candidate.
        for key in &selected {
            assert!(
                instance_ids.contains(key.id()),
                "selected must be one of ours"
            );
            assert!(
                op_manager.reconcile_wants_reroot(key),
                "selected must be a real re-root candidate"
            );
        }
    }

    /// Interest-gate falsifier (#4642 piece F): a DEMANDLESS copy co-hosted by the
    /// dropped hub is NOT re-rooted (re-rooting a demandless copy on a drop is the
    /// storm), while an IN-USE contract IS. This is the anti-storm property the
    /// whole flip hinges on.
    #[tokio::test(flavor = "current_thread")]
    async fn connection_drop_prompt_reroot_is_interest_gated() {
        let (op_manager, _guards) = build_reroot_test_op_manager("reroot-interest-gate").await;
        seed_location_and_one_connection(&op_manager);

        // In-use: a local client subscription ⇒ contract_in_use ⇒ ReRootSearch.
        let in_use = reroot_contract_key(1);
        op_manager.ring.subscribe(in_use);
        op_manager
            .ring
            .add_client_subscription(in_use.id(), crate::client_events::ClientId::FIRST);

        // Demandless: an active lease but NO local client / no downstream / no
        // recent access ⇒ NOT contract_in_use ⇒ reconcile emits a teardown, never
        // ReRootSearch.
        let idle = reroot_contract_key(2);
        op_manager.ring.subscribe(idle);

        let hub = crate::transport::TransportKeypair::new().public().clone();
        let dropped = register_hub_cohosting(&op_manager, &hub, &[*in_use.id(), *idle.id()]);
        op_manager.neighbor_hosting.on_peer_disconnected(&hub);

        let selected = op_manager.select_prompt_reroots(&dropped);
        assert!(
            selected.contains(&in_use),
            "the in-use contract must be re-rooted after its upstream dropped"
        );
        assert!(
            !selected.contains(&idle),
            "the demandless contract must NOT be re-rooted (anti-storm interest gate)"
        );
        assert!(op_manager.reconcile_wants_reroot(&in_use));
        assert!(!op_manager.reconcile_wants_reroot(&idle));
    }

    /// Make-before-break falsifier (#4642 piece F, storm-safety guard 3): issuing a
    /// prompt re-root does NOT tear down the existing subscription first — the fresh
    /// SUBSCRIBE is sent while the old lease is still held (the old upstream
    /// registration lapses on its own; the peer keeps serving its copy meanwhile,
    /// invariant 1 serve-DURING). Also confirms the per-contract pending slot is
    /// claimed (dedup) so a concurrent renewal cannot double-fire the same contract.
    #[tokio::test(flavor = "current_thread")]
    async fn connection_drop_prompt_reroot_is_make_before_break() {
        let (op_manager, _guards) = build_reroot_test_op_manager("reroot-mbb").await;
        seed_location_and_one_connection(&op_manager);

        let key = reroot_contract_key(3);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
        assert!(
            op_manager.ring.is_subscribed(&key),
            "precondition: subscribed"
        );

        let hub = crate::transport::TransportKeypair::new().public().clone();
        let dropped = register_hub_cohosting(&op_manager, &hub, &[*key.id()]);
        op_manager.neighbor_hosting.on_peer_disconnected(&hub);

        let shutdown = op_manager.ring.shutdown_token();
        let op_arc = op_manager.clone();
        op_manager.spawn_prompt_reroots(&dropped, &op_arc, &shutdown);

        // Make-before-break: the lease is STILL held immediately after issuing the
        // prompt re-root (the spawned subscribe is still in its jitter window and,
        // regardless, never tears the old lease down first).
        assert!(
            op_manager.ring.is_subscribed(&key),
            "the existing lease must NOT be torn down by the prompt re-root \
             (make-before-break)"
        );
        // The per-contract slot was claimed → a duplicate concurrent re-root/renewal
        // is blocked (dedup, storm-safety).
        assert!(
            !op_manager.ring.can_request_subscription(&key),
            "the prompt re-root must have claimed the pending slot (per-contract dedup)"
        );
    }

    // ===== Stranded-holder recovery re-root (#5846, design §5d(b)) =====

    /// A peer that just became a host through a stranded-holder recovery has a
    /// downstream (the holder) but no co-host closer to the key, so it re-roots
    /// toward the key itself: exactly one re-root, through the shared renewal
    /// path, with the per-contract slot claimed so a second call (another
    /// recovery of the same contract) spawns nothing.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_spawns_once_for_an_in_use_host() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-reroot-once").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x5D);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);

        assert!(
            op_manager.spawn_stranded_recovery_reroot(key),
            "an in-use host with no closer co-host must re-root"
        );
        assert!(
            !op_manager.ring.can_request_subscription(&key),
            "the re-root must claim the per-contract slot"
        );
        assert!(
            !op_manager.spawn_stranded_recovery_reroot(key),
            "a second recovery of the same contract must not spawn a second re-root"
        );
        assert!(
            op_manager.ring.is_subscribed(&key),
            "the re-root must not tear down the lease (make-before-break)"
        );
    }

    /// The production shape: the recovered host's ONLY demand is the stranded
    /// holder, registered as a downstream subscriber strictly farther from the
    /// key. That alone must entitle the re-root.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_counts_the_holder_as_demand() {
        let (op_manager, _guards) =
            build_reroot_test_op_manager("stranded-reroot-downstream").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x61);
        op_manager.ring.subscribe(key);

        // A holder strictly farther from the key than we are.
        let key_loc = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location")
            .distance(key_loc);
        let holder_addr = (36000u16..37000)
            .map(|port| std::net::SocketAddr::from(([127, 0, 0, 1], port)))
            .find(|addr| crate::ring::Location::from_address(addr).distance(key_loc) > own_dist)
            .expect("an address farther from the key");
        let holder = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&holder_addr),
            holder_addr,
            holder.public().clone(),
            false,
        ));
        op_manager.ring.add_downstream_subscriber(
            &key,
            crate::ring::interest::PeerKey::from(holder.public().clone()),
        );
        assert!(
            op_manager
                .build_reconcile_inputs(&key)
                .expect("not distance-blind")
                .has_farther_downstream_subscriber,
            "precondition: the holder counts as a farther downstream"
        );

        assert!(op_manager.spawn_stranded_recovery_reroot(key));
    }

    /// A contract in subscription backoff (a recent failed renewal or
    /// re-root) is not re-rooted early: the per-contract backoff is one of the
    /// storm guards the renewal loop applies too.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_respects_subscription_backoff() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-reroot-backoff").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x65);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
        assert!(op_manager.ring.mark_subscription_pending(key));
        op_manager.ring.complete_subscription_request(&key, false);
        assert!(
            !op_manager.ring.can_request_subscription(&key),
            "precondition: the failure put the contract in backoff"
        );

        assert!(!op_manager.spawn_stranded_recovery_reroot(key));
    }

    /// A banned contract is never re-rooted.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_skips_a_banned_contract() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-reroot-banned").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x62);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
        let _ = op_manager.ring.contract_ban_list.ban(
            *key.id(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );

        assert!(!op_manager.spawn_stranded_recovery_reroot(key));
    }

    /// With the event loop's notification channel more than half full the
    /// recovery re-root waits for the renewal loop, the same backpressure that
    /// loop applies to itself.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_backs_off_under_event_loop_pressure() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-reroot-pressure").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x63);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);

        let sender = op_manager.to_event_listener.notifications_sender();
        let half = sender.max_capacity() / crate::ring::Ring::RENEWAL_DEFER_CAPACITY_FRACTION;
        while sender.capacity() >= half {
            sender
                .try_send(either::Either::Right(
                    crate::message::NodeEvent::TransactionCompleted(
                        crate::message::Transaction::new::<
                            crate::operations::subscribe::SubscribeMsg,
                        >(),
                    ),
                ))
                .expect("channel has room");
        }

        assert!(!op_manager.spawn_stranded_recovery_reroot(key));
        assert!(
            op_manager.ring.can_request_subscription(&key),
            "a skipped re-root must not claim the slot"
        );
    }

    /// The live state that feeds the recovery gate: the requester's hosting
    /// advertisement and the ban list reach `RecoveryInputs`, and a peer that
    /// is not connected yields no requester at all.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_inputs_read_advertisement_and_ban_list() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-inputs").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x64);
        let iid = *key.id();
        let requester = crate::transport::TransportKeypair::new();
        let requester_addr: std::net::SocketAddr = "127.0.0.1:37001".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&requester_addr),
            requester_addr,
            requester.public().clone(),
            false,
        ));
        let inputs = |addr| {
            crate::operations::subscribe::op_ctx_task::stranded_recovery_inputs(
                &op_manager,
                iid,
                addr,
            )
        };

        let (before, peer) = inputs(requester_addr);
        assert!(peer.is_some(), "a connected requester resolves");
        assert!(!before.requester_advertises);
        assert!(!before.banned);

        register_hub_cohosting(&op_manager, requester.public(), &[iid]);
        assert!(inputs(requester_addr).0.requester_advertises);

        let _ = op_manager.ring.contract_ban_list.ban(
            iid,
            tokio::time::Instant::now() + std::time::Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );
        assert!(inputs(requester_addr).0.banned);

        let stranger: std::net::SocketAddr = "127.0.0.1:37002".parse().unwrap();
        let (unknown, peer) = inputs(stranger);
        assert!(peer.is_none());
        assert!(unknown.requester_location.is_none());
    }

    /// No demand, no re-root: a copy with a lease but no local client, no
    /// downstream and no recent access is torn down by the reconcile
    /// controller, never re-rooted (the anti-storm interest gate).
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_skips_a_demandless_copy() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-reroot-idle").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x5E);
        op_manager.ring.subscribe(key);

        assert!(!op_manager.spawn_stranded_recovery_reroot(key));
        assert!(
            op_manager.ring.can_request_subscription(&key),
            "a skipped re-root must not claim the slot"
        );
    }

    /// A connected co-host strictly closer to the key is already our upstream,
    /// so there is nothing to re-root toward: the chain has reached the mesh.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_skips_when_a_closer_cohost_exists() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-reroot-upstream").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x5F);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);

        // A co-host strictly closer to the key than we are. A connection's
        // location is derived from its address, so pick an address that lands
        // closer to the key.
        let key_loc = crate::ring::Location::from(&key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location")
            .distance(key_loc);
        let cohost_addr = (35000u16..36000)
            .map(|port| std::net::SocketAddr::from(([127, 0, 0, 1], port)))
            .find(|addr| crate::ring::Location::from_address(addr).distance(key_loc) < own_dist)
            .expect("an address closer to the key");
        let cohost = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&cohost_addr),
            cohost_addr,
            cohost.public().clone(),
            false,
        ));
        register_hub_cohosting(&op_manager, cohost.public(), &[*key.id()]);
        assert!(
            op_manager
                .build_reconcile_inputs(&key)
                .expect("not distance-blind")
                .computed_upstream
                .is_some(),
            "precondition: the co-host is our computed upstream"
        );

        assert!(!op_manager.spawn_stranded_recovery_reroot(key));
        assert!(op_manager.ring.can_request_subscription(&key));
    }

    // ===== Local-hit re-root (#6841) =====

    /// Connect a co-host strictly closer to the key than we are and register it
    /// as hosting `key`, as in
    /// `stranded_recovery_reroot_skips_when_a_closer_cohost_exists`.
    fn add_closer_cohost(
        op_manager: &OpManager,
        key: &ContractKey,
    ) -> crate::ring::interest::PeerKey {
        let key_loc = crate::ring::Location::from(key);
        let own_dist = op_manager
            .ring
            .connection_manager
            .own_location()
            .location()
            .expect("own location")
            .distance(key_loc);
        let cohost_addr = (35000u16..36000)
            .map(|port| std::net::SocketAddr::from(([127, 0, 0, 1], port)))
            .find(|addr| crate::ring::Location::from_address(addr).distance(key_loc) < own_dist)
            .expect("an address closer to the key");
        let cohost = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::from_address(&cohost_addr),
            cohost_addr,
            cohost.public().clone(),
            false,
        ));
        register_hub_cohosting(op_manager, cohost.public(), &[*key.id()]);
        assert!(
            op_manager
                .build_reconcile_inputs(key)
                .expect("not distance-blind")
                .computed_upstream
                .is_some(),
            "precondition: the co-host is our computed upstream"
        );
        crate::ring::interest::PeerKey::from(cohost.public().clone())
    }

    fn local_hit_requester(n: u8) -> std::net::SocketAddr {
        std::net::SocketAddr::from(([10, 9, 0, n], 31337))
    }

    /// A local hit on a host that sees a closer co-host but holds no upstream
    /// interest (both are unlinked copies, such as transit PUT stores) must
    /// subscribe toward it now. Answering stamped the host subscribed, so
    /// reconcile asks for neither a re-root nor a subscribe, and the recovery
    /// gate alone skips it (two-hop island, review of #6841).
    #[tokio::test(flavor = "current_thread")]
    async fn local_hit_reroot_links_a_host_below_an_unlinked_cohost() {
        let (op_manager, _guards) = build_reroot_test_op_manager("local-hit-unlinked").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x62);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
        add_closer_cohost(&op_manager, &key);

        assert!(
            !op_manager.spawn_stranded_recovery_reroot(key),
            "control: the recovery gate skips a host with a closer co-host"
        );
        assert!(
            op_manager.spawn_local_hit_reroot(key, local_hit_requester(1)),
            "a local-hit host with no upstream link must subscribe toward its closer co-host"
        );
        assert!(
            !op_manager.ring.can_request_subscription(&key),
            "the subscribe must claim the per-contract slot"
        );
    }

    /// A local hit is not demand by itself: a requester closer to the key (or
    /// one gone before we check) leaves the contract not in use, and a
    /// demandless copy below a closer co-host must not subscribe toward it,
    /// exactly as reconcile would not (review of #6841).
    #[tokio::test(flavor = "current_thread")]
    async fn local_hit_reroot_skips_a_demandless_copy_below_a_cohost() {
        let (op_manager, _guards) = build_reroot_test_op_manager("local-hit-idle").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x64);
        op_manager.ring.subscribe(key);
        add_closer_cohost(&op_manager, &key);
        assert!(
            !reconcile::contract_in_use(
                &op_manager
                    .build_reconcile_inputs(&key)
                    .expect("not distance-blind")
            ),
            "precondition: not in use"
        );

        for _ in 0..10 {
            assert!(!op_manager.spawn_local_hit_reroot(key, local_hit_requester(1)));
        }
        assert!(
            op_manager.ring.can_request_subscription(&key),
            "a skipped link must not claim the slot"
        );
        // Skips are decided before the rate limit, so they spend no tokens.
        assert!(
            op_manager
                .ring
                .stranded_recovery_limiter
                .try_admit_local_hit_reroot(local_hit_requester(1)),
            "skipped local hits must not drain the requester's bucket"
        );
    }

    /// A local-hit host already linked to its closer co-host (an upstream
    /// interest is registered) has nothing to do.
    #[tokio::test(flavor = "current_thread")]
    async fn local_hit_reroot_skips_a_host_linked_to_its_cohost() {
        let (op_manager, _guards) = build_reroot_test_op_manager("local-hit-linked").await;
        seed_location_and_one_connection(&op_manager);
        let key = reroot_contract_key(0x63);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
        let cohost = add_closer_cohost(&op_manager, &key);
        op_manager
            .interest_manager
            .register_peer_interest(&key, cohost, None, true);

        assert!(!op_manager.spawn_local_hit_reroot(key, local_hit_requester(1)));
        assert!(op_manager.ring.can_request_subscription(&key));
    }

    /// One requester subscribing to many cached contracts cannot fan out a
    /// re-root per contract: its bucket caps it, and another requester is
    /// unaffected (review of #6841).
    #[tokio::test(flavor = "current_thread")]
    async fn local_hit_reroot_is_rate_limited_per_requester() {
        let (op_manager, _guards) = build_reroot_test_op_manager("local-hit-rate").await;
        seed_location_and_one_connection(&op_manager);
        let burst = crate::ring::stranded_recovery::PER_REQUESTER_BURST as u8;
        let keys: Vec<_> = (0..burst + 2)
            .map(|n| reroot_contract_key(0x70 + n))
            .collect();
        for key in &keys {
            op_manager.ring.subscribe(*key);
            op_manager
                .ring
                .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
        }
        let spawned = keys[..burst as usize + 1]
            .iter()
            .filter(|key| op_manager.spawn_local_hit_reroot(**key, local_hit_requester(1)))
            .count();
        assert_eq!(
            spawned, burst as usize,
            "one requester is capped at its burst"
        );
        assert!(
            op_manager.spawn_local_hit_reroot(keys[burst as usize + 1], local_hit_requester(2)),
            "another requester is not starved by the first"
        );
    }

    /// With no connections there is nowhere to route a re-root.
    #[tokio::test(flavor = "current_thread")]
    async fn stranded_recovery_reroot_skips_with_no_connections() {
        let (op_manager, _guards) = build_reroot_test_op_manager("stranded-reroot-isolated").await;
        // A known location but no connection, so it is the connection guard
        // that refuses, not the distance-blind one further down.
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:12000".parse().unwrap());
        assert_eq!(op_manager.ring.open_connections(), 0);
        let key = reroot_contract_key(0x60);
        op_manager.ring.subscribe(key);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);

        assert!(!op_manager.spawn_stranded_recovery_reroot(key));
    }

    // ===== Stale proximity-cache reap (#4756) =====

    /// Regression test for #4756: a proximity-cache entry for a neighbor that
    /// disconnected (no longer in the connection manager) MUST be reaped the
    /// first time `get_broadcast_targets_update` fails to resolve it —
    /// otherwise it logs at WARN and re-fires on EVERY subsequent UPDATE
    /// forever (the unbounded log-spam failure mode reported on the 0.2.95
    /// soak).
    #[tokio::test(flavor = "current_thread")]
    async fn get_broadcast_targets_reaps_stale_proximity_neighbor() {
        let (op_manager, _guards) = build_reroot_test_op_manager("reap-stale-proximity").await;
        seed_location_and_one_connection(&op_manager);

        let key = reroot_contract_key(7);
        // A hub announced it co-hosts this contract, but it is NOT in the
        // connection manager — reproducing the post-disconnect stale state
        // where the ring pruned the connection (keyed by addr) but the
        // proximity entry (keyed by pub_key) leaked.
        let hub = crate::transport::TransportKeypair::new().public().clone();
        register_hub_cohosting(&op_manager, &hub, &[*key.id()]);
        assert_eq!(
            op_manager.neighbor_hosting.neighbors_with_contract(&key),
            vec![hub.clone()],
            "precondition: the stale proximity entry is present"
        );

        let sender: std::net::SocketAddr = "127.0.0.1:40000".parse().unwrap();

        // First lookup: the stale neighbor fails to resolve (counted once) AND
        // is reaped so it cannot spam future UPDATEs.
        let first = op_manager.get_broadcast_targets_update(
            &key,
            &crate::ring::broadcast_coverage::BroadcastOrigin::relayed(sender, Default::default()),
        );
        assert_eq!(
            first.proximity_resolve_failed, 1,
            "the stale neighbor must be counted as one resolve failure"
        );
        assert!(
            op_manager
                .neighbor_hosting
                .neighbors_with_contract(&key)
                .is_empty(),
            "the stale proximity entry must be reaped on the first failed resolve (#4756)"
        );

        // Second lookup: the entry is gone, so there is no repeat failure — the
        // bug's failure mode is that this stays 1 (WARN spam) forever.
        let second = op_manager.get_broadcast_targets_update(
            &key,
            &crate::ring::broadcast_coverage::BroadcastOrigin::relayed(sender, Default::default()),
        );
        assert_eq!(
            second.proximity_resolve_failed, 0,
            "a reaped entry must not re-fire on the next UPDATE (no repeat spam)"
        );
    }

    /// Companion to #4756: a proximity neighbor that IS still connected must be
    /// resolved as a broadcast target and NOT reaped by the self-healing path.
    #[tokio::test(flavor = "current_thread")]
    async fn get_broadcast_targets_keeps_connected_proximity_neighbor() {
        let (op_manager, _guards) = build_reroot_test_op_manager("keep-connected-proximity").await;
        seed_location_and_one_connection(&op_manager);

        let key = reroot_contract_key(8);
        // A connected neighbor: present in BOTH the connection manager and the
        // proximity cache.
        let peer_kp = crate::transport::TransportKeypair::new();
        let peer_pub = peer_kp.public().clone();
        let peer_addr: std::net::SocketAddr = "127.0.0.1:45678".parse().unwrap();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.5),
            peer_addr,
            peer_pub.clone(),
            false,
        ));
        register_hub_cohosting(&op_manager, &peer_pub, &[*key.id()]);

        let sender: std::net::SocketAddr = "127.0.0.1:40001".parse().unwrap();
        let result = op_manager.get_broadcast_targets_update(
            &key,
            &crate::ring::broadcast_coverage::BroadcastOrigin::relayed(sender, Default::default()),
        );

        assert_eq!(
            result.proximity_resolve_failed, 0,
            "a connected neighbor must resolve, not fail"
        );
        assert!(
            result
                .targets
                .iter()
                .any(|t| t.socket_addr() == Some(peer_addr)),
            "the connected neighbor must be included as a broadcast target"
        );
        assert_eq!(
            op_manager.neighbor_hosting.neighbors_with_contract(&key),
            vec![peer_pub.clone()],
            "a connected neighbor must NOT be reaped"
        );
    }

    #[tokio::test]
    async fn notify_timeout_succeeds_when_receiver_alive() {
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let tx = Transaction::ttl_transaction();

        let delivered = notify_transaction_timeout(&notifier, tx);
        assert!(
            delivered,
            "notification should be delivered while receiver is alive"
        );

        let received = timeout(Duration::from_millis(100), notifications_receiver.recv())
            .await
            .expect("timed out waiting for notification")
            .expect("notification channel closed");

        match received {
            Either::Right(NodeEvent::TransactionTimedOut(observed)) => {
                assert_eq!(observed, tx, "unexpected transaction in notification");
            }
            other @ Either::Left(_) | other @ Either::Right(_) => {
                panic!("unexpected notification: {other:?}")
            }
        }
    }

    #[tokio::test]
    async fn notify_timeout_handles_dropped_receiver() {
        let (receiver, notifier) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::ttl_transaction();

        let delivered = notify_transaction_timeout(&notifier, tx);
        assert!(
            !delivered,
            "notification delivery should fail once receiver is dropped"
        );
    }

    // ──────────────────────────────────────────────────────────
    // `release_pending_op_slot_on` tests. Tests the extracted
    // helper directly without building a full OpManager.
    // ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn release_pending_op_slot_emits_transaction_completed() {
        // Happy path: the helper must emit exactly one
        // `TransactionCompleted(tx)` on the notification channel.
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let tx = Transaction::ttl_transaction();

        super::release_pending_op_slot_on(
            notifier.notifications_sender(),
            tx,
            Duration::from_secs(1),
        )
        .await;

        let received = timeout(Duration::from_millis(100), notifications_receiver.recv())
            .await
            .expect("timed out waiting for TransactionCompleted emission")
            .expect("notification channel closed");

        match received {
            Either::Right(NodeEvent::TransactionCompleted(observed)) => {
                assert_eq!(observed, tx, "emitted tx must match the argument");
            }
            other @ Either::Left(_) | other @ Either::Right(_) => {
                panic!("expected TransactionCompleted, got {other:?}")
            }
        }
    }

    #[tokio::test]
    async fn release_pending_op_slot_blocks_through_backpressure() {
        // Regression guard for review finding M1: the earlier
        // `try_send` implementation would silently drop the cleanup
        // event when the notification channel was transiently full.
        // The `send().await` implementation must block and deliver
        // once the consumer drains one slot.
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        // Saturate the channel up to its capacity. The channel
        // capacity is whatever `event_loop_notification_channel`
        // configures — we don't hard-code it. Pre-fill until
        // `try_send` fails, then use that count.
        let filler_tx = Transaction::ttl_transaction();
        let mut pre_filled = 0usize;
        loop {
            match notifier
                .notifications_sender()
                .try_send(Either::Right(NodeEvent::TransactionCompleted(filler_tx)))
            {
                Ok(()) => pre_filled += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("channel unexpectedly closed while pre-filling")
                }
            }
            // Safety valve: don't loop forever if the channel is
            // unbounded or absurdly large. Real channel is bounded
            // at a few hundred entries — if we hit this cap it's a
            // test-config change and deserves an explicit fix.
            if pre_filled > 4096 {
                panic!("channel did not backpressure after 4096 entries");
            }
        }
        assert!(
            pre_filled > 0,
            "expected a bounded channel; got what appears to be unbounded"
        );

        // Spawn the drain side a moment later: it will consume one
        // entry, unblocking the `send().await` inside the helper.
        let release_tx = Transaction::ttl_transaction();
        let consumer = tokio::spawn(async move {
            // Sleep briefly so the helper's `send().await` is already
            // pending when we start draining.
            tokio::time::sleep(Duration::from_millis(20)).await;
            // Drain one entry to create room.
            notifications_receiver
                .recv()
                .await
                .expect("notification channel closed during drain");
            // Keep draining until we see our release event. Additional
            // pre-filled entries may sit ahead of it.
            loop {
                match notifications_receiver.recv().await {
                    Some(Either::Right(NodeEvent::TransactionCompleted(observed)))
                        if observed == release_tx =>
                    {
                        return;
                    }
                    Some(_) => continue,
                    None => panic!("channel closed before release event observed"),
                }
            }
        });

        // The helper must not complete instantaneously (channel is
        // saturated) but must complete once the consumer drains. Give
        // it up to 2 s — plenty of slack for the 20 ms drain delay.
        let release = timeout(
            Duration::from_secs(2),
            super::release_pending_op_slot_on(
                notifier.notifications_sender(),
                release_tx,
                Duration::from_secs(30),
            ),
        )
        .await;
        release.expect("helper must complete once channel has room");

        consumer
            .await
            .expect("consumer task should terminate cleanly");
    }

    #[tokio::test]
    async fn release_pending_op_slot_returns_on_closed_channel() {
        // If the notification channel is closed entirely (receiver
        // dropped), the helper must return promptly (via the `Err`
        // arm of the inner match) rather than hanging on
        // `send().await`. The 60 s periodic sweep will still reclaim
        // the slot eventually; this test pins "no hang."
        let (receiver, notifier) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::ttl_transaction();

        let result = timeout(
            Duration::from_millis(200),
            super::release_pending_op_slot_on(
                notifier.notifications_sender(),
                tx,
                Duration::from_secs(30),
            ),
        )
        .await;
        assert!(
            result.is_ok(),
            "helper must return promptly on closed channel"
        );
    }

    // ──────────────────────────────────────────────────────────
    // Regression tests for #4359: a fresh-contract PUT whose initial
    // broadcast found no targets must be re-emitted (not permanently
    // abandoned) once the first interested peer/subscriber/target appears.
    // These exercise `emit_pending_broadcast_reemit_on` — the emit-core that
    // `OpManager::flush_pending_broadcast_on_interest` delegates to — directly
    // against a raw notifier + store, the same way the
    // `release_pending_op_slot_on` tests above avoid building a full OpManager.
    // The give-up→stash and targets-found→take WIRING into the real handler is
    // additionally guarded by source-grep pin tests in p2p_protoc.rs
    // (`handle_broadcast_state_change_*` pins), since driving the full async
    // handler needs a complete OpManager + contract handler.
    // ──────────────────────────────────────────────────────────

    fn test_contract_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            freenet_stdlib::prelude::CodeHash::new([seed.wrapping_add(1); 32]),
        )
    }

    /// Load-bearing: a resolved deferred broadcast (the give-up outcome, after
    /// the flush drained the stash and re-read current state) is emitted as a
    /// `BroadcastStateChange { is_retry: false, is_reemit: true }` carrying the
    /// state when interest resolves. WITHOUT the #4359 fix the give-up path
    /// drops the state permanently and nothing is ever re-broadcast — this
    /// emission is exactly the behavior the fix adds.
    #[tokio::test]
    async fn flush_pending_broadcast_reemits_stashed_state_on_interest() {
        use crate::operations::update::pending_broadcast::PendingBroadcastStore;

        GlobalSimulationTime::set_time_ms(0);
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let store = PendingBroadcastStore::new();
        let key = test_contract_key(7);
        let state = freenet_stdlib::prelude::WrappedState::new(vec![0xCD; 16]);

        // Interest resolves → emit the resolved deferred broadcast.
        super::emit_pending_broadcast_reemit_on(
            notifier.notifications_sender(),
            notifier.notification_channel_pending(),
            notifier.notifications_sender().capacity(),
            &store,
            &key,
            state.clone(),
        );

        let received = timeout(Duration::from_millis(200), notifications_receiver.recv())
            .await
            .expect("timed out waiting for re-broadcast emission")
            .expect("notification channel closed");

        match received {
            Either::Right(NodeEvent::BroadcastStateChange {
                key: observed_key,
                new_state,
                is_retry,
                is_reemit,
            }) => {
                assert_eq!(observed_key, key, "re-broadcast must target the contract");
                assert_eq!(
                    new_state.as_ref(),
                    state.as_ref(),
                    "re-broadcast must carry the resolved state"
                );
                assert!(
                    !is_retry,
                    "the deferred flush is a fresh logical broadcast, not a retry re-emission"
                );
                assert!(
                    is_reemit,
                    "the deferred flush must be tagged is_reemit so the give-up handler does \
                     not double-count a still-no-targets re-emission in the #4281 stats"
                );
            }
            other @ Either::Left(_) | other @ Either::Right(_) => {
                panic!("expected BroadcastStateChange, got {other:?}")
            }
        }
        GlobalSimulationTime::clear_time();
    }

    /// If the notification channel is saturated, the emit must re-stash the
    /// state rather than dropping it — otherwise a transiently-full channel
    /// would re-open the locally-hosted-only failure the fix closes.
    #[tokio::test]
    async fn flush_pending_broadcast_restashes_when_channel_full() {
        use crate::operations::update::pending_broadcast::PendingBroadcastStore;

        GlobalSimulationTime::set_time_ms(0);
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            notifications_receiver,
            ..
        } = receiver;

        // Saturate the channel so the re-emit's try_send fails.
        let filler_tx = Transaction::ttl_transaction();
        let mut pre_filled = 0usize;
        loop {
            match notifier
                .notifications_sender()
                .try_send(Either::Right(NodeEvent::TransactionCompleted(filler_tx)))
            {
                Ok(()) => pre_filled += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("channel unexpectedly closed while pre-filling")
                }
            }
            if pre_filled > 4096 {
                panic!("channel did not backpressure after 4096 entries");
            }
        }

        let store = PendingBroadcastStore::new();
        let key = test_contract_key(11);
        let state = freenet_stdlib::prelude::WrappedState::new(vec![0xEF; 8]);

        super::emit_pending_broadcast_reemit_on(
            notifier.notifications_sender(),
            notifier.notification_channel_pending(),
            notifier.notifications_sender().capacity(),
            &store,
            &key,
            state.clone(),
        );

        // State must still be present (re-stashed) for a later retry.
        assert!(
            store.take(key.id()),
            "the id must be re-stashed after a full-channel drop, not lost"
        );

        drop(notifications_receiver);
        GlobalSimulationTime::clear_time();
    }

    // ──────────────────────────────────────────────────────────
    // Regression tests for #4359 re-review (SHOULD-FIX 4 + fast-path):
    // `flush_pending_broadcast_on_interest`'s OWN branching — the
    // contains() no-op fast path, the take()-None race path, and the
    // read_current_contract_state Some/None handling — exercised through
    // `flush_pending_broadcast_on_interest_on`, the orchestration-core the
    // method delegates to (the method itself only wires `self`'s store,
    // notifier, and `read_current_contract_state` into this function). The
    // `read_current_state` step is stubbed so the live-read Some/None
    // branches are driven deterministically without a contract handler.
    //
    // These restore coverage that an earlier revision dropped when it kept
    // only the `emit_pending_broadcast_reemit_on` tests above — those cover
    // the emit-core, NOT the stash-membership / stale-state branching.
    // ──────────────────────────────────────────────────────────

    /// Load-bearing: nothing stashed → the flush is a pure no-op. It must NOT
    /// read current state and must NOT emit anything, so the overwhelmingly
    /// common interest-registration-on-an-already-propagated-contract case
    /// stays cheap. If the membership fast path regressed (e.g. always
    /// take()/read), this test fails: `read_current_state` would be invoked and
    /// the channel would receive an emission.
    #[tokio::test]
    async fn flush_noop_when_nothing_stashed() {
        use crate::operations::update::pending_broadcast::PendingBroadcastStore;

        GlobalSimulationTime::set_time_ms(0);
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let store = PendingBroadcastStore::new();
        let key = test_contract_key(21);
        let read_called = std::cell::Cell::new(false);

        super::flush_pending_broadcast_on_interest_on(
            &store,
            notifier.notifications_sender(),
            notifier.notification_channel_pending(),
            notifier.notifications_sender().capacity(),
            &key,
            || {
                read_called.set(true);
                std::future::ready(StateRead::NotHeld)
            },
        )
        .await;

        assert!(
            !read_called.get(),
            "no-op fast path must NOT read current contract state when nothing is stashed"
        );
        // No emission must reach the channel.
        match notifications_receiver.try_recv() {
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {}
            other => panic!("expected no emission on the no-op path, got {other:?}"),
        }
        GlobalSimulationTime::clear_time();
    }

    /// Load-bearing: stashed + live read returns `Some(current)` → the re-emit
    /// must carry the CURRENT state, NOT the stale give-up-time bytes. This pins
    /// the stale-state safety (SHOULD-FIX 4): a locally-applied UPDATE between
    /// give-up and flush must win. If the method regressed to re-emitting the
    /// stashed bytes, the asserted state would be the stale ones and this fails.
    #[tokio::test]
    async fn flush_reemits_current_state_when_live_read_present() {
        use crate::operations::update::pending_broadcast::PendingBroadcastStore;

        GlobalSimulationTime::set_time_ms(0);
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let store = PendingBroadcastStore::new();
        let key = test_contract_key(22);
        let stale = freenet_stdlib::prelude::WrappedState::new(vec![0xAA; 8]);
        let current = freenet_stdlib::prelude::WrappedState::new(vec![0xBB; 12]);
        store.stash(*key.id());

        let current_for_read = current.clone();
        super::flush_pending_broadcast_on_interest_on(
            &store,
            notifier.notifications_sender(),
            notifier.notification_channel_pending(),
            notifier.notifications_sender().capacity(),
            &key,
            || std::future::ready(StateRead::Held(current_for_read.clone())),
        )
        .await;

        let received = timeout(Duration::from_millis(200), notifications_receiver.recv())
            .await
            .expect("timed out waiting for re-broadcast emission")
            .expect("notification channel closed");
        match received {
            Either::Right(NodeEvent::BroadcastStateChange {
                key: observed_key,
                new_state,
                is_reemit,
                ..
            }) => {
                assert_eq!(observed_key, key);
                assert_eq!(
                    new_state.as_ref(),
                    current.as_ref(),
                    "must re-emit the CURRENT live state, not the stale stashed bytes"
                );
                assert_ne!(
                    new_state.as_ref(),
                    stale.as_ref(),
                    "stale give-up-time bytes must not be broadcast when a live read succeeds"
                );
                assert!(is_reemit, "deferred flush must be tagged is_reemit");
            }
            other @ Either::Left(_) | other @ Either::Right(_) => {
                panic!("expected BroadcastStateChange, got {other:?}")
            }
        }
        // The stash must have been drained.
        assert!(
            !store.take(key.id()),
            "the stash entry must be drained by the flush"
        );
        GlobalSimulationTime::clear_time();
    }

    /// Load-bearing: stashed + live read returns `None` (contract no longer
    /// held, or the handler cannot produce it) -> NOTHING is emitted and the
    /// skip is counted. The store holds no state bytes, and a node must not
    /// re-serve a copy it no longer hosts (hosting-invariants, invariant 1).
    /// The entry is still drained, so the skip happens once.
    #[tokio::test]
    async fn flush_skips_and_counts_when_contract_no_longer_held() {
        use crate::operations::update::pending_broadcast::PendingBroadcastStore;

        GlobalSimulationTime::set_time_ms(0);
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let store = PendingBroadcastStore::new();
        let key = test_contract_key(23);
        store.stash(*key.id());

        super::flush_pending_broadcast_on_interest_on(
            &store,
            notifier.notifications_sender(),
            notifier.notification_channel_pending(),
            notifier.notifications_sender().capacity(),
            &key,
            // Live read fails (not hosted / handler unavailable).
            || std::future::ready(StateRead::NotHeld),
        )
        .await;

        match notifications_receiver.try_recv() {
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {}
            other => panic!("a not-held contract must not be re-broadcast, got {other:?}"),
        }
        assert_eq!(
            store.flush_skipped_not_held(),
            1,
            "the skip must be counted"
        );
        assert!(!store.contains(key.id()), "the entry must be drained");
        GlobalSimulationTime::clear_time();
    }

    /// A transient read failure (timeout, queue refusal, dropped channel) must
    /// NOT lose the deferred broadcast: nothing is emitted, the entry is put
    /// back under its original stash time, and the failure is counted apart
    /// from a definitive not-held skip. Removing the re-stash reopens #4359
    /// under WASM load.
    #[tokio::test]
    async fn flush_restashes_on_transient_read_error() {
        use crate::operations::update::pending_broadcast::PendingBroadcastStore;

        GlobalSimulationTime::set_time_ms(0);
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let store = PendingBroadcastStore::new();
        let key = test_contract_key(24);
        store.stash(*key.id());

        super::flush_pending_broadcast_on_interest_on(
            &store,
            notifier.notifications_sender(),
            notifier.notification_channel_pending(),
            notifier.notifications_sender().capacity(),
            &key,
            || std::future::ready(StateRead::Error),
        )
        .await;

        match notifications_receiver.try_recv() {
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {}
            other => panic!("a failed read must not emit, got {other:?}"),
        }
        assert!(
            store.contains(key.id()),
            "the entry must be re-stashed after a transient read failure"
        );
        assert_eq!(store.read_failed_restashed(), 1);
        assert_eq!(
            store.flush_skipped_not_held(),
            0,
            "a failed read is not a not-held skip"
        );

        // The next flush, with a working read, delivers it.
        let current = freenet_stdlib::prelude::WrappedState::new(vec![0x11; 4]);
        let current_for_read = current.clone();
        super::flush_pending_broadcast_on_interest_on(
            &store,
            notifier.notifications_sender(),
            notifier.notification_channel_pending(),
            notifier.notifications_sender().capacity(),
            &key,
            || std::future::ready(StateRead::Held(current_for_read.clone())),
        )
        .await;
        let received = timeout(Duration::from_millis(200), notifications_receiver.recv())
            .await
            .expect("the re-stashed entry must be delivered by the next flush")
            .expect("notification channel closed");
        assert!(matches!(
            received,
            Either::Right(NodeEvent::BroadcastStateChange { .. })
        ));
        GlobalSimulationTime::clear_time();
    }

    // ──────────────────────────────────────────────────────────
    // Regression tests for #4154/#4313: parked drivers must be woken
    // when their awaited peer disconnects, not wait `OPERATION_TTL`,
    // and must surface the disconnect cause rather than the
    // FORBIDDEN_MARKER. The orphan handler emits
    // `TransactionOrphaned { tx, peer }` per orphan via
    // `notify_orphaned_transaction_on`; the event loop sends
    // `WaiterReply::PeerDisconnected` into the waiter channel and then
    // drops the sender, so the driver's `recv()` yields the cause
    // (mapped to `OpError::PeerDisconnected`) before any close.
    // ──────────────────────────────────────────────────────────

    fn test_peer() -> SocketAddr {
        "203.0.113.7:9999"
            .parse()
            .expect("test peer addr must be valid")
    }

    #[tokio::test]
    async fn notify_orphaned_transaction_emits_transaction_orphaned() {
        // Happy path: the standalone helper enqueues exactly one
        // `TransactionOrphaned { tx, peer }` on the notification channel.
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let tx = Transaction::ttl_transaction();
        let peer = test_peer();

        let delivered =
            super::notify_orphaned_transaction_on(notifier.notifications_sender(), tx, peer);
        assert!(delivered, "helper must enqueue on a live channel");

        let received = timeout(Duration::from_millis(100), notifications_receiver.recv())
            .await
            .expect("timed out waiting for TransactionOrphaned emission")
            .expect("notification channel closed");

        match received {
            Either::Right(NodeEvent::TransactionOrphaned {
                tx: observed_tx,
                peer: observed_peer,
            }) => {
                assert_eq!(observed_tx, tx, "emitted tx must match the argument");
                assert_eq!(observed_peer, peer, "emitted peer must match the argument");
            }
            other @ Either::Left(_) | other @ Either::Right(_) => {
                panic!("expected TransactionOrphaned, got {other:?}")
            }
        }
    }

    #[tokio::test]
    async fn notify_orphaned_transaction_handles_dropped_receiver() {
        // Closed channel: helper must return `false` rather than panic
        // — disconnect cleanup must remain robust when the event loop
        // has already torn down (e.g. shutdown races).
        let (receiver, notifier) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::ttl_transaction();
        let delivered =
            super::notify_orphaned_transaction_on(notifier.notifications_sender(), tx, test_peer());
        assert!(
            !delivered,
            "helper must return false once receiver is dropped"
        );
    }

    #[tokio::test]
    async fn orphaned_transaction_wakes_parked_waiter_with_peer_disconnected() {
        // End-to-end pipeline test for #4154/#4313 without standing up a
        // full node. Reproduces the orphan-handler → notification-channel
        // → event-loop → send-cause-then-drop-sender → driver-wakeup
        // sequence and asserts the parked driver observes
        // `WaiterReply::PeerDisconnected` (NOT a bare close) in under
        // 100 ms (pre-#4154 it hung `OPERATION_TTL`; the deleted registry
        // approach raced and surfaced the FORBIDDEN_MARKER instead).
        let (mut event_loop_receiver, notifier) = event_loop_notification_channel();

        // Stand in for `pending_op_results[tx] = sender` and the driver's
        // pending `recv()` on the matching receiver.
        let (response_sender, mut driver_response_rx) =
            tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
        let mut pending_op_results: std::collections::HashMap<
            Transaction,
            tokio::sync::mpsc::Sender<crate::node::WaiterReply>,
        > = std::collections::HashMap::new();
        let tx = Transaction::ttl_transaction();
        let peer = test_peer();
        pending_op_results.insert(tx, response_sender);

        // Trigger the wake — this is the orphan-handler path under test.
        let delivered =
            super::notify_orphaned_transaction_on(notifier.notifications_sender(), tx, peer);
        assert!(delivered, "orphan-handler helper must enqueue notification");

        // Mimic the event loop's `TransactionOrphaned` arm: take the sender
        // out and deliver the cause THROUGH the channel before it drops.
        let event = timeout(
            Duration::from_millis(100),
            event_loop_receiver.notifications_receiver.recv(),
        )
        .await
        .expect("event loop never received TransactionOrphaned")
        .expect("notification channel closed before TransactionOrphaned arrived");
        match event {
            Either::Right(NodeEvent::TransactionOrphaned {
                tx: observed_tx,
                peer: observed_peer,
            }) => {
                assert_eq!(observed_tx, tx);
                assert_eq!(observed_peer, peer);
                if let Some(sender) = pending_op_results.remove(&observed_tx) {
                    #[allow(clippy::let_underscore_must_use)]
                    let _ = sender.try_send(crate::node::WaiterReply::PeerDisconnected {
                        peer: observed_peer,
                    });
                }
            }
            other @ Either::Left(_) | other @ Either::Right(_) => {
                panic!("expected TransactionOrphaned, got {other:?}")
            }
        }

        // The driver's `recv()` must now resolve to the cause immediately —
        // pre-fix this hung the full `OPERATION_TTL`. Cap at 100 ms.
        let driver_wakeup = timeout(Duration::from_millis(100), driver_response_rx.recv()).await;
        match driver_wakeup {
            Ok(Some(crate::node::WaiterReply::PeerDisconnected { peer: observed })) => {
                assert_eq!(observed, peer, "driver must receive the disconnect cause");
            }
            Ok(other) => panic!("driver received unexpected item: {other:?}"),
            Err(_) => panic!(
                "driver did not wake after orphan handling — \
                 pre-#4154 behavior reproduced"
            ),
        }
    }

    // ──────────────────────────────────────────────────────────
    // `notify_node_event_on` tests — the blocking variant retained
    // for sites like `announce_contract_hosted` that consume a one-shot
    // transition before emitting (so silent drop on Full would
    // permanently lose the announcement). Pins that the timeout
    // actually fires under sustained saturation, returning Err rather
    // than hanging the caller indefinitely. (PR #4231 re-review.)
    // ──────────────────────────────────────────────────────────

    /// Regression pin for the explicitly-permitted blocking path
    /// (`announce_contract_hosted` and friends): when the notification
    /// channel is saturated for the full configured timeout, the
    /// helper MUST return `Err` within bounded time, not hang. Without
    /// this pin, the `DELIBERATELY blocking` exception is shipping
    /// with zero coverage of its failure mode.
    #[tokio::test(start_paused = true)]
    async fn notify_node_event_returns_err_after_timeout_on_saturated_channel() {
        // `_receiver` binding: kept alive (not dropped, not drained) so
        // the channel stays saturated for the full timeout window. If
        // dropped, the helper would land in the `Err(SendError)` arm
        // and we'd test the wrong path; if drained, the saturation
        // would lift and the send would succeed.
        let (_receiver, notifier) = event_loop_notification_channel();

        // Saturate via try_send so the timeout-wrapped send never
        // finds a slot. Deliberately don't drain — we want the
        // timeout to elapse.
        let filler_tx = Transaction::ttl_transaction();
        let mut pre_filled = 0usize;
        loop {
            match notifier
                .notifications_sender()
                .try_send(Either::Right(NodeEvent::TransactionCompleted(filler_tx)))
            {
                Ok(()) => pre_filled += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("channel unexpectedly closed while pre-filling")
                }
            }
            if pre_filled > 4096 {
                panic!("channel did not backpressure after 4096 entries");
            }
        }

        // `pre_filled` is meaningful (asserts the channel is bounded and
        // we actually saturated it); we don't pass it through any more
        // since the helper now samples diagnostic state internally.
        let _ = pre_filled;

        let test_timeout = Duration::from_secs(30);
        let tx = Transaction::ttl_transaction();

        let start = Instant::now();
        let result = super::notify_node_event_on(
            notifier.notifications_sender(),
            test_timeout,
            NodeEvent::TransactionCompleted(tx),
        )
        .await;
        let elapsed = start.elapsed();

        assert!(
            matches!(result, Err(OpError::NotificationChannelError(_))),
            "blocking helper must return NotificationChannelError after timeout \
             on saturated channel, got {result:?}"
        );
        // With start_paused=true the timer advances deterministically;
        // elapsed should equal the timeout (within tokio's resolution).
        assert!(
            elapsed >= test_timeout,
            "helper returned before the configured timeout elapsed ({elapsed:?} < {test_timeout:?})"
        );
    }

    // ──────────────────────────────────────────────────────────
    // `try_notify_node_event_on` tests (issue #4145).
    //
    // The blocking `notify_node_event` was the primary back-pressure
    // path that wedged nova and vega on 2026-05-24: every successful
    // contract UPDATE called `notify_node_event(BroadcastStateChange{…}).await`
    // from `runtime.rs` with a 30s timeout, so when the event-loop
    // notification channel filled up under fan-out the executor
    // stalled too. These tests pin the non-blocking variant we now
    // use on those paths.
    // ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn try_notify_node_event_enqueues_on_live_channel() {
        // Happy path: the helper enqueues exactly one event on the
        // notification channel.
        let (receiver, notifier) = event_loop_notification_channel();
        let EventLoopNotificationsReceiver {
            mut notifications_receiver,
            ..
        } = receiver;

        let tx = Transaction::ttl_transaction();
        let event = NodeEvent::TransactionCompleted(tx);

        super::try_notify_node_event_on(notifier.notifications_sender(), 0, 1024, event)
            .expect("helper must enqueue on a live, non-full channel");

        let received = timeout(Duration::from_millis(100), notifications_receiver.recv())
            .await
            .expect("timed out waiting for emission")
            .expect("notification channel closed");

        match received {
            Either::Right(NodeEvent::TransactionCompleted(observed)) => {
                assert_eq!(observed, tx, "emitted tx must match the argument");
            }
            other @ Either::Left(_) | other @ Either::Right(_) => {
                panic!("expected TransactionCompleted, got {other:?}")
            }
        }
    }

    /// Regression pin for #4145: `try_notify_node_event_on` MUST NOT
    /// block when the channel is full. The blocking
    /// `notify_node_event` waits up to 30 s; the try-variant must
    /// return `Err` essentially immediately.
    #[tokio::test]
    async fn try_notify_node_event_returns_err_on_full_channel_without_blocking() {
        let (_receiver, notifier) = event_loop_notification_channel();

        // Saturate the channel using try_send so the helper hits Full.
        let filler_tx = Transaction::ttl_transaction();
        let mut pre_filled = 0usize;
        loop {
            match notifier
                .notifications_sender()
                .try_send(Either::Right(NodeEvent::TransactionCompleted(filler_tx)))
            {
                Ok(()) => pre_filled += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("channel unexpectedly closed while pre-filling")
                }
            }
            // Safety valve mirroring release_pending_op_slot_blocks_through_backpressure
            // — bounded channel must backpressure within a sane cap.
            if pre_filled > 4096 {
                panic!("channel did not backpressure after 4096 entries");
            }
        }
        assert!(
            pre_filled > 0,
            "expected a bounded channel; got what appears to be unbounded"
        );

        // The try-variant must return Err essentially instantly. We
        // cap at 100 ms — orders of magnitude under
        // `OpManager::NOTIFICATION_SEND_TIMEOUT` (30 s) but still
        // generous for slow CI runners. The pre-fix blocking path
        // would not return within this window.
        let tx = Transaction::ttl_transaction();
        let start = Instant::now();
        let result = timeout(
            Duration::from_millis(100),
            // Wrap in async{} so timeout can still poll the (sync)
            // function and not be optimized into a single poll.
            async {
                super::try_notify_node_event_on(
                    notifier.notifications_sender(),
                    pre_filled,
                    0,
                    NodeEvent::TransactionCompleted(tx),
                )
            },
        )
        .await
        .expect("try-variant must NOT block — pre-fix it could stall the executor 30s (#4145)");
        let elapsed = start.elapsed();

        assert!(
            result.is_err(),
            "try-variant must return Err when channel is full"
        );
        assert!(
            elapsed < Duration::from_millis(100),
            "try-variant must complete near-instantly, took {elapsed:?}"
        );
    }

    /// A fan-out event dropped on a full channel must still release the coverage
    /// its apply left for it. Otherwise the entry waits for a fan-out that
    /// never comes and narrows every later apply of the contract, so suppression
    /// fades just when the node is overloaded. The fan-out after it goes to
    /// everybody.
    #[tokio::test]
    async fn a_dropped_fan_out_event_releases_its_coverage() {
        use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store_on;
        use crate::ring::PeerKey;
        use crate::ring::broadcast_coverage::{BroadcastOrigin, CoverageRegistration};
        use crate::transport::TransportKeypair;

        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store_on("dropped-fan-out-coverage", 0, Some(1)).await;
        while op_manager
            .to_event_listener
            .notifications_sender()
            .try_send(Either::Right(NodeEvent::TransactionCompleted(
                Transaction::ttl_transaction(),
            )))
            .is_ok()
        {}

        let key = crate::operations::test_utils::make_contract_key(1);
        let store = &op_manager.broadcast_coverage;
        let relayed = |sender: &str| {
            let peer = PeerKey::from(TransportKeypair::new().public().clone());
            BroadcastOrigin::relayed(sender.parse().unwrap(), HashSet::from([peer]))
        };
        let emit = |is_retry, is_reemit| {
            op_manager.try_notify_node_event(NodeEvent::BroadcastStateChange {
                key,
                new_state: WrappedState::new(vec![1]),
                is_retry,
                is_reemit,
            })
        };

        // The executor emits before `update_contract` resumes and keeps.
        let dropped = CoverageRegistration::new(store, *key.id(), relayed("127.0.0.1:1"));
        assert!(emit(false, false).is_err(), "premise: the channel is full");
        dropped.keep();
        assert_eq!(
            store.resident_entries(),
            0,
            "no fan-out is coming, so nothing may wait for it"
        );

        // The peers that missed it may be on the next relayed update's list,
        // which says nothing about the dropped state.
        CoverageRegistration::new(store, *key.id(), relayed("127.0.0.1:3")).keep();
        assert_eq!(
            store.take(key.id()),
            BroadcastOrigin::local(),
            "the fan-out after a drop must skip nobody"
        );

        // A dropped retry or re-emission belongs to no registered apply, so it
        // must leave another apply's coverage alone.
        let next_origin = relayed("127.0.0.1:2");
        CoverageRegistration::new(store, *key.id(), next_origin.clone()).keep();
        assert!(emit(true, false).is_err());
        assert!(emit(false, true).is_err());
        assert_eq!(store.take(key.id()), next_origin);
        assert_eq!(store.resident_entries(), 0);
    }

    #[tokio::test]
    async fn try_notify_node_event_returns_err_on_closed_channel() {
        // Closed channel: helper returns Err rather than panic — must
        // remain robust during shutdown races.
        let (receiver, notifier) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::ttl_transaction();
        let result = super::try_notify_node_event_on(
            notifier.notifications_sender(),
            0,
            0,
            NodeEvent::TransactionCompleted(tx),
        );
        assert!(
            result.is_err(),
            "helper must return Err once receiver is dropped"
        );
    }

    // ──────────────────────────────────────────────────────────
    // Log-level regression tests for #4238.
    //
    // Production gateways were emitting tens of thousands of WARNs
    // per hour ("notification channel full") under normal back-
    // pressure post-HN-spike: 8–14 MB/hour of log noise that buried
    // genuinely-actionable signals like the rate-limited "channel
    // full for too long" error. The fix downgrades the per-occurrence
    // Full arm to DEBUG on both try-send helpers while keeping the
    // Closed arm at WARN (closed-channel is abnormal: receiver was
    // torn down, e.g. shutdown races).
    //
    // These tests pin the level split by initializing a captured
    // subscriber filtered at WARN: with the fix, a Full event emits
    // nothing (DEBUG is below the filter); without the fix, a WARN
    // entry would appear. Closed must still emit WARN either way.
    // ──────────────────────────────────────────────────────────

    #[tokio::test]
    async fn notify_orphaned_transaction_full_does_not_emit_warn() {
        // #4238 regression pin: per-occurrence Full must NOT emit a
        // WARN. Pre-fix this fired 30K+/hr on nova; post-fix the
        // helper logs at DEBUG and a WARN-level subscriber sees
        // nothing.
        let logger = crate::test_utils::TestLogger::new()
            .with_level("warn")
            .capture_logs()
            .init();

        let (_receiver, notifier) = event_loop_notification_channel();

        // Saturate the channel so the helper hits the Full arm.
        let filler_tx = Transaction::ttl_transaction();
        let mut pre_filled = 0usize;
        loop {
            match notifier
                .notifications_sender()
                .try_send(Either::Right(NodeEvent::TransactionCompleted(filler_tx)))
            {
                Ok(()) => pre_filled += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("channel unexpectedly closed while pre-filling")
                }
            }
            if pre_filled > 4096 {
                panic!("channel did not backpressure after 4096 entries");
            }
        }

        let tx = Transaction::ttl_transaction();
        let delivered =
            super::notify_orphaned_transaction_on(notifier.notifications_sender(), tx, test_peer());
        assert!(!delivered, "helper must return false on a full channel");

        assert!(
            !logger.contains("notify_orphaned_transaction: notification channel full"),
            "Full arm must not emit WARN (would re-spam gateways at 30K+/hr — #4238); \
             captured: {:?}",
            logger.logs()
        );
    }

    #[tokio::test]
    async fn notify_orphaned_transaction_closed_still_emits_warn() {
        // #4238 inverse: the Closed arm is genuinely abnormal
        // (receiver torn down) and MUST stay at WARN even after the
        // Full-arm downgrade.
        let logger = crate::test_utils::TestLogger::new()
            .with_level("warn")
            .capture_logs()
            .init();

        let (receiver, notifier) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::ttl_transaction();
        let delivered =
            super::notify_orphaned_transaction_on(notifier.notifications_sender(), tx, test_peer());
        assert!(!delivered, "helper must return false on a closed channel");

        assert!(
            logger.contains("notify_orphaned_transaction: notification channel closed"),
            "Closed arm must still emit WARN — receiver-dropped is not benign back-pressure; \
             captured: {:?}",
            logger.logs()
        );
    }

    #[tokio::test]
    async fn try_notify_node_event_full_does_not_emit_warn() {
        // #4238 regression pin for the sibling helper introduced by
        // #4231. Same shape as the release-pending variant above —
        // best-effort broadcast emission must not spam WARN on every
        // back-pressure drop.
        let logger = crate::test_utils::TestLogger::new()
            .with_level("warn")
            .capture_logs()
            .init();

        let (_receiver, notifier) = event_loop_notification_channel();

        let filler_tx = Transaction::ttl_transaction();
        let mut pre_filled = 0usize;
        loop {
            match notifier
                .notifications_sender()
                .try_send(Either::Right(NodeEvent::TransactionCompleted(filler_tx)))
            {
                Ok(()) => pre_filled += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("channel unexpectedly closed while pre-filling")
                }
            }
            if pre_filled > 4096 {
                panic!("channel did not backpressure after 4096 entries");
            }
        }

        let tx = Transaction::ttl_transaction();
        let result = super::try_notify_node_event_on(
            notifier.notifications_sender(),
            pre_filled,
            0,
            NodeEvent::TransactionCompleted(tx),
        );
        assert!(result.is_err(), "helper must return Err on a full channel");

        assert!(
            !logger.contains("try_notify_node_event: event-loop notification channel full"),
            "Full arm must not emit WARN (would re-introduce #4238 spam under fan-out); \
             captured: {:?}",
            logger.logs()
        );
    }

    #[tokio::test]
    async fn try_notify_node_event_closed_still_emits_warn() {
        let logger = crate::test_utils::TestLogger::new()
            .with_level("warn")
            .capture_logs()
            .init();

        let (receiver, notifier) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::ttl_transaction();
        let result = super::try_notify_node_event_on(
            notifier.notifications_sender(),
            0,
            0,
            NodeEvent::TransactionCompleted(tx),
        );
        assert!(
            result.is_err(),
            "helper must return Err once receiver is dropped"
        );

        assert!(
            logger.contains("try_notify_node_event: event-loop notification channel closed"),
            "Closed arm must still emit WARN; captured: {:?}",
            logger.logs()
        );
    }

    #[tokio::test]
    async fn notify_transaction_timeout_full_does_not_emit_warn() {
        // #4238 sibling pin: `notify_transaction_timeout` writes to
        // the same event-loop notification channel as the two
        // `try_*` helpers and is called once per timed-out tx by the
        // GC sweep. Pre-fix it emitted WARN on every Full event;
        // post-fix it must be DEBUG so a WARN-level subscriber sees
        // nothing under sustained back-pressure.
        let logger = crate::test_utils::TestLogger::new()
            .with_level("warn")
            .capture_logs()
            .init();

        let (_receiver, notifier) = event_loop_notification_channel();

        let filler_tx = Transaction::ttl_transaction();
        let mut pre_filled = 0usize;
        loop {
            match notifier
                .notifications_sender()
                .try_send(Either::Right(NodeEvent::TransactionCompleted(filler_tx)))
            {
                Ok(()) => pre_filled += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => break,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("channel unexpectedly closed while pre-filling")
                }
            }
            if pre_filled > 4096 {
                panic!("channel did not backpressure after 4096 entries");
            }
        }

        let tx = Transaction::ttl_transaction();
        let delivered = super::notify_transaction_timeout(&notifier, tx);
        assert!(!delivered, "helper must return false on a full channel");

        assert!(
            !logger.contains("Notification channel full, skipping timeout notification"),
            "notify_transaction_timeout Full arm must not emit WARN \
             (would re-introduce #4238 spam from the GC-sweep path); \
             captured: {:?}",
            logger.logs()
        );
    }

    #[tokio::test]
    async fn notify_transaction_timeout_closed_still_emits_warn() {
        let logger = crate::test_utils::TestLogger::new()
            .with_level("warn")
            .capture_logs()
            .init();

        let (receiver, notifier) = event_loop_notification_channel();
        drop(receiver);

        let tx = Transaction::ttl_transaction();
        let delivered = super::notify_transaction_timeout(&notifier, tx);
        assert!(!delivered, "helper must return false on a closed channel");

        assert!(
            logger.contains("Notification channel closed, receiver likely dropped"),
            "Closed arm must still emit WARN; captured: {:?}",
            logger.logs()
        );
    }

    /// Single source of truth for the source-scrape coverage list.
    /// Both `broadcast_emission_sites_use_try_notify_or_are_deliberately_blocking`
    /// (primary scrape) and `broadcast_emission_files_are_in_allowlist`
    /// (complementary walker) read from this so the two cannot drift —
    /// adding a file to one without the other was a real risk flagged
    /// in PR #4231's third pass (Skeptical M2).
    ///
    /// Paths are `src/`-relative (matching what the walker reports).
    /// `include_str!` calls below are written relative to *this* file's
    /// location; the two formats stay in sync visually but are not
    /// derivable from each other at the macro level, so add entries to
    /// both columns together.
    const EMISSION_SITES: &[(&str, &str)] = &[
        (
            "contract/executor/runtime.rs",
            include_str!("../contract/executor/runtime.rs"),
        ),
        (
            "contract/executor/runtime/executor_impl.rs",
            include_str!("../contract/executor/runtime/executor_impl.rs"),
        ),
        (
            "contract/executor/mock_runtime.rs",
            include_str!("../contract/executor/mock_runtime.rs"),
        ),
        ("operations.rs", include_str!("../operations.rs")),
        ("node.rs", include_str!("../node.rs")),
        (
            "node/network_bridge/p2p_protoc.rs",
            include_str!("network_bridge/p2p_protoc.rs"),
        ),
        (
            "node/network_bridge/p2p_protoc/broadcast.rs",
            include_str!("network_bridge/p2p_protoc/broadcast.rs"),
        ),
        (
            "operations/update/broadcast_tree.rs",
            include_str!("../operations/update/broadcast_tree.rs"),
        ),
    ];

    /// Returns true if `forward_window` names a best-effort gossip event
    /// variant that the channel-safety gate enforces non-blocking emission
    /// for. Currently covers `Broadcast*` and `SyncStateToPeer` — both
    /// are "lossy ok" by design and either heals via subsequent rounds.
    fn names_gossip_emit(forward_window: &str) -> bool {
        forward_window.contains("Broadcast") || forward_window.contains("SyncStateToPeer")
    }

    /// Source-scrape regression guard for #4145. Pin that every
    /// best-effort-gossip emission site (Broadcast*, SyncStateToPeer)
    /// either uses `try_notify_node_event` (non-blocking) OR is
    /// explicitly annotated `DELIBERATELY blocking` with a load-bearing
    /// justification.
    ///
    /// Scope is driven by the shared `EMISSION_SITES` constant. The
    /// complementary test `broadcast_emission_files_are_in_allowlist`
    /// walks every `.rs` file in `crates/core/src/` and catches any
    /// emission that lands outside this allowlist, so a future refactor
    /// moving an emission into a previously-unscanned file cannot
    /// silently bypass this gate.
    ///
    /// Allowlist marker: `DELIBERATELY blocking` within ~2 KB BEFORE
    /// the call site. Used at:
    ///
    /// - `announce_contract_hosted` (one-shot transition consumed
    ///   before emit; silent drop would be permanent loss)
    /// - `p2p_protoc.rs` retry-spawn (runs in `tokio::spawn`, so
    ///   blocking is event-loop-safe by isolation; switching to
    ///   try_notify would silently drop wedge-recovery retries)
    ///
    /// Any future addition to the allowlist requires the same kind of
    /// explicit justification at the call site.
    #[test]
    fn broadcast_emission_sites_use_try_notify_or_are_deliberately_blocking() {
        const MARKER: &str = "DELIBERATELY blocking";
        const LOOKBACK_BYTES: usize = 2048;

        for (rel_path, src) in EMISSION_SITES {
            let needle = ".notify_node_event(";
            let mut search_idx = 0;
            while let Some(rel) = src[search_idx..].find(needle) {
                let abs = search_idx + rel;
                let preceded_by_try = abs.checked_sub(4).is_some_and(|i| &src[i..abs] == ".try");
                if !preceded_by_try {
                    let window_end = (abs + 200).min(src.len());
                    let forward_window = &src[abs..window_end];
                    if names_gossip_emit(forward_window) {
                        let lookback_start = abs.saturating_sub(LOOKBACK_BYTES);
                        let backward_window = &src[lookback_start..abs];
                        assert!(
                            backward_window.contains(MARKER),
                            "crates/core/src/{rel_path}: blocking \
                             notify_node_event(...).await is used to emit a \
                             best-effort gossip event (Broadcast* or \
                             SyncStateToPeer) near offset {abs}, but no \
                             '{MARKER}' marker comment appears in the preceding \
                             ~{LOOKBACK_BYTES} bytes. Either use \
                             try_notify_node_event (preferred — see #4145) or \
                             add a '{MARKER}' comment above the call explaining \
                             the deliberate exception, as `announce_contract_hosted` \
                             does for the one-shot hosting transition. Forward \
                             window:\n{forward_window}"
                        );
                    }
                }
                search_idx = abs + needle.len();
            }
        }
    }

    /// Complementary source-scrape that walks every `.rs` file in
    /// `crates/core/src/` and fails if a file outside `EMISSION_SITES`
    /// contains a best-effort-gossip emission. Catches the scenario
    /// where a refactor introduces a new emission in a previously-
    /// unscanned file — the primary allowlist scrape would silently
    /// miss it; this one yells.
    ///
    /// Also asserts that every `EMISSION_SITES` entry was actually
    /// visited by the walk (rules out silent vacuous-pass if a CI
    /// sandbox change disables `read_dir`).
    #[test]
    fn broadcast_emission_files_are_in_allowlist() {
        use std::collections::HashSet;

        let allowlist: HashSet<&str> = EMISSION_SITES.iter().map(|(p, _)| *p).collect();

        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        let src_root = std::path::Path::new(manifest_dir).join("src");

        // Recursively walk src_root collecting (relative_path, contents).
        // `.expect()` rather than silently swallowing errors so a broken
        // CI sandbox surfaces as a loud failure, not a vacuous pass
        // (PR #4231 third-pass review, Skeptical L3 + Testing Imp #1).
        fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<(String, String)>) {
            let entries = std::fs::read_dir(dir)
                .unwrap_or_else(|e| panic!("read_dir({}) failed: {e}", dir.display()));
            for entry in entries {
                let entry =
                    entry.unwrap_or_else(|e| panic!("dir entry in {} failed: {e}", dir.display()));
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, root, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let contents = std::fs::read_to_string(&path).unwrap_or_else(|e| {
                        panic!("read_to_string({}) failed: {e}", path.display())
                    });
                    let rel = path
                        .strip_prefix(root)
                        .unwrap_or(&path)
                        .to_string_lossy()
                        .replace('\\', "/");
                    out.push((rel, contents));
                }
            }
        }

        let mut files = Vec::new();
        walk(&src_root, &src_root, &mut files);

        // Vacuous-pass guard: every allowlist file MUST be present in
        // the walk. If the walk found zero files (broken sandbox) or
        // missed an allowlisted file (path typo), fail loudly.
        for allow in &allowlist {
            assert!(
                files.iter().any(|(rel, _)| rel == *allow),
                "allowlist file '{allow}' was NOT visited by the source walk \
                 (walked {} files total). Either EMISSION_SITES has a stale path \
                 or the walk failed silently — a vacuous pass would silently \
                 disable the regression guard.",
                files.len()
            );
        }

        for (rel, contents) in &files {
            // Skip allowlisted files + this test file (the test body
            // itself contains "notify_node_event(", "Broadcast", and
            // "SyncStateToPeer" string literals in error messages).
            if allowlist.contains(rel.as_str()) {
                continue;
            }
            if rel == "node/op_state_manager.rs" {
                continue;
            }

            // Look for actual EMISSION sites: a `notify_node_event(`
            // (try_ or blocking) whose argument names a Broadcast or
            // SyncStateToPeer variant within a small forward window.
            // Mirrors the primary scrape's matching strategy so the
            // two stay coherent.
            let needle = "notify_node_event(";
            let mut search_idx = 0;
            while let Some(rel_idx) = contents[search_idx..].find(needle) {
                let abs = search_idx + rel_idx;
                let window_end = (abs + 200).min(contents.len());
                let forward_window = &contents[abs..window_end];
                assert!(
                    !names_gossip_emit(forward_window),
                    "{rel} contains a `notify_node_event(...)` best-effort \
                     gossip emission (Broadcast* or SyncStateToPeer) near \
                     offset {abs}, but {rel} is NOT in the shared EMISSION_SITES \
                     allowlist used by both source-scrape tests. Add an entry \
                     to `EMISSION_SITES` in op_state_manager.rs covering this \
                     file (both `include_str!` and the relative path) — that \
                     single change updates both the primary scrape and this \
                     walker. Window:\n{forward_window}"
                );
                search_idx = abs + needle.len();
            }
        }
    }

    #[test]
    fn contract_waiters_cleanup_removes_closed_senders() {
        use std::collections::HashMap;

        let mut waiters: HashMap<ContractInstanceId, Vec<oneshot::Sender<()>>> = HashMap::new();
        let id1 = ContractInstanceId::new([1; 32]);
        let id2 = ContractInstanceId::new([2; 32]);

        // Create waiters with live and dropped receivers
        let (tx_live, _rx_live) = oneshot::channel();
        let (tx_dead, _rx_dead) = oneshot::channel::<()>();
        drop(_rx_dead); // Drop receiver so sender.is_closed() returns true

        waiters.entry(id1).or_default().push(tx_live);
        waiters.entry(id1).or_default().push(tx_dead);

        // id2 has only dead waiters
        let (tx_dead2, rx_dead2) = oneshot::channel::<()>();
        drop(rx_dead2);
        waiters.entry(id2).or_default().push(tx_dead2);

        assert_eq!(waiters.len(), 2);

        // Run the cleanup logic (same as in garbage_cleanup_task)
        waiters.retain(|_id, senders| {
            senders.retain(|sender| !sender.is_closed());
            !senders.is_empty()
        });

        // id1 should remain (has one live sender), id2 should be removed
        assert_eq!(waiters.len(), 1);
        assert!(waiters.contains_key(&id1));
        assert!(!waiters.contains_key(&id2));
        assert_eq!(waiters[&id1].len(), 1);
    }

    /// `ClientOpGuard::Drop` decrements the counter exactly once,
    /// including on a panic. The shutdown drain depends on this —
    /// if a panic skipped the decrement, the counter would leak and
    /// `wait_for_drain` would block until `drain_timeout` even
    /// though no driver is actually still running.
    ///
    /// Asks from Testing-reviewer r1 and r2; added here so a future
    /// refactor switching `ClientOpGuard` to a manual `fetch_sub`
    /// (foot-gun) without `Drop` semantics is caught at CI time.
    #[test]
    fn client_op_guard_decrements_on_panic() {
        let counter = Arc::new(AtomicUsize::new(0));
        let starts = Arc::new(ClientOpDeadlines::default());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = ClientOpGuard::new(counter.clone(), starts.clone());
            assert_eq!(counter.load(Ordering::Relaxed), 1);
            assert!(starts.latest_deadline().is_some());
            panic!("simulated driver panic");
        }));
        assert!(result.is_err(), "the closure must have panicked");
        assert!(
            starts.latest_deadline().is_none(),
            "ClientOpGuard::Drop must remove the op's drain deadline even on \
             panic, or the drain keeps waiting for a dead driver"
        );
        assert_eq!(
            counter.load(Ordering::Relaxed),
            0,
            "ClientOpGuard::Drop must decrement the counter even on \
             panic — otherwise the shutdown drain leaks and waits \
             the full drain_timeout for a driver that's no longer \
             alive."
        );
    }

    /// #6679: a client's streaming-PUT permit attached to a PUT driver's
    /// in-flight guard is held exactly as long as the guard, so it is released
    /// wherever the driver drops the guard (before a follow-up subscription,
    /// or when the driver ends), and the client's next PUT can start.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn inflight_put_guard_holds_the_client_put_permit() {
        use futures::FutureExt;

        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "inflight-put-guard-permit",
                1,
            )
            .await;
        let admission = op_manager.client_put_admission.clone();
        let client = crate::client_events::ClientId::next();
        let cap = crate::client_events::client_put_admission::PER_CLIENT_STREAMING_PUTS;

        let mut guards = Vec::new();
        for i in 0..cap {
            let mut guard = op_manager.track_inflight_put(ContractInstanceId::new([i as u8; 32]));
            guard.hold_client_put_permit(
                admission
                    .acquire(client, ContractInstanceId::new([0xEE; 32]))
                    .await
                    .unwrap(),
            );
            guards.push(guard);
        }
        let mut next = Box::pin(admission.acquire(client, ContractInstanceId::new([0xEE; 32])));
        assert!(
            (&mut next).now_or_never().is_none(),
            "the guards must keep their permits"
        );

        drop(guards.pop());
        assert!(
            next.now_or_never().is_some(),
            "dropping a guard must release its permit"
        );
        drop(guards);
        assert_eq!(admission.tracked_clients(), 0);
    }

    /// `InflightPutGuard` refcounts concurrent PUTs for the same contract,
    /// isolates distinct contracts, removes the entry and closes its watch
    /// channel only when the last guard drops, and cleans up on panic (#6513).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn inflight_put_guard_refcounts_isolates_contracts_and_clears_on_panic() {
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "inflight-put-guard-raii",
                1,
            )
            .await;

        let id_a = ContractInstanceId::new([0xA1; 32]);
        let id_b = ContractInstanceId::new([0xB2; 32]);

        assert!(!op_manager.has_inflight_put(&id_a));
        assert!(op_manager.subscribe_inflight_put_done(&id_a).is_none());
        assert_eq!(op_manager.inflight_puts_len(), 0);

        let g_a1 = op_manager.track_inflight_put(id_a);
        let g_a2 = op_manager.track_inflight_put(id_a);
        let g_b = op_manager.track_inflight_put(id_b);

        assert!(op_manager.has_inflight_put(&id_a));
        assert!(op_manager.has_inflight_put(&id_b));
        assert_eq!(op_manager.inflight_puts_len(), 2);

        let mut done_a = op_manager
            .subscribe_inflight_put_done(&id_a)
            .expect("id_a has in-flight PUT");

        // Dropping one of two guards for id_a must keep id_a tracked and keep
        // the completion watch open.
        drop(g_a1);
        assert!(op_manager.has_inflight_put(&id_a));
        assert_eq!(op_manager.inflight_puts_len(), 2);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), done_a.changed())
                .await
                .is_err(),
            "watch must remain pending while a second guard for id_a is still alive"
        );

        // Dropping the last guard for id_a removes the entry and closes the
        // watch immediately without disturbing id_b.
        drop(g_a2);
        assert!(!op_manager.has_inflight_put(&id_a));
        assert!(op_manager.has_inflight_put(&id_b));
        assert_eq!(op_manager.inflight_puts_len(), 1);
        assert!(
            done_a.changed().await.is_err(),
            "watch must close when the last guard for id_a drops"
        );

        drop(g_b);
        assert!(!op_manager.has_inflight_put(&id_b));
        assert_eq!(op_manager.inflight_puts_len(), 0);

        // A panic while holding the guard must still drop and clean up.
        let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = op_manager.track_inflight_put(id_a);
            assert!(op_manager.has_inflight_put(&id_a));
            assert_eq!(op_manager.inflight_puts_len(), 1);
            panic!("simulated PUT driver panic");
        }));
        assert!(panic_res.is_err());
        assert!(!op_manager.has_inflight_put(&id_a));
        assert_eq!(op_manager.inflight_puts_len(), 0);
    }

    /// Source-grep pin: the four handshake-participating atomic ops
    /// MUST use `Ordering::SeqCst`. Codex r3 + skeptical r3 finding
    /// — `Relaxed` is insufficient for a two-variable Dekker-style
    /// handshake; under a weakly-ordered model both threads can
    /// observe each other's writes as stale, letting a new driver
    /// spawn after the drain has completed (the exact failure mode
    /// the drain exists to prevent). A future contributor who
    /// downgrades any of these to `Relaxed` for "performance" gets
    /// caught at CI time, not in a production incident on ARM.
    #[test]
    fn seqcst_used_for_admission_handshake_atomics() {
        let op_state = include_str!("op_state_manager.rs");
        // Counter bump in ClientOpGuard::new.
        let new_body = op_state
            .split("fn new(counter: Arc<AtomicUsize>, deadlines: Arc<ClientOpDeadlines>) -> Self {")
            .nth(1)
            .and_then(|s| s.split("Self {").next())
            .expect("ClientOpGuard::new body must be findable");
        assert!(
            new_body.contains("fetch_add(1, Ordering::SeqCst)"),
            "ClientOpGuard::new must fetch_add with SeqCst — see \
             admit_client_op rustdoc. Found body:\n{new_body}"
        );

        // Gate load in admit_client_op.
        let admit_body = op_state
            .split("pub(crate) fn admit_client_op(&self) -> Option<ClientOpGuard> {")
            .nth(1)
            .and_then(|s| s.split("\n    }").next())
            .expect("admit_client_op body must be findable");
        assert!(
            admit_body.contains("self.shutting_down.load(Ordering::SeqCst)"),
            "admit_client_op must load shutting_down with SeqCst.\nbody:\n{admit_body}"
        );

        // Node side: gate store + counter loads in node.rs.
        let node_rs = include_str!("../node.rs");
        assert!(
            node_rs.contains("self.shutting_down.store(true, Ordering::SeqCst)"),
            "ShutdownHandle::shutdown Phase 1 must store shutting_down \
             with SeqCst — the gate write must synchronize with \
             admit_client_op's gate load."
        );
        // Both the `initial` read AND the poll-loop read need SeqCst.
        // Count occurrences as a guard against partial downgrade.
        let seqcst_loads = node_rs
            .matches("self.inflight_client_ops.load(Ordering::SeqCst)")
            .count();
        assert!(
            seqcst_loads >= 2,
            "wait_for_drain must load inflight_client_ops with SeqCst \
             at BOTH the initial fast-path AND the poll loop \
             (found {seqcst_loads} SeqCst loads, need >= 2). A single \
             Relaxed load anywhere in the drain re-opens the Dekker \
             race."
        );
    }

    /// `extend_from_now` only ever pushes a deadline out, and an unknown
    /// (already finished) op is left alone.
    #[tokio::test(start_paused = true)]
    async fn client_op_deadline_extension_never_shortens() {
        let deadlines = ClientOpDeadlines::default();
        let id = deadlines.register(DEFAULT_CLIENT_OP_DRAIN_WINDOW);
        let initial = deadlines.latest_deadline().unwrap();
        assert!(deadlines.extend_from_now(id, std::time::Duration::from_secs(1)));
        assert_eq!(deadlines.latest_deadline().unwrap(), initial);
        assert!(deadlines.extend_from_now(id, std::time::Duration::from_secs(600)));
        let extended = deadlines.latest_deadline().unwrap();
        assert!(extended > initial);
        assert!(deadlines.extend_from_now(id, std::time::Duration::from_secs(5)));
        assert_eq!(deadlines.latest_deadline().unwrap(), extended);
        assert!(!deadlines.extend_from_now(id + 1, std::time::Duration::from_secs(5)));
        deadlines.unregister(id);
        assert!(deadlines.latest_deadline().is_none());
    }

    /// A phase end lands even right after a fragment note (it is never
    /// throttled), and it REPLACES a longer phase window: the tail after
    /// a 240 s streaming PUT window gets exactly the tail window.
    #[tokio::test(start_paused = true)]
    async fn phase_end_lands_after_a_fragment_note_and_replaces_a_longer_window() {
        let deadlines = Arc::new(ClientOpDeadlines::default());
        let guard = ClientOpGuard::new(Arc::new(AtomicUsize::new(0)), deadlines.clone());
        tokio::time::advance(std::time::Duration::from_secs(100)).await;
        with_client_op_drain(guard.drain_handle(), async {
            note_client_op_progress(std::time::Duration::from_secs(5));
            tokio::time::advance(std::time::Duration::from_millis(100)).await;
            note_client_op_phase_end();
        })
        .await;
        assert_eq!(
            deadlines.latest_deadline().unwrap(),
            tokio::time::Instant::now() + CLIENT_OP_TAIL_DRAIN_WINDOW,
            "a phase end 100 ms after a fragment note must land and set the tail window"
        );
        // A longer phase window does not carry over into the tail.
        with_client_op_drain(guard.drain_handle(), async {
            note_client_op_progress(std::time::Duration::from_secs(240));
            note_client_op_phase_end();
        })
        .await;
        assert_eq!(
            deadlines.latest_deadline().unwrap(),
            tokio::time::Instant::now() + CLIENT_OP_TAIL_DRAIN_WINDOW,
        );
    }

    /// Source-grep pin (#5838): a counted client op must always have a
    /// drain deadline. `ClientOpGuard::new` registers the deadline
    /// before the SeqCst counter bump, and `Drop` decrements before
    /// unregistering. Swapping either pair lets a drain see a counted op
    /// with no deadline: on admission it would skip an op that just
    /// started, and the drain tests (which drive real guards) only
    /// exercise the intended order.
    #[test]
    fn client_op_deadline_registered_while_counted() {
        // Production code only, so an anchor that moves cannot match this
        // test's own string literals; method bodies end at their
        // 4-space-indented closing brace.
        let src = include_str!("op_state_manager.rs");
        let production = src
            .split_once("\n#[cfg(test)]\nmod ")
            .expect("test module must be locatable")
            .0;
        let method_body = |sig: &str| -> &str {
            let (_, after) = production
                .split_once(sig)
                .unwrap_or_else(|| panic!("{sig} not found in production code"));
            after
                .split_once("\n    }\n")
                .unwrap_or_else(|| panic!("end of {sig} not found"))
                .0
        };

        let new_body = method_body(
            "    pub(super) fn new(counter: Arc<AtomicUsize>, deadlines: Arc<ClientOpDeadlines>) -> Self {",
        );
        let register = new_body
            .find("deadlines.register(")
            .expect("ClientOpGuard::new must register a drain deadline");
        let bump = new_body
            .find("counter.fetch_add(1, Ordering::SeqCst)")
            .expect("ClientOpGuard::new must bump the counter");
        assert!(
            register < bump,
            "ClientOpGuard::new must register the deadline BEFORE the counter bump"
        );

        let (_, after_impl) = production
            .split_once("impl Drop for ClientOpGuard {")
            .expect("impl Drop for ClientOpGuard not found in production code");
        let drop_body = after_impl
            .split_once("\n    }\n")
            .expect("end of ClientOpGuard::drop not found")
            .0;
        let decrement = drop_body
            .find("self.counter.fetch_sub(1,")
            .expect("ClientOpGuard::drop must decrement the counter");
        let unregister = drop_body
            .find("self.deadlines.unregister(self.id)")
            .expect("ClientOpGuard::drop must unregister the deadline");
        assert!(
            decrement < unregister,
            "ClientOpGuard::drop must decrement BEFORE unregistering the deadline"
        );
    }

    /// Source-grep pin: `admit_client_op` must bump the counter
    /// BEFORE checking the gate. The reverse order (check-then-bump)
    /// re-opens the Codex r2 TOCTOU. The `admit_client_op_refuses_when_shutting_down`
    /// test below pins the OUTCOME contract; this pin asserts the
    /// IMPLEMENTATION shape that makes the outcome correct for the
    /// real race window (a refactor that swaps the two lines passes
    /// the outcome test but reopens the race).
    #[test]
    fn admit_client_op_bumps_before_checking_gate() {
        let src = include_str!("op_state_manager.rs");
        let body = src
            .split("pub(crate) fn admit_client_op(&self) -> Option<ClientOpGuard> {")
            .nth(1)
            .and_then(|s| s.split("\n    }").next())
            .expect("admit_client_op body must be findable");
        let bump_pos = body
            .find("self.client_op_guard()")
            .expect("admit_client_op must call client_op_guard()");
        let gate_pos = body
            .find("self.shutting_down.load")
            .expect("admit_client_op must load shutting_down");
        assert!(
            bump_pos < gate_pos,
            "admit_client_op must call client_op_guard() (bump) BEFORE \
             loading shutting_down (check). Reverse order re-opens \
             Codex r2 TOCTOU: a check-then-bump caller can see \
             shutting_down=false, then shutdown sets it and sees \
             counter=0, returns from drain, then caller bumps + \
             spawns into a dead node."
        );
    }

    /// `admit_client_op` returns `None` (no counter bump) when the
    /// `shutting_down` gate is set. Without this test, a refactor that
    /// inverts the gate check (e.g. `if !shutting_down { return None }`)
    /// would compile and let every client op through during shutdown.
    #[test]
    fn admit_client_op_refuses_when_shutting_down() {
        let counter = Arc::new(AtomicUsize::new(0));
        let starts = Arc::new(ClientOpDeadlines::default());
        let gate = Arc::new(AtomicBool::new(true)); // pre-flipped
        // Build a minimal stand-in: just the two atomics — we test
        // `admit_client_op` against an `OpManager`-shaped struct by
        // re-implementing its body here. A full OpManager fixture
        // would drag in the entire node setup. The logic under test
        // is a 4-line function; pinning its semantic via a parallel
        // implementation is acceptable for a single-function gate.
        let admit = || -> Option<ClientOpGuard> {
            let guard = ClientOpGuard::new(counter.clone(), starts.clone());
            if gate.load(Ordering::Relaxed) {
                drop(guard);
                return None;
            }
            Some(guard)
        };

        assert!(
            admit().is_none(),
            "admit_client_op must return None when the gate is set"
        );
        assert_eq!(
            counter.load(Ordering::Relaxed),
            0,
            "the bump-then-check pattern must net-zero the counter \
             on rejection — otherwise the gate leaks bumped counts \
             that the drain then waits on indefinitely."
        );
        assert!(
            starts.latest_deadline().is_none(),
            "a refused admission must not leave a drain deadline behind, \
             or the drain waits for an op that never ran"
        );

        // Open the gate; admit succeeds and bumps the counter.
        gate.store(false, Ordering::Relaxed);
        let g = admit().expect("gate is open, admit must succeed");
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        drop(g);
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    // ===== Restart serve-rehydration (#4780) =====

    /// Build a contract key whose 32-byte instance id and code hash are both
    /// derived from `seed`, so a `HostingMetadata { code_hash }` we persist under
    /// `key.as_bytes()` reconstructs to the SAME key after restore.
    #[cfg(feature = "redb")]
    fn rehydrate_key(seed: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([seed; 32]),
            freenet_stdlib::prelude::CodeHash::new([seed.wrapping_add(0x40); 32]),
        )
    }

    /// #4780 regression: after a restart that restores the hosting cache and
    /// re-establishes connections (so the serve gate's `connection_count == 0`
    /// escape hatch does NOT apply) with no live subscription, a restored hosted
    /// contract whose state is on disk must be SERVED LOCALLY and re-enrolled in
    /// InterestSync anti-entropy — not routed through the network.
    ///
    /// Root cause: startup restore (`Ring::load_hosting_cache` +
    /// `NeighborHostingManager::initialize_from_hosting_cache`) rebuilt the
    /// hosting cache and the advertised-host set but NOT the `InterestManager`.
    /// The serve gate (`client_events::should_serve_local_copy`) and the
    /// interest-sync heartbeat (`node::handle_interest_sync_message`) both key on
    /// `InterestManager::has_local_interest` / the interest hash index, so the
    /// restored copy silently fell out of both. The fix rehydrates local-hosting
    /// interest on restart (`OpManager::rehydrate_local_hosting_interest`).
    ///
    /// This drives the REAL restore path (`load_hosting_cache` against a real
    /// redb store), then the REAL fix method. It also pins the
    /// register-after-state gate (#4782): a restored metadata-only key with no
    /// state on disk must NOT be registered (no phantom interested-but-stateless
    /// entry, #4440).
    ///
    /// Red-without / green-with: neutering `rehydrate_local_hosting_interest` to
    /// a no-op flips the post-restart real-serve-gate (`should_serve_local_copy`),
    /// `has_local_interest`, and `lookup_by_hash` assertions from true to false.
    #[cfg(feature = "redb")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restart_rehydrates_local_hosting_interest_so_cached_get_serves_locally() {
        use crate::client_events::should_serve_local_copy;
        use crate::contract::storages::{HostingMetadata, ReDb};
        use crate::ring::interest::contract_hash;
        use freenet_stdlib::prelude::WrappedState;

        let (op_manager, _guards) =
            build_reroot_test_op_manager("restart-serve-rehydration-4780").await;
        // Re-establish connectivity: connection_count > 0 means the serve gate's
        // isolated-node escape hatch does NOT fire, so serving depends on
        // has_local_interest — exactly the #4780 scenario.
        seed_location_and_one_connection(&op_manager);
        assert!(op_manager.ring.open_connections() > 0);

        // A restored hosted contract WITH state on disk (must be re-served + re-
        // enrolled), and a restored metadata-only contract with NO state (must be
        // skipped by the register-after-state gate).
        let present_key = rehydrate_key(0x11);
        let absent_key = rehydrate_key(0x22);
        let state = WrappedState::new(b"restored contract state".to_vec());

        // --- Simulate the pre-restart on-disk store ---
        let dir = tempfile::tempdir().expect("tempdir");
        let storage: ReDb = ReDb::new(dir.path()).await.expect("open redb");
        storage
            .store_state_sync(&present_key, state.clone())
            .expect("store state for present key");
        let now_ms = 1_000u64;
        storage
            .store_hosting_metadata(
                &present_key,
                HostingMetadata::new(
                    now_ms,
                    0,
                    state.as_ref().len() as u64,
                    **present_key.code_hash(),
                    true,
                ),
            )
            .expect("store hosting metadata for present key");
        // absent_key: hosting metadata only, NO state row on disk.
        storage
            .store_hosting_metadata(
                &absent_key,
                HostingMetadata::new(now_ms, 0, 0, **absent_key.code_hash(), false),
            )
            .expect("store hosting metadata for absent key");

        // --- Restart restore path (mirrors contract::handler::build) ---
        op_manager.ring.set_hosting_storage(storage.clone());
        let restored = op_manager
            .ring
            .load_hosting_cache(&storage, |_id| None)
            .expect("load_hosting_cache");
        assert_eq!(
            restored, 2,
            "both metadata entries restore into the hosting cache"
        );
        assert!(op_manager.ring.is_hosting_contract(&present_key));
        assert!(op_manager.ring.is_hosting_contract(&absent_key));
        assert!(
            op_manager.ring.contract_state_present(&present_key),
            "present key must have on-disk state after restore",
        );
        assert!(
            !op_manager.ring.contract_state_present(&absent_key),
            "absent key must have NO on-disk state (register-after-state control)",
        );

        // The ACTUAL serve decision for a client GET of the present key, using
        // the real production gate with the real inputs a restored contract
        // presents: valid local state (`local_satisfies_request = true`),
        // connections re-established, NOT subscribed, and whatever local
        // interest the InterestManager currently holds. Asserting the real gate
        // (not just the `has_local_interest` input) guards against a future
        // refactor that decouples the serve decision from `has_local_interest`.
        let serves_locally = |key: &ContractKey| {
            should_serve_local_copy(
                /* local_satisfies_request */ true,
                op_manager.ring.open_connections(),
                /* is_subscribed */ op_manager.ring.is_receiving_updates(key),
                /* has_local_interest */
                op_manager.interest_manager.has_local_interest(key),
            )
        };

        // --- Pre-fix state (the #4780 bug): restore did NOT touch the
        // InterestManager, so the serve gate routes to the network ---
        assert!(
            !op_manager.interest_manager.has_local_interest(&present_key),
            "BUG REPRO: restored hosted contract has no local interest after restore",
        );
        // Not subscribed (no live update stream) — the other serve-gate term.
        assert!(!op_manager.ring.is_receiving_updates(&present_key));
        assert!(
            !serves_locally(&present_key),
            "BUG REPRO: the real serve gate returns FALSE for the restored contract \
             (connections up, not subscribed, no local interest) → the GET is routed \
             to the network instead of served from the fresh local copy",
        );
        assert!(
            op_manager
                .interest_manager
                .lookup_by_hash(contract_hash(&present_key))
                .is_empty(),
            "BUG REPRO: restored contract is absent from the interest hash index, \
             so it does not participate in InterestSync anti-entropy",
        );

        // --- Apply the fix ---
        let rehydrated = op_manager.rehydrate_local_hosting_interest();
        assert_eq!(
            rehydrated, 1,
            "only the state-present contract is re-registered; the stateless one is skipped",
        );

        // --- Post-fix: serve LOCALLY + re-enrolled in anti-entropy ---
        assert!(
            op_manager.interest_manager.has_local_interest(&present_key),
            "FIX: restored hosted contract now has local interest",
        );
        assert!(
            serves_locally(&present_key),
            "FIX: the real serve gate now returns TRUE for the restored contract → \
             the GET is answered from the fresh local copy instead of routing to the \
             network (serve-DURING)",
        );
        assert!(
            op_manager
                .interest_manager
                .lookup_by_hash(contract_hash(&present_key))
                .contains(&present_key),
            "FIX: restored contract is back in the interest hash index → it re-joins \
             the InterestSync anti-entropy heartbeat (node::handle_interest_sync_message)",
        );

        // Register-after-state gate: the stateless restored copy must NOT be
        // registered (no phantom interested-but-stateless entry, #4440 / #4782).
        assert!(
            !op_manager.interest_manager.has_local_interest(&absent_key),
            "register-after-state: a restored metadata-only copy with no on-disk \
             state must NOT be registered as interested",
        );
    }

    /// Wiring pin (#4780): `contract::handler::NetworkContractHandler::build`
    /// MUST call `rehydrate_local_hosting_interest` after restoring the hosting
    /// cache, or restored contracts silently stop serving locally / rejoining
    /// anti-entropy. The behavioral test above proves the method WORKS; this pin
    /// proves it is actually invoked at startup (the first `async fn build(` in
    /// handler.rs is `NetworkContractHandler::build`).
    #[test]
    fn handler_build_rehydrates_local_hosting_interest_on_restart() {
        let handler_src = include_str!("../contract/handler.rs");
        let build_body = braced_block_after(handler_src, "async fn build(");
        assert!(
            build_body.contains("rehydrate_local_hosting_interest"),
            "NetworkContractHandler::build must call rehydrate_local_hosting_interest \
             after load_hosting_cache so restored hosted contracts serve locally and \
             rejoin anti-entropy (#4780)",
        );
    }

    /// A blob is verified once, and never on the word of its claimed hash.
    #[test]
    fn code_is_verified_once_per_blob_not_per_claimed_hash() {
        let verified = VerifiedCode::new();
        let calls = std::cell::Cell::new(0);
        let check = |code: &Arc<ContractCode<'static>>| {
            verified.check_with(code, |code| {
                calls.set(calls.get() + 1);
                VerifiedCode::verify(code)
            })
        };
        let module = wat::parse_str("(module)").unwrap();
        let good = Arc::new(ContractCode::from(module.clone()));
        assert!(check(&good) && check(&good) && check(&good.clone()));
        assert_eq!(calls.get(), 1);

        // The same bytes in another blob, then a blob that is not WASM.
        let twin = Arc::new(ContractCode::from(module));
        assert!(check(&twin));
        assert_eq!(calls.get(), 2, "another blob is verified for itself");
        let bad = Arc::new(ContractCode::from(vec![1u8, 2, 3]));
        assert!(!check(&bad) && !check(&bad));
        assert_eq!(calls.get(), 4, "a refusal is not remembered as sound");
    }

    #[tokio::test]
    async fn lookup_local_code_covers_cache_invalidation_disk_offload_and_overload() {
        use freenet_stdlib::prelude::{
            APIVersion, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
        };
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "lookup-local-code-unit",
                1,
            )
            .await;

        // 1. Without contract_code_dir: handler Miss, and handler Overloaded
        // when relay lane is saturated (exercising `queue_full_response_for`).
        // Use a dedicated per-test own_addr (not the default 127.0.0.1:12000)
        // + RAII SaturateGuard so parallel tests never interfere.
        let own_addr: SocketAddr = ([127, 0, 0, 1], 29701).into();
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test(own_addr);
        let absent_hash = CodeHash::new([0xEE; 32]);
        assert!(matches!(
            op_manager
                .lookup_local_code(absent_hash, crate::contract::Priority::NetworkRelay)
                .await,
            LocalCodeLookup::Miss
        ));
        {
            let _sat = crate::operations::relay_admission::sim_overload::saturate_guard(own_addr);
            assert!(matches!(
                op_manager
                    .lookup_local_code(absent_hash, crate::contract::Priority::NetworkRelay)
                    .await,
                LocalCodeLookup::Overloaded
            ));
        }

        // 2. Cache entry with mismatched stored hash is invalidated on lookup.
        let valid_wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let valid_code = Arc::new(ContractCode::from(valid_wasm));
        let valid_hash = *valid_code.hash();
        let bogus_key = CodeHash::new([0x11; 32]);
        op_manager
            .contract_code_cache
            .insert(bogus_key, valid_code.clone());
        assert!(matches!(
            op_manager
                .lookup_local_code(bogus_key, crate::contract::Priority::ClientLocal)
                .await,
            LocalCodeLookup::Miss
        ));
        assert!(
            op_manager.contract_code_cache.get(&bogus_key).is_none(),
            "mismatched cache entry must be invalidated"
        );

        // 3. With contract_code_dir set (production RuntimePool shape): cold disk hit
        // via spawn_blocking succeeds, populates cache, and absent hash returns Miss.
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join(valid_hash.encode()).with_extension("wasm");
        let version = APIVersion::from(ContractContainer::Wasm(ContractWasmAPIVersion::V1(
            WrappedContract::new(valid_code.clone(), Parameters::from(vec![])),
        )));
        let versioned = valid_code
            .to_bytes_versioned(version)
            .expect("serialize versioned wasm");
        std::fs::write(&path, versioned).expect("write versioned wasm");
        op_manager.set_contract_code_dir(tmp.path().to_path_buf());

        match op_manager
            .lookup_local_code(valid_hash, crate::contract::Priority::ClientLocal)
            .await
        {
            LocalCodeLookup::Hit(loaded) => assert_eq!(loaded.data(), valid_code.data()),
            other @ (LocalCodeLookup::Miss | LocalCodeLookup::Overloaded) => {
                panic!("expected Hit from disk offload, got {other:?}")
            }
        }
        assert!(
            op_manager.contract_code_cache.get(&valid_hash).is_some(),
            "disk offload hit must warm contract_code_cache"
        );
        assert!(matches!(
            op_manager
                .lookup_local_code(absent_hash, crate::contract::Priority::NetworkRelay)
                .await,
            LocalCodeLookup::Miss
        ));
    }

    /// When `FetchCodeByHash` hits `ContractError::HandlerTimeout`,
    /// `lookup_local_code` returns `LocalCodeLookup::Overloaded` rather than
    /// misclassifying the timeout as `Miss`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn lookup_local_code_maps_handler_timeout_to_overloaded() {
        let config_args = crate::config::ConfigArgs {
            id: Some("lookup-local-code-handler-timeout".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
            .await
            .expect("NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        tokio::spawn(async move {
            while ch_channel.recv_from_sender().await.is_ok() {
                // Intentionally keep waiting_responses open until timeout.
            }
        });
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = mpsc::channel(16);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = OpManager::new(
            notification_tx,
            ops_ch_channel,
            &node_config,
            crate::tracing::DynamicRegister::new(vec![]),
            connection_manager,
            result_router_tx,
            &task_monitor,
        )
        .expect("OpManager::new");

        let code_hash = CodeHash::new([0xEF; 32]);
        let start = tokio::time::Instant::now();
        let res = op_manager
            .lookup_local_code(code_hash, crate::contract::Priority::NetworkRelay)
            .await;
        let elapsed = start.elapsed();
        assert!(
            elapsed >= RELAY_HANDLER_TIMEOUT,
            "relay FetchCodeByHash must hit HandlerTimeout, elapsed {elapsed:?}"
        );
        assert!(
            matches!(res, LocalCodeLookup::Overloaded),
            "HandlerTimeout on FetchCodeByHash must return Overloaded, got {res:?}"
        );

        let client_start = tokio::time::Instant::now();
        let client_res = op_manager
            .lookup_local_code(code_hash, crate::contract::Priority::ClientLocal)
            .await;
        let client_elapsed = client_start.elapsed();
        assert!(
            client_elapsed >= RELAY_HANDLER_TIMEOUT,
            "client FetchCodeByHash must hit HandlerTimeout, elapsed {client_elapsed:?}"
        );
        assert!(
            matches!(client_res, LocalCodeLookup::Overloaded),
            "ClientLocal HandlerTimeout on FetchCodeByHash must return Overloaded, got {client_res:?}"
        );
    }

    #[tokio::test]
    async fn outbound_target_peer_register_peek_unregister_and_completed() {
        let config_args = crate::config::ConfigArgs {
            id: Some("op-mgr-target-peer-test".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
            .await
            .expect("NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = mpsc::channel(16);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = OpManager::new(
            notification_tx,
            ops_ch_channel,
            &node_config,
            crate::tracing::DynamicRegister::new(vec![]),
            connection_manager,
            result_router_tx,
            &task_monitor,
        )
        .expect("OpManager");
        let cloned = op_manager.clone();

        let tx = Transaction::new::<crate::operations::connect::ConnectMsg>();
        let addr: SocketAddr = "198.51.100.240:9420".parse().unwrap();
        let peer = PeerKeyLocation::new(
            crate::transport::TransportKeypair::new().public().clone(),
            addr,
        );

        assert_eq!(op_manager.peek_target_peer(&tx), None);
        op_manager.register_target_peer(tx, peer.clone());
        assert_eq!(cloned.peek_target_peer(&tx), Some(peer.clone()));

        cloned.unregister_target_peer(&tx);
        assert_eq!(op_manager.peek_target_peer(&tx), None);

        op_manager.register_target_peer(tx, peer.clone());
        assert_eq!(op_manager.peek_target_peer(&tx), Some(peer));
        op_manager.completed(tx);
        assert_eq!(op_manager.peek_target_peer(&tx), None);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn garbage_cleanup_task_sweeps_broadcast_dedup_cache_with_injected_clock() {
        let dir = tempfile::tempdir().unwrap();
        let config_args = crate::config::ConfigArgs {
            id: Some("gc-sweeps-dedup-cache".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            config_paths: crate::config::ConfigPathsArgs {
                config_dir: Some(dir.path().to_path_buf()),
                data_dir: Some(dir.path().to_path_buf()),
                log_dir: Some(dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
                .await
                .expect("NodeConfig");
        let mock_time = Arc::new(crate::util::time_source::SharedMockTimeSource::new());
        node_config.hosting_time_source_override = Some(mock_time.clone());

        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = mpsc::channel(16);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = OpManager::new(
            notification_tx,
            ops_ch_channel,
            &node_config,
            crate::tracing::DynamicRegister::new(vec![]),
            connection_manager,
            result_router_tx,
            &task_monitor,
        )
        .expect("OpManager::new");

        let old_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xA1; 32]),
            CodeHash::new([0xA1; 32]),
        );
        let fresh_key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xB2; 32]),
            CodeHash::new([0xB2; 32]),
        );

        let t0 = op_manager.interest_manager.now();
        assert!(
            !op_manager
                .broadcast_dedup_cache
                .check_and_insert(&old_key, b"old", true, t0)
        );
        assert_eq!(op_manager.broadcast_dedup_cache.len(), 1);

        // Advance tokio time past TWO 60s GC cycles (125s -> tick 24 at T0 + 120s > DEDUP_TTL)
        // WITHOUT advancing mock_time: if GC mistakenly used `tokio::time::Instant::now()`,
        // tick 24 would see age 120s > 60s and prematurely evict `old_key`.
        tokio::time::advance(Duration::from_secs(125)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            op_manager.broadcast_dedup_cache.len(),
            1,
            "GC must not prematurely expire entries when injected clock has not advanced"
        );

        // Now advance the injected clock past DEDUP_TTL (60s), record `fresh_key`
        // at the new time, and let the next 60s GC tick run.
        mock_time.advance_time(Duration::from_secs(61));
        let t1 = op_manager.interest_manager.now();
        assert!(
            !op_manager
                .broadcast_dedup_cache
                .check_and_insert(&fresh_key, b"fresh", true, t1)
        );
        assert_eq!(op_manager.broadcast_dedup_cache.len(), 2);

        tokio::time::advance(Duration::from_secs(65)).await;
        tokio::task::yield_now().await;
        assert_eq!(
            op_manager.broadcast_dedup_cache.len(),
            1,
            "GC must sweep expired `old_key` while retaining `fresh_key`"
        );
        assert!(
            op_manager
                .broadcast_dedup_cache
                .check_and_insert(&fresh_key, b"fresh", true, t1)
        );

        op_manager.ring.trigger_shutdown();
    }

    /// #4565: a transaction that is sent but never reaches `completed()`
    /// (relayed UPDATE broadcasts, the gossip `Transaction::NULL`, a CONNECT
    /// whose driver ended elsewhere) stayed in the live transaction tracker
    /// until its peer disconnected, so a node with long-lived connections
    /// leaked about one entry per relayed UPDATE (see #4565 and its PR for the
    /// heap profile). The GC task must sweep entries that
    /// have not been registered again within the retention window, while
    /// leaving recent ones, and the `has_live_connection` signal they feed,
    /// in place.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn garbage_cleanup_task_sweeps_live_transactions_that_never_complete() {
        let dir = tempfile::tempdir().unwrap();
        let config_args = crate::config::ConfigArgs {
            id: Some("gc-live-tx-sweep".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            config_paths: crate::config::ConfigPathsArgs {
                config_dir: Some(dir.path().to_path_buf()),
                data_dir: Some(dir.path().to_path_buf()),
                log_dir: Some(dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let node_config = crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
            .await
            .expect("NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = mpsc::channel(16);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = OpManager::new(
            notification_tx,
            ops_ch_channel,
            &node_config,
            crate::tracing::DynamicRegister::new(vec![]),
            connection_manager,
            result_router_tx,
            &task_monitor,
        )
        .expect("OpManager::new");

        let tracker = &op_manager.ring.live_tx_tracker;
        let peer: std::net::SocketAddr = "10.0.0.1:31337".parse().unwrap();
        let other: std::net::SocketAddr = "10.0.0.2:31337".parse().unwrap();
        // A relayed UPDATE broadcast to two peers: the second registration
        // rebinds the reverse index and leaves the first peer's entry behind.
        let update = Transaction::new::<crate::operations::update::UpdateMsg>();
        tracker.add_transaction(peer, update);
        tracker.add_transaction(other, update);
        // Gossip and control messages carry `Transaction::NULL`.
        tracker.add_transaction(peer, *Transaction::NULL);
        assert!(tracker.has_live_connection(peer));
        assert!(tracker.has_live_connection(other));

        // Drive the GC task's 5 s ticks (it sweeps the tracker every 12th).
        async fn run_gc_for(d: Duration) {
            for _ in 0..(d.as_secs() / 5) {
                tokio::time::advance(Duration::from_secs(5)).await;
                tokio::task::yield_now().await;
            }
        }
        let retention = crate::ring::LIVE_TX_RETENTION;

        // Inside the retention window nothing is swept, though several
        // sweeps run.
        run_gc_for(retention - Duration::from_secs(120)).await;
        assert!(
            tracker.has_live_connection(peer) && tracker.has_live_connection(other),
            "entries younger than the retention window must survive the sweep"
        );

        // A transaction registered again stays; one that is not is swept.
        let fresh = Transaction::new::<crate::operations::get::GetMsg>();
        tracker.add_transaction(other, fresh);
        // Past the retention for the first entries (with a sweep after it),
        // well inside it for `fresh`.
        run_gc_for(Duration::from_secs(180)).await;
        assert!(
            !tracker.has_live_connection(peer),
            "never-completed transactions must not pin a peer forever"
        );
        assert_eq!(
            tracker.active_transaction_count(),
            1,
            "only the transaction registered within the window may remain"
        );
        assert!(tracker.has_live_connection(other));

        op_manager.ring.trigger_shutdown();
    }

    /// #6766: once every `OpManager` (and so every `new_transactions`
    /// sender) is dropped, `garbage_cleanup_task` must neither spin nor
    /// return. Before the fix `recv()` returned `None` on every poll and the
    /// loop never broke, so the task spun at 100% CPU. Returning instead
    /// would trip `BackgroundTaskMonitor::wait_for_any_exit`, which treats a
    /// clean return as a fatal exit (#4292), so the task must park.
    ///
    /// Spinning is detected with a paused clock: tokio advances it only when
    /// no task is runnable, so the long `sleep` below completes only if the
    /// cleanup task has stopped polling. A spinning task keeps the runtime
    /// busy forever, so the runtime runs on its own thread and this thread
    /// fails the test when it does not finish within the real-time limit.
    #[test]
    fn garbage_cleanup_task_parks_without_spinning_when_op_manager_is_dropped() {
        let (done_tx, done_rx) = std::sync::mpsc::channel::<Result<(), String>>();
        let runner = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()
                .expect("runtime");
            let outcome = rt.block_on(async {
                let dir = tempfile::tempdir().unwrap();
                let config_args = crate::config::ConfigArgs {
                    id: Some("gc-parks-on-drop".to_string()),
                    mode: Some(crate::contract::OperationMode::Local),
                    config_paths: crate::config::ConfigPathsArgs {
                        config_dir: Some(dir.path().to_path_buf()),
                        data_dir: Some(dir.path().to_path_buf()),
                        log_dir: Some(dir.path().to_path_buf()),
                    },
                    ..Default::default()
                };
                let node_config =
                    crate::node::NodeConfig::new(config_args.build().await.expect("Config"))
                        .await
                        .expect("NodeConfig");

                let (_notification_rx, notification_tx) =
                    crate::node::event_loop_notification_channel();
                let (ops_ch_channel, _ch_channel, _wait_for_event) =
                    crate::contract::contract_handler_channel();
                let connection_manager = crate::ring::ConnectionManager::new(&node_config);
                let (result_router_tx, _result_router_rx) = mpsc::channel(16);
                let task_monitor =
                    crate::node::background_task_monitor::BackgroundTaskMonitor::new();
                {
                    let op_manager = OpManager::new(
                        notification_tx,
                        ops_ch_channel,
                        &node_config,
                        crate::tracing::DynamicRegister::new(vec![]),
                        connection_manager,
                        result_router_tx,
                        &task_monitor,
                    )
                    .expect("OpManager::new");
                    // Exercise the receive arm once before the channel closes.
                    op_manager
                        .new_transactions
                        .try_send(Transaction::new::<crate::operations::get::GetMsg>())
                        .expect("queue a transaction");
                }

                // Completes only once no task is runnable (see the doc comment).
                tokio::time::sleep(Duration::from_secs(3600)).await;

                match tokio::time::timeout(
                    Duration::from_secs(600),
                    task_monitor.wait_for_any_exit(),
                )
                .await
                {
                    Err(_elapsed) => Ok(()),
                    Ok(exit) => Err(format!(
                        "a monitored task exited after the OpManager was dropped; \
                         a monitored task must park, not return (#4292). If it is \
                         garbage_cleanup, its loop returned instead of parking: {exit}"
                    )),
                }
            });
            // The receiver is gone only if the test thread already failed
            // on its timeout, so there is no one left to report to.
            if done_tx.send(outcome).is_err() {
                eprintln!("test thread stopped waiting before the runtime finished");
            }
        });

        match done_rx.recv_timeout(std::time::Duration::from_secs(60)) {
            Ok(Ok(())) => {}
            Ok(Err(msg)) => panic!("{msg}"),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!(
                "the runtime never went idle after the OpManager was dropped: a task \
                 is spinning (garbage_cleanup_task on its closed channel is the case \
                 this test exists for, #6766), or a blocking task never finished"
            ),
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                if let Err(panic) = runner.join() {
                    std::panic::resume_unwind(panic);
                }
                panic!("runtime thread ended without reporting an outcome");
            }
        }
    }
}

/// Test-only access to real `ClientOpGuard`s from outside `crate::node`.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    pub(crate) fn deadlines() -> Arc<ClientOpDeadlines> {
        Arc::new(ClientOpDeadlines::default())
    }

    pub(crate) const TAIL_WINDOW: std::time::Duration = CLIENT_OP_TAIL_DRAIN_WINDOW;

    pub(crate) fn admit_test_client_op(deadlines: &Arc<ClientOpDeadlines>) -> ClientOpGuard {
        ClientOpGuard::new(Arc::new(AtomicUsize::new(0)), deadlines.clone())
    }
}
