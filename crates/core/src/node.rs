//! The main node data type which encapsulates all the behaviour for maintaining a connection
//! and performing operations within the network.
//!
//! This module contains the primary event loop (`NodeP2P::run_node`) that orchestrates
//! interactions between different components like the network, operations, contracts, and clients.
//! It receives events and dispatches actions via channels.
//!
//! # Implementations
//! Node comes with different underlying implementations that can be used upon construction.
//! Those implementations are:
//! - libp2p: all the connection is handled by libp2p.
//! - in-memory: a simplifying node used for emulation purposes mainly.
//! - inter-process: similar to in-memory, but can be rana cross multiple processes, closer to the real p2p impl
//!
//! The main node data structure and execution loop.
//! See [`../../architecture.md`](../../architecture.md) for a high-level overview of the node's role and the event loop interactions.

use freenet_stdlib::{
    client_api::{ClientRequest, ErrorKind},
    prelude::ContractInstanceId,
};
use std::{
    borrow::Cow,
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    sync::Arc,
    time::Duration,
};
use std::{collections::HashSet, convert::Infallible};

use self::p2p_impl::NodeP2P;
use crate::{
    client_events::{BoxedClient, ClientEventsProxy, ClientId, OpenRequest},
    config::{Address, GatewayConfig, WebsocketApiConfig},
    contract::{ExecutorError, NetworkContractHandler},
    local_node::Executor,
    message::{InnerMessage, NetMessage, NodeEvent, Transaction, TransactionType},
    operations::{OpError, connect, get, put, subscribe, update},
    ring::{Location, PeerKeyLocation},
    tracing::{EventRegister, NetEventLog, NetEventRegister},
};
use crate::{
    config::Config,
    message::{MessageStats, NetMessageV1},
};
use freenet_stdlib::client_api::DelegateRequest;
use serde::{Deserialize, Serialize};

pub(crate) use network_bridge::{
    ConnectionError, EventLoopNotificationsSender, NetworkBridge, OpExecutionPayload, WaiterReply,
};
// Re-export the UPDATE-broadcast stream-assembly telemetry global (#4440) so the
// `Ring` snapshot task can read it (the broadcast queue lives behind the private
// `network_bridge` module). Mirrors `crate::transport::metrics::TRANSPORT_METRICS`.
// (The module-cache metrics were a sibling process-global until #4488 made them
// a per-node `Arc`.)
pub(crate) use network_bridge::broadcast_queue::BROADCAST_STREAM_METRICS;
// The UPDATE receive drivers hand their terminal-outcome guard to a helper
// that ends a receive as not-hosted (#5809).
pub(crate) use network_bridge::broadcast_payload_mix::ReceiverTerminalGuard;
pub(crate) use network_bridge::broadcast_queue_metrics::BROADCAST_QUEUE_EFFICIENCY_METRICS;
// Re-export the summary-first PUT version gate (#4642 step 3-bis) so
// `ring::connection_manager::ConnectionManager::supports_summary_first_put`
// can consult it — the gate lives behind the private `network_bridge`
// module, so a sibling top-level module (`ring`) needs a targeted
// re-export rather than a path through `network_bridge` directly. Mirrors
// `BROADCAST_STREAM_METRICS` above.
pub(crate) use network_bridge::p2p_protoc::{
    ANTI_ENTROPY_DIGEST_MIN_VERSION, BROADCAST_TARGET_LIST_MIN_VERSION,
    CODE_HASH_FIRST_MIN_VERSION, DELTA_SUMMARY_DIGEST_MIN_VERSION, HASH_BEFORE_STREAM_MIN_VERSION,
    HASH_FIRST_SUMMARIES_MIN_VERSION, PLUMTREE_MIN_VERSION, QUIC_NATIVE_MIN_VERSION,
    STREAM_DELTA_MIN_VERSION, SUMMARY_FIRST_PUT_MIN_VERSION, version_supports_anti_entropy_digests,
    version_supports_broadcast_target_list, version_supports_code_hash_first,
    version_supports_delta_summary_digest, version_supports_hash_before_stream,
    version_supports_hash_first_summaries, version_supports_plumtree,
    version_supports_stream_delta, version_supports_summary_first_put,
};
// The visited-peers bloom gates its index check on the handshake floor (#5994).
pub(crate) use network_bridge::p2p_protoc::parse_crate_version;
// Test-only: the release-timing marker has no runtime reader by design (see
// its rustdoc), so re-exporting it unconditionally is an unused import in the
// non-test build.
#[cfg(test)]
pub(crate) use network_bridge::event_loop_notification_channel_with_capacity;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use network_bridge::p2p_protoc::ANTI_ENTROPY_DIGEST_SHIPPED_IN;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use network_bridge::p2p_protoc::BROADCAST_TARGET_LIST_SHIPPED_IN;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use network_bridge::p2p_protoc::CODE_HASH_FIRST_SHIPPED_IN;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use network_bridge::p2p_protoc::DELTA_SUMMARY_DIGEST_SHIPPED_IN;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use network_bridge::p2p_protoc::HASH_BEFORE_STREAM_SHIPPED_IN;
#[cfg(test)]
pub(crate) use network_bridge::p2p_protoc::HASH_FIRST_SHIPPED_IN;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use network_bridge::p2p_protoc::PLUMTREE_SHIPPED_IN;
#[cfg(test)]
#[allow(unused_imports)]
pub(crate) use network_bridge::p2p_protoc::STREAM_DELTA_SHIPPED_IN;
#[cfg(test)]
pub(crate) use network_bridge::{EventLoopNotificationsReceiver, event_loop_notification_channel};
// Source-walk helpers for crate-wide source pins outside `network_bridge`.
#[cfg(test)]
pub(crate) use network_bridge::p2p_protoc::tests::{collect_rs_files, strip_cfg_test_regions};
// Re-export types for dev_tool and testing
pub use network_bridge::{EventLoopExitReason, NetworkStats, reset_channel_id_counter};

use crate::topology::rate::Rate;
use crate::transport::{PublicKeyTextError, TransportKeypair, TransportPublicKey};
pub(crate) use op_state_manager::OpManager;
#[cfg(test)]
pub(crate) use op_state_manager::test_support as op_state_manager_test_support;
pub(crate) use op_state_manager::{
    InflightPutGuard, note_client_op_phase_end, note_client_op_progress, with_client_op_drain,
};

mod network_bridge;
// Ghost ring-entry removals (#6666), for the router snapshot and tests.
#[cfg(any(test, feature = "testing"))]
pub use network_bridge::p2p_protoc::GhostRemovalTotals;
pub(crate) use network_bridge::p2p_protoc::ghost_removal_totals;
#[cfg(any(test, feature = "testing"))]
pub use network_bridge::p2p_protoc::ghost_ring_entries_removed_this_thread;

/// Where an applied contract update came from (#5062). Re-exported because
/// `operations::update` has to name it to declare its provenance, and
/// `network_bridge` is private outside this module.
pub(crate) use network_bridge::broadcast_payload_mix::{ApplyOrigin, PayloadMix};
pub(crate) use network_bridge::outbound_message_mix::OutboundStreamKind;

// Re-export fault injection types for test infrastructure.
// No cfg gate: underlying items are unconditionally compiled and integration
// tests compile the lib without cfg(test).
pub use network_bridge::in_memory::{FaultInjectorState, get_fault_injector, set_fault_injector};
pub(crate) mod background_task_monitor;
pub(crate) mod join_failure;
pub(crate) mod neighbor_hosting;
pub(crate) mod network_status;
pub use network_status::set_auto_update_state;
mod op_state_manager;
pub(crate) use op_state_manager::LocalCodeLookup;
pub(crate) mod outbound_budget;
mod p2p_impl;
mod request_router;
pub(crate) mod resource_metrics;
#[doc(hidden)]
pub use resource_metrics::{AllocatorStats, set_allocator_stats_source};
pub(crate) mod testing_impl;

#[doc(hidden)]
pub use p2p_impl::QUIC_RESTART_EXIT_CODE;
pub(crate) use p2p_impl::{abort_process_on_redb_poison, exit_for_quic_bind_failure};
pub use p2p_impl::{
    enable_abort_on_fatal_listener_exit, enable_abort_on_redb_poison, enable_fast_crash_exit_code,
    listener_exit_is_graceful,
};
pub use request_router::{DeduplicatedRequest, RequestRouter};

/// Handle to trigger graceful shutdown of the node.
#[derive(Clone)]
pub struct ShutdownHandle {
    tx: tokio::sync::mpsc::Sender<NodeEvent>,
    /// Counter of currently-running client-originated driver tasks
    /// (`run_client_put` / `_get` / `_update` / `_subscribe`). Read by
    /// `shutdown` to wait for those tasks to finish before triggering
    /// the Disconnect.
    inflight_client_ops: Arc<std::sync::atomic::AtomicUsize>,
    /// Drain deadlines of the same drivers. The drain stops waiting
    /// once every op still in flight is past its deadline (#5838); see
    /// [`op_state_manager::ClientOpDeadlines`].
    inflight_client_op_deadlines: Arc<op_state_manager::ClientOpDeadlines>,
    /// Admission gate flipped by `shutdown` *before* the drain begins,
    /// so `start_client_*` can fail fast with `OpError::NodeShuttingDown`
    /// instead of slipping a new op into the post-drain race window.
    /// Same `Arc` is held by `OpManager::shutting_down` so the gate is
    /// visible to the spawn sites without a separate channel.
    shutting_down: Arc<std::sync::atomic::AtomicBool>,
    /// Maximum time to wait for `inflight_client_ops` to reach zero
    /// before forcing the disconnect anyway. `Duration::ZERO` disables
    /// the drain (legacy immediate-disconnect behaviour).
    drain_timeout: std::time::Duration,
}

impl ShutdownHandle {
    /// Trigger a graceful shutdown of the node.
    ///
    /// Three-phase shutdown — order matters:
    ///
    /// 1. **Close admission**: flip `OpManager::shutting_down` so
    ///    `start_client_{put,get,update,subscribe}` immediately
    ///    refuse new work with `OpError::NodeShuttingDown`. Without
    ///    this, a new client op could spawn between the drain
    ///    observing `counter == 0` and Disconnect being sent — that
    ///    op would bump the counter (now unobserved) and then get
    ///    cut off by the Disconnect. (Codex reviewer call-out
    ///    2026-05.)
    /// 2. **Drain**: wait up to `drain_timeout` for the in-flight
    ///    client-op counter to reach zero, but no longer than the
    ///    latest per-op drain deadline (#5838): an op admitted more
    ///    than `OPERATION_TTL` ago that has made no recent streaming
    ///    progress is not waited for. Without this wait, a
    ///    SIGTERM arriving mid-PUT (e.g. release-driven auto-update
    ///    on the nova gateway) drops the client's WebSocket
    ///    mid-operation. See the rationale on
    ///    `Config::shutdown_drain_secs`.
    /// 3. **Disconnect**: send `NodeEvent::Disconnect`, which closes
    ///    peer connections and exits the event loop.
    ///
    /// Scope limitation: the drain covers **client-originated**
    /// drivers only. In-flight *relay* operations (peer-to-peer
    /// PUT/GET this node is forwarding) are NOT drained — those are
    /// short-lived per-message work and the peer can re-attempt. The
    /// targeted failure mode is user-facing WS client requests (the
    /// `freenet-git` mirror), not relay traffic.
    pub async fn shutdown(&self) {
        use std::sync::atomic::Ordering;

        // Phase 1: close admission BEFORE the drain. Subsequent
        // start_client_* calls fail fast. SeqCst is required for the
        // Dekker-style handshake with `admit_client_op` — see
        // `OpManager::admit_client_op` rustdoc for the full memory-
        // ordering analysis (Codex r3 + skeptical r3).
        self.shutting_down.store(true, Ordering::SeqCst);

        // Phase 2: drain.
        self.wait_for_drain().await;

        // Phase 3: trigger event-loop teardown.
        if let Err(err) = self
            .tx
            .send(NodeEvent::Disconnect {
                cause: Some("graceful shutdown".into()),
            })
            .await
        {
            tracing::debug!(
                error = %err,
                "failed to send graceful shutdown signal; shutdown channel may already be closed"
            );
        }
    }

    /// Poll-loop the in-flight client-op counter until it hits zero,
    /// every op still in flight is past its drain deadline, or
    /// `drain_timeout` expires. Cap each individual sleep at 200ms so
    /// the drain can react promptly when the counter clears.
    ///
    /// The deadline cut (#5838): an op's drain deadline is its admission
    /// time plus `OPERATION_TTL`, pushed out by each sign of activity in a
    /// streaming PUT attempt or GET stream claim or assembly, by that
    /// phase's own liveness window (`note_client_op_progress`). Past it,
    /// the op is retrying, stalled,
    /// or still waiting on a peer that never answered (such as an
    /// unanswered summary-first probe, #5839), so holding the shutdown
    /// for it mostly buys a 30 s stop. On the `framework` test peer a
    /// SIGTERM caught 14 River PUTs that were all 68-119 s old; the drain
    /// ran its full 30 s and 8 were still unfinished.
    ///
    /// Counter loads use `SeqCst` so they synchronize with
    /// `ClientOpGuard::new`'s `fetch_add(SeqCst)` — without this, the
    /// Dekker-style handshake described in
    /// `OpManager::admit_client_op` would let a racing client bump
    /// go unobserved (Codex r3 + skeptical r3 finding).
    async fn wait_for_drain(&self) {
        use std::sync::atomic::Ordering;

        if self.drain_timeout.is_zero() {
            return;
        }
        let initial = self.inflight_client_ops.load(Ordering::SeqCst);
        if initial == 0 {
            return;
        }
        if !self.has_drainable_client_op() {
            tracing::info!(
                initial,
                "Shutdown drain skipped: every in-flight client op is past its drain \
                 deadline (admitted over OPERATION_TTL ago, no recent streaming progress)"
            );
            return;
        }
        tracing::info!(
            initial,
            drain_timeout_secs = self.drain_timeout.as_secs(),
            "Shutdown drain: waiting for in-flight client ops to finish"
        );

        // `tokio::time` is appropriate here even under the
        // `TimeSource`-or-bust rule for crates/core: shutdown drain is
        // a process-exit code path that wall-clock blocks on real
        // tokio sleeps, has no analogue in simulation tests, and is
        // explicitly bounded by `drain_timeout`.
        let drained = tokio::time::timeout(self.drain_timeout, async {
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(200));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // First `tick` fires immediately; advance past it so the
            // loop body actually sleeps between checks.
            tick.tick().await;
            loop {
                // SeqCst: participates in the admission handshake
                // (see admit_client_op rustdoc). Relaxed here could
                // let the poll see a stale 0 even after a racing
                // bump, missing a late-arrived op.
                if self.inflight_client_ops.load(Ordering::SeqCst) == 0 {
                    return true;
                }
                if !self.has_drainable_client_op() {
                    // The last op may have finished between the two
                    // checks; report that rather than an abandonment.
                    return self.inflight_client_ops.load(Ordering::SeqCst) == 0;
                }
                tick.tick().await;
            }
        })
        .await;

        // Final log-only read after the drain decision — Relaxed is
        // fine, this doesn't gate any further action.
        let remaining = self.inflight_client_ops.load(Ordering::Relaxed);
        match drained {
            Ok(true) => {
                tracing::info!(initial, "Shutdown drain complete (all client ops finished)")
            }
            Ok(false) => tracing::info!(
                initial,
                remaining,
                "Shutdown drain complete: the client ops still in flight are all past their \
                 drain deadline (admitted over OPERATION_TTL ago, no recent streaming progress)"
            ),
            Err(_) => tracing::warn!(
                initial,
                remaining,
                drain_timeout_secs = self.drain_timeout.as_secs(),
                "Shutdown drain timed out; proceeding with disconnect"
            ),
        }
    }

    /// Whether any in-flight client op is still within its drain
    /// deadline, i.e. worth holding the shutdown for.
    fn has_drainable_client_op(&self) -> bool {
        self.inflight_client_op_deadlines
            .latest_deadline()
            .is_some_and(|deadline| tokio::time::Instant::now() < deadline)
    }
}

pub struct Node {
    inner: NodeP2P,
    shutdown_handle: ShutdownHandle,
}

impl Node {
    pub fn update_location(&mut self, location: Location) {
        self.inner
            .op_manager
            .ring
            .connection_manager
            .update_location(Some(location));
    }

    /// Get a handle that can be used to trigger graceful shutdown.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.shutdown_handle.clone()
    }

    pub async fn run(self) -> anyhow::Result<Infallible> {
        self.inner.run_node().await
    }
}

/// When instancing a node you can either join an existing network or bootstrap a new network with a listener
/// which will act as the initial provider. This initial peer will be listening at the provided port and assigned IP.
/// If those are not free the instancing process will return an error.
///
/// In order to bootstrap a new network the following arguments are required to be provided to the builder:
/// - ip: IP associated to the initial node.
/// - port: listening port of the initial node.
///
/// If both are provided but also additional peers are added via the [`Self::add_gateway()`] method, this node will
/// be listening but also try to connect to an existing peer.
#[derive(Serialize, Deserialize, Clone, Debug)]
#[non_exhaustive] // avoid directly instantiating this struct
pub struct NodeConfig {
    /// Determines if an initial connection should be attempted.
    /// Only true for an initial gateway/node. If false, the gateway will be disconnected unless other peers connect through it.
    pub should_connect: bool,
    pub is_gateway: bool,
    /// If not specified, a key is generated and used when creating the node.
    pub key_pair: TransportKeypair,
    // optional local info, in case this is an initial bootstrap node
    /// IP to bind to the network listener.
    pub network_listener_ip: IpAddr,
    /// socket port to bind to the network listener.
    pub network_listener_port: u16,
    /// Our own external socket address, if known (set for gateways, learned for peers).
    pub(crate) own_addr: Option<SocketAddr>,
    /// External address learned after startup, shared with this node's
    /// `ConnectionManager` (which writes it) and with every telemetry emitter
    /// holding a [`TelemetryPeerId`](crate::tracing::telemetry::TelemetryPeerId)
    /// (which read it per emission). Not serialized: it is runtime state.
    #[serde(skip)]
    pub(crate) telemetry_learned_addr: crate::tracing::telemetry::TelemetryAddrCell,
    pub(crate) config: Arc<Config>,
    /// At least one gateway is required for joining the network.
    /// Not necessary if this is an initial node.
    pub(crate) gateways: Vec<InitPeerNode>,
    /// the location of this node, used for gateways.
    pub(crate) location: Option<Location>,
    pub(crate) max_hops_to_live: Option<usize>,
    pub(crate) rnd_if_htl_above: Option<usize>,
    pub(crate) max_number_conn: Option<usize>,
    pub(crate) min_number_conn: Option<usize>,
    pub(crate) max_upstream_bandwidth: Option<Rate>,
    pub(crate) max_downstream_bandwidth: Option<Rate>,
    pub(crate) blocked_addresses: Option<HashSet<SocketAddr>>,
    pub(crate) transient_budget: usize,
    /// Base interval of the connect-failure backoff. `None` reads
    /// `FREENET_BACKOFF_BASE_SECS`, then the default. Set only by a simulation.
    pub(crate) connect_backoff_base: Option<Duration>,
    /// How often this peer probes a gateway for its version. `None` is the
    /// default (`ring::GATEWAY_VERSION_PROBE_INTERVAL`). Set only by a
    /// simulation. `#[serde(skip)]`; never serialized.
    #[serde(skip)]
    pub(crate) gateway_version_probe_interval: Option<Duration>,
    pub(crate) transient_ttl: Duration,
    /// Minimum ring connections before this peer advertises readiness
    /// to accept non-CONNECT operations. `None` or `Some(0)` disables the gate.
    /// Default: `Some(3)` in production.
    #[serde(default)]
    pub(crate) relay_ready_connections: Option<usize>,
    /// Test-only override for the summary-first PUT probe version floor
    /// (`SUMMARY_FIRST_PUT_MIN_VERSION`). Threaded exactly like
    /// `subscribe_hint_floor_override` above: consulted as
    /// `summary_first_put_floor_override().unwrap_or(SUMMARY_FIRST_PUT_MIN_VERSION)`
    /// by `ConnectionManager::supports_summary_first_put`, the send gate the
    /// originator's PUT driver checks before probing a target.
    ///
    /// In production this is `None` → the real `(0, 2, 95)` floor (untouched).
    ///
    /// In simulations every `SimNetwork` defaults this to an unreachable
    /// floor (`SimNetwork::SIM_MIGRATION_DISABLED_FLOOR`), mirroring
    /// `subscribe_hint_floor_override`'s fail-closed default: summary-first
    /// PUT is genuinely opt-in per sim via
    /// `SimNetwork::enable_summary_first_put`, rather than firing in every
    /// sim once the crate version passes the real floor.
    ///
    /// Not cfg-gated for the same reason as `subscribe_hint_floor_override`:
    /// `node::testing_impl` sets it and is compiled unconditionally.
    /// `#[serde(skip)]`; never serialized.
    #[serde(skip)]
    pub(crate) summary_first_put_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the hash-first summary version floor
    /// (`HASH_FIRST_SUMMARIES_MIN_VERSION`, #4965). Threaded exactly like the
    /// two overrides above and consulted as
    /// `hash_first_summaries_floor_override().unwrap_or(HASH_FIRST_SUMMARIES_MIN_VERSION)`
    /// by `ConnectionManager::supports_hash_first_summaries`.
    ///
    /// In production this is `None` → the real `(0, 2, 116)` floor (untouched).
    ///
    /// **Simulations default this to `SIM_MIGRATION_ENABLED_FLOOR` — ON — which
    /// is the OPPOSITE of the two overrides above.** The deviation is
    /// deliberate and is the whole reason this field exists. Those two gate
    /// behavioural *cascades* (extra directed subscribes, extra probes) that
    /// pile load onto unrelated sims, so they fail closed. Hash-first changes
    /// only the ENCODING of an exchange that already runs in every sim, with
    /// identical convergence semantics — so defaulting it ON costs unrelated
    /// sims nothing and buys the one thing a version-gated wire change
    /// otherwise cannot get: the whole simulation suite exercising the new
    /// path BEFORE the release that lifts the crate version over the floor.
    /// Without it, the first integration-level run of this code would be the
    /// release PR itself, where a red sim could not be attributed between the
    /// feature and the version bump.
    ///
    /// `SimNetwork::disable_hash_first_summaries` pins it OFF for a test that
    /// needs the pre-0.2.116 fallback (mixed-version interop), and
    /// `enable_hash_first_summaries` states the default explicitly at a call
    /// site that depends on it.
    ///
    /// Not cfg-gated for the same reason as `subscribe_hint_floor_override`:
    /// `node::testing_impl` sets it and is compiled unconditionally.
    /// `#[serde(skip)]`; never serialized.
    #[serde(skip)]
    pub(crate) hash_first_summaries_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the version-carrying-ack floor
    /// (`GATEWAY_ACK_VERSION_MIN_VERSION`, #5161). Threaded down into the
    /// TRANSPORT layer (`create_connection_handler`), unlike the three
    /// overrides above, which are read at the `ConnectionManager`: the gate it
    /// controls decides how a handshake ack is ENCODED, and the handshake runs
    /// below the node layer entirely.
    ///
    /// In production this is `None` → the real `(0, 2, 120)` floor (untouched).
    ///
    /// **Simulations default this to `None` too**, unlike the two cascade
    /// gates: production nodes learn their gateway's version from the ack, and
    /// without it no pair connects natively. The version it teaches is the
    /// INPUT to every other `version_supports_*` gate, so node->gateway links
    /// are eligible for those features in default sims, as in production.
    ///
    /// A sim testing the pre-#5161 behaviour calls
    /// `SimNetwork::disable_gateway_ack_version`; `enable_gateway_ack_version`
    /// pins it on independent of the floor.
    ///
    /// Not cfg-gated for the same reason as `subscribe_hint_floor_override`:
    /// `node::testing_impl` sets it and is compiled unconditionally.
    /// `#[serde(skip)]`; never serialized.
    #[serde(skip)]
    pub(crate) ack_version_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the originator-target-list version floor
    /// ([`BROADCAST_TARGET_LIST_MIN_VERSION`], #5147). Threaded exactly like
    /// the three overrides above and consulted as
    /// `broadcast_target_list_floor_override.unwrap_or(BROADCAST_TARGET_LIST_MIN_VERSION)`
    /// by `ConnectionManager::supports_broadcast_target_list`.
    ///
    /// In production this is `None` → the real `(0, 2, 120)` floor.
    ///
    /// **Simulations default this to `SIM_MIGRATION_DISABLED_FLOOR` — OFF —
    /// like `subscribe_hint_floor_override` and `summary_first_put_floor_override`,
    /// and unlike `hash_first_summaries_floor_override`.** The rule stated at
    /// that field applies: hash-first defaults ON because it changes only the
    /// ENCODING of an exchange with identical semantics, whereas this gate
    /// changes BEHAVIOUR — it removes peers from a fan-out. Every sim that
    /// asserts on delivery or convergence would silently be exercising a
    /// different delivery graph, and a failure could not be attributed between
    /// the sim's own subject and this suppression. Tests that want it opt in
    /// via `SimNetwork::enable_broadcast_target_list`.
    ///
    /// Not cfg-gated, for the same reason as the others: `node::testing_impl`
    /// sets it and is compiled unconditionally. `#[serde(skip)]`; never
    /// serialized.
    #[serde(skip)]
    pub(crate) broadcast_target_list_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the digest-first anti-entropy version floor
    /// ([`ANTI_ENTROPY_DIGEST_MIN_VERSION`], #5157). `None` in production.
    #[serde(skip)]
    pub(crate) anti_entropy_digest_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the hash-before-stream version floor
    /// ([`HASH_BEFORE_STREAM_MIN_VERSION`]). `None` in production.
    #[serde(skip)]
    pub(crate) hash_before_stream_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the code-hash-first GET/PUT version floor
    /// ([`CODE_HASH_FIRST_MIN_VERSION`], #5707). `None` in production.
    #[serde(skip)]
    pub(crate) code_hash_first_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the Plumtree broadcast-tree version floor
    /// ([`PLUMTREE_MIN_VERSION`]). `None` in production.
    #[serde(skip)]
    pub(crate) plumtree_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the streamed large broadcast delta version floor
    /// ([`STREAM_DELTA_MIN_VERSION`]). `None` in production.
    #[serde(skip)]
    pub(crate) stream_delta_floor_override: Option<(u8, u8, u16)>,
    /// Test-only override for the delta summary-digest version floor
    /// ([`DELTA_SUMMARY_DIGEST_MIN_VERSION`]). `None` in production.
    #[serde(skip)]
    pub(crate) delta_summary_digest_floor_override: Option<(u8, u8, u16)>,
    /// Simulation-only: the protocol version this node advertises in its
    /// transport handshakes instead of the real one, so a simulation can
    /// emulate an older peer (`SimNetwork::with_node_advertised_version`).
    /// The node still behaves as this binary; only what its peers learn of
    /// its version changes. `None` in production. `#[serde(skip)]`.
    #[serde(skip)]
    pub(crate) advertised_version_override: Option<(u8, u8, u16)>,
    /// Test-only override for the QUIC-native wire floor
    /// ([`QUIC_NATIVE_MIN_VERSION`], #5940), read by the connection listener
    /// as `quic_native_floor_override.unwrap_or(QUIC_NATIVE_MIN_VERSION)`.
    /// Until the release that ships the decoder, the real floor is above every
    /// version a test runs, so a test that wants the native wire variants on
    /// the wire must lower it (`SimNetwork::with_quic_native_floor`). `None`
    /// in production. `#[serde(skip)]`.
    #[serde(skip)]
    pub(crate) quic_native_floor_override: Option<(u8, u8, u16)>,
    /// Simulation-only: QUIC-native connects on, at this release percent, in
    /// place of `NATIVE_DIAL_READY` and `QUIC_NATIVE_PERCENT`, in production
    /// they are true and 100 (the floor release; `SimNetwork::with_native_connect`). Read
    /// into the node's `NativeConnectState`. `None` in production.
    /// `#[serde(skip)]`.
    #[serde(skip)]
    pub(crate) native_connect_override: Option<u8>,
    /// Simulation-only: this node never offers QUIC-native as joiner, but
    /// decides as acceptor as usual (`SimNetwork::with_node_native_joiner_off`),
    /// standing in for a node that rarely joins. `false` in production.
    #[serde(skip)]
    pub(crate) native_joiner_off: bool,
    /// Simulation-only: this node offers QUIC-native as joiner but cannot use
    /// a `Native` decision when the response comes, standing in for a joiner
    /// demoted (or whose endpoint went down) between its offer and the
    /// acceptor's response (`SimNetwork::with_node_native_refuses_decisions`).
    /// `false` in production.
    #[serde(skip)]
    pub(crate) native_refuses_decisions: bool,
    /// Simulation-only: native gateway joins on, at this percent, in place of
    /// `NATIVE_DIAL_READY` and `GATEWAY_NATIVE_JOIN_PERCENT`. In production
    /// `NATIVE_DIAL_READY` is true since A+ step 1, and only
    /// `GATEWAY_NATIVE_JOIN_PERCENT` (100 since the floor release) sets the
    /// share of joins to a gateway marked native that try native first
    /// (`SimNetwork::with_native_gateway_join`).
    /// Read into the node's `NativeConnectState`. `None` in production.
    /// `#[serde(skip)]`.
    #[serde(skip)]
    pub(crate) native_gateway_join_override: Option<u8>,
    /// Simulation-only: decode the QUIC-native wire variants as a release
    /// below their floor does, failing the message and closing the
    /// connection, and never emit them
    /// (`SimNetwork::with_node_pre_floor_native_decoder`). Combined with an
    /// advertised pre-floor version, the node stands in for an older peer
    /// whose decoder lacks the variants. `false` in production.
    /// `#[serde(skip)]`.
    #[serde(skip)]
    pub(crate) native_wire_pre_floor: bool,
    /// Simulation-only: the QUIC endpoint's idle timeout instead of its
    /// clock's (24 h on `VirtualTime`), so a simulation can see a silent QUIC
    /// path time out (`SimNetwork::with_quic_idle_timeout`). `None` in
    /// production. `#[serde(skip)]`.
    #[serde(skip)]
    pub(crate) quic_idle_timeout_override: Option<std::time::Duration>,
    /// Test-only harness flag: when set, a startup-hosted contract
    /// (`SeedHostedContract`, i.e. `append_contracts` with `subscription =
    /// true`) is registered in the neighbor-hosting advertised set so the
    /// connection-established `HostingStateResponse` exchange advertises it to
    /// neighbors. Defaults to `false` — the harness's historical behavior, so
    /// a seeded host does NOT advertise and a key-routed GET to a
    /// non-hosting region still dead-ends (the migration dead-end controls
    /// depend on this). Opted into per-network via
    /// `SimNetwork::enable_seeded_host_advertisements` for tests that exercise
    /// the terminal advertisement consult. Not cfg-gated for the same reason
    /// as `subscribe_hint_floor_override`. `#[serde(skip)]`.
    #[serde(skip)]
    pub(crate) advertise_seeded_hosts: bool,
    /// Test-only override for the hosting manager's time source.
    ///
    /// Lets simulation tests inject a controllable clock (e.g.
    /// `SharedMockTimeSource`) so hosting-cache TTL and subscription-lease
    /// eviction advance deterministically under test control instead of wall
    /// time. `None` in production (and never serialized — `#[serde(skip)]`),
    /// where the `Ring`'s default `Arc<InstantTimeSrc>` is used. Consumed at
    /// `Ring::new` → `HostingManager::with_time_source`. See #4642 (piece A).
    ///
    /// Not cfg-gated for the same reason as `governance_config_override`:
    /// `node::testing_impl` sets it and is compiled unconditionally, so the
    /// field must exist in every build. The `Option` is simply always `None`
    /// outside tests.
    #[serde(skip)]
    pub(crate) hosting_time_source_override: Option<crate::util::time_source::DynTimeSource>,

    /// Optional clock override for the UPDATE dispatch rate limiter
    /// (`crate::ring::update_rate_limit::UpdateRateLimiter`).
    ///
    /// SEPARATE from [`Self::hosting_time_source_override`] on purpose: the
    /// hosting override is already read by several sims to compress hosting
    /// TTLs, and folding the rate limiter onto it would silently change what
    /// those sims measure. `None` in production, where the `Ring`'s default
    /// `Arc<InstantTimeSrc>` is used.
    ///
    /// Exists so a test can decide the limiter's verdict rather than racing a
    /// 100 ms wall-clock window: priming a `(sender, contract)` pair and then
    /// dispatching a message that must be REJECTED is only deterministic if the
    /// clock cannot advance in between (#5510).
    ///
    /// Not cfg-gated, for the same reason as `hosting_time_source_override`.
    #[serde(skip)]
    pub(crate) update_rate_limit_time_source_override:
        Option<crate::util::time_source::DynTimeSource>,

    /// Optional Tier-0 (unsubscribed) hosted-contract count ceiling override
    /// `(cap, hold_existing)` for simulation tests (`SimNetwork::with_tier0_count_cap`).
    /// Applied after startup contract seeding so a simulation can start a node
    /// over-bound and observe gradual paced shrink. `None` in production.
    #[serde(skip)]
    pub(crate) tier0_count_cap_override: Option<(u64, bool)>,
}

/// True when the network listener is bound to loopback but at least one
/// gateway is not, so every packet to that gateway fails (#5798).
///
/// Loopback-only test networks (every peer and gateway on `127.0.0.x`) are
/// deliberate and stay silent.
fn loopback_listener_with_remote_gateways(listener_ip: IpAddr, gateways: &[SocketAddr]) -> bool {
    listener_ip.to_canonical().is_loopback()
        && gateways
            .iter()
            .any(|gw| !gw.ip().to_canonical().is_loopback())
}

impl NodeConfig {
    /// Effective resident memory profile for this node, honoring both
    /// `NodeConfig.is_gateway` (set by simulations via [`Self::is_gateway()`])
    /// and `Config.is_gateway` / `Config.ws_api.hosted_mode`.
    pub(crate) fn memory_profile(&self) -> crate::config::MemoryProfile {
        crate::config::MemoryProfile::from_roles(
            self.is_gateway || self.config.is_gateway,
            self.config.ws_api.hosted_mode,
        )
    }

    /// Effective memory limit in bytes for resident caches and budgets,
    /// honoring [`Self::memory_profile`].
    pub(crate) fn effective_memory_limit_bytes(&self, fallback: usize) -> usize {
        let host_ram = crate::wasm_runtime::read_total_ram_bytes().unwrap_or(fallback);
        self.memory_profile().effective_memory_limit(host_ram)
    }

    /// Effective memory limit in bytes for QUIC endpoint buffer and
    /// connection-cap sizing, honoring [`Self::memory_profile`].
    pub(crate) fn effective_quic_memory_limit_bytes(&self) -> usize {
        let host_ram = crate::wasm_runtime::read_total_ram_bytes()
            .unwrap_or(crate::config::QUIC_FALLBACK_TOTAL_RAM);
        self.memory_profile().effective_quic_memory_limit(host_ram)
    }

    /// The QUIC endpoint settings the transport is opened with: those of
    /// `transport-quic` (`None` when it is off), with the simulation's idle
    /// timeout ([`Self::quic_idle_timeout_override`]) when one is set.
    pub(crate) fn quic_settings(&self) -> Option<crate::transport::quic::QuicSettings> {
        self.config
            .network_api
            .quic_settings_with_memory(self.effective_quic_memory_limit_bytes())
            .map(|settings| crate::transport::quic::QuicSettings {
                idle_timeout: self.quic_idle_timeout_override.or(settings.idle_timeout),
                ..settings
            })
    }

    /// This node's own peer id as a telemetry attribution handle
    /// (public key + address). The address starts as the configured
    /// external address, or the listener address for a non-gateway node
    /// that has not joined yet, and follows the address `ConnectionManager`
    /// learns from then on: emitters call `get()` at emit time instead of
    /// caching a string. Shared by the telemetry reporter and the
    /// shadow-RTT / reference-ping emitters so the constructions can't drift.
    pub(crate) fn local_peer_id(&self) -> crate::tracing::telemetry::TelemetryPeerId {
        let fallback = self.own_addr.unwrap_or_else(|| {
            std::net::SocketAddr::new(self.network_listener_ip, self.network_listener_port)
        });
        crate::tracing::telemetry::TelemetryPeerId::new(
            self.key_pair.public().clone(),
            fallback,
            self.telemetry_learned_addr.clone(),
        )
    }

    pub async fn new(config: Config) -> anyhow::Result<NodeConfig> {
        Self::new_resolving(config, |address| async move {
            Self::resolve_gateway_addrs(&address).await
        })
        .await
    }

    /// [`Self::new`] with `resolve` in place of the DNS lookup of a gateway's
    /// address, so that a test can give a gateway several addresses whatever
    /// the host resolves.
    async fn new_resolving<F>(
        config: Config,
        resolve: impl Fn(Address) -> F,
    ) -> anyhow::Result<NodeConfig>
    where
        F: Future<Output = anyhow::Result<Vec<SocketAddr>>>,
    {
        tracing::info!("Loading node configuration for mode {}", config.mode);

        // Reclaim `_EVENT_LOG` segments written by an earlier release, now that
        // the diagnostic event log is off by default on network nodes (#5035).
        // No-ops (and logs nothing) unless there is something to remove, so
        // every startup after the first is silent. The guards live in
        // `reclaim_orphaned_event_log`: it refuses to touch anything while the
        // log is enabled, and never sweeps the Local-mode `_EVENT_LOG_LOCAL`
        // that `fdev verify-state` reads.
        //
        // Placed here rather than beside the `event_log_enabled()` gate in
        // `build_with_flush_handle` because this is the first thing `freenet
        // network` does with a fully-resolved `Config` (`run_network` ->
        // `NodeConfig::new`), and unlike a full node build it is cheap enough
        // to drive from a unit test — so the wiring is pinned by behaviour
        // rather than by a source scrape.
        // Audited 2026-08-30, every `NodeConfig::new` call site in the
        // workspace: `bin/freenet.rs` (`run_network`) is the only caller on the
        // REAL-NODE STARTUP PATH, so it is the only way this sweep reaches a
        // real data dir.
        //
        // Every other caller is safe, but NOT for the reason an earlier draft
        // of this comment gave. It said they are all `#[cfg(test)]` fixtures or
        // the `#[freenet_test]` harness, and that all of them get a temp data
        // dir from `ConfigPathsArgs::default_dirs`. Neither half is true, so do
        // not re-derive safety from it: `node/testing_impl.rs` and `test_utils`
        // are NOT cfg-gated (they compile into release builds), the
        // `crates/core/tests/*` integration tests are neither fixtures nor the
        // harness, and none of those reach `default_dirs` at all.
        //
        // The invariant that actually holds, checked caller by caller, is that
        // each non-`run_network` caller trips at least one of:
        //   - an explicit `tempfile` data dir — the `#[freenet_test]` harness
        //     (`freenet-macros/src/codegen.rs`) and every `crates/core/tests/*`
        //     integration test set one directly;
        //   - `mode: Local`, which the Network-mode guard refuses —
        //     `node/testing_impl.rs`;
        //   - `enable_event_log: Some(true)`, which the enabled guard refuses —
        //     also the `#[freenet_test]` harness.
        // If you add a caller that starts a real node, re-check that it should
        // be deleting files before it does.
        crate::tracing::reclaim_orphaned_event_log(&config);

        // Get our own public key to filter out self-connections
        let own_pub_key = config.transport_keypair().public();

        let mut gateways = Vec::with_capacity(config.gateways.len());
        let mut gateway_addrs = Vec::with_capacity(config.gateways.len());
        // The last resolution failure, returned only if NO gateway resolved.
        let mut unresolved_error = None;
        // Why each gateway with an unusable key was skipped; reported (all of
        // them, capped) only if NO gateway was usable.
        let mut skipped_reasons: Vec<String> = Vec::new();
        for gw in &config.gateways {
            let GatewayConfig {
                address,
                public_key_path,
                location,
                native,
                ipv6,
            } = gw;

            // Wait for the public key file to hold an X25519 key (hex or base58).
            // The gateway may still be initializing and converting from RSA PEM.
            //
            // A key that is missing, unreadable, or malformed skips THIS
            // gateway with a warning rather than failing startup: the key files
            // come from a remote index and a cache, so one bad entry (a key the
            // index lists before it serves it, a truncated download) must not
            // stop the node bootstrapping through the other gateways.
            let mut parsed_key = None;
            for attempt in 0..10 {
                let buf = match std::fs::read_to_string(public_key_path) {
                    Ok(buf) => buf,
                    Err(e) => {
                        tracing::warn!(
                            public_key_path = ?public_key_path,
                            address = ?address,
                            error = %e,
                            "Skipping gateway whose public key cannot be read"
                        );
                        skipped_reasons.push(format!(
                            "{address:?}: failed loading gateway pubkey from {public_key_path:?}: {e}"
                        ));
                        break;
                    }
                };
                let buf = buf.trim();

                // Check for legacy RSA PEM format - gateway may still be initializing
                if buf.starts_with("-----BEGIN") {
                    if attempt < 9 {
                        tracing::debug!(
                            public_key_path = ?public_key_path,
                            attempt = attempt + 1,
                            "Gateway public key is still RSA PEM format, waiting for X25519 conversion..."
                        );
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        continue;
                    } else {
                        tracing::warn!(
                            public_key_path = ?public_key_path,
                            "Gateway public key still in RSA PEM format after 5s. Skipping this gateway."
                        );
                        skipped_reasons.push(format!(
                            "{address:?}: public key {public_key_path:?} still in legacy RSA PEM format"
                        ));
                        break;
                    }
                }

                // Hex (what every release writes) or base58.
                match TransportPublicKey::from_text(buf) {
                    Ok(key) => {
                        parsed_key = Some(key);
                    }
                    Err(PublicKeyTextError::Length(len)) => {
                        tracing::warn!(
                            public_key_path = ?public_key_path,
                            address = ?address,
                            "Skipping gateway with invalid public key length {} (expected 32)",
                            len
                        );
                        skipped_reasons.push(format!(
                            "{address:?}: invalid gateway pubkey length {len} (expected 32) from {public_key_path:?}"
                        ));
                    }
                    Err(e) => {
                        tracing::warn!(
                            public_key_path = ?public_key_path,
                            address = ?address,
                            error = %e,
                            "Skipping gateway whose public key cannot be decoded"
                        );
                        skipped_reasons.push(format!(
                            "{address:?}: failed to decode gateway pubkey from {public_key_path:?}: {e}"
                        ));
                    }
                }
                break;
            }

            let transport_pub_key = match parsed_key {
                Some(key) => key,
                None => continue, // Skip this gateway
            };

            // Skip if this gateway's public key matches our own
            if &transport_pub_key == own_pub_key {
                tracing::warn!(
                    "Skipping gateway with same public key as self: {:?}",
                    public_key_path
                );
                continue;
            }

            // One unresolvable gateway must not stop the node: a cached or
            // compiled-in hostname outlives its DNS record once that gateway is
            // retired, and the remaining gateways can still bootstrap us. The
            // skip lasts for this process: a gateway that failed to resolve
            // only transiently is not retried until the next start.
            let mut addresses = match resolve(address.clone()).await {
                Ok(addresses) => addresses,
                Err(error) => {
                    tracing::warn!(
                        address = ?address,
                        error = %error,
                        "Skipping gateway whose address cannot be resolved"
                    );
                    unresolved_error = Some(error);
                    continue;
                }
            };
            if let (Some(ipv6), Some(first)) = (ipv6, addresses.first()) {
                let ipv6 = SocketAddr::from((*ipv6, first.port()));
                if !addresses.contains(&ipv6) {
                    addresses.push(ipv6);
                }
            }
            // The ring knows a gateway by its IPv4 address if it has one
            // (#7074), and the first address gives its location.
            addresses.sort_by_key(SocketAddr::is_ipv6);
            // The gateway's identity is its key: every address it resolves to
            // belongs to this one entry, the first being the one tried first.
            let Some((&address, other_addresses)) = addresses.split_first() else {
                continue;
            };
            let peer_key_location = PeerKeyLocation::new(transport_pub_key, address);
            let location = match location {
                Some(loc) => match Location::try_from(*loc) {
                    Ok(valid) => valid,
                    Err(error) => {
                        tracing::warn!(
                            address = %address,
                            location = %loc,
                            error = %error,
                            "Skipping gateway with invalid configured location"
                        );
                        skipped_reasons.push(format!(
                            "{address}: invalid configured gateway location {loc}: {error}"
                        ));
                        continue;
                    }
                },
                None => Location::from_address(&address),
            };
            gateway_addrs.extend_from_slice(&addresses);
            gateways.push(
                InitPeerNode::new(peer_key_location, location)
                    .with_native(*native)
                    .with_other_addresses(other_addresses.to_vec()),
            );
        }
        // A gateway may run with no bootstrap peers (isolated gateways are a
        // valid configuration), so only a peer that needs one fails here.
        if gateways.is_empty() && !config.is_gateway {
            if !skipped_reasons.is_empty() {
                const SHOWN: usize = 5;
                let total = skipped_reasons.len();
                let mut detail = skipped_reasons
                    .iter()
                    .take(SHOWN)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join("; ");
                if total > SHOWN {
                    detail.push_str(&format!("; and {} more", total - SHOWN));
                }
                if let Some(error) = &unresolved_error {
                    detail.push_str(&format!("; other gateways did not resolve: {error:#}"));
                }
                return Err(anyhow::anyhow!(
                    "no configured gateway could be used ({total} skipped): {detail}"
                ));
            }
            if let Some(error) = unresolved_error {
                return Err(error.context("no configured gateway address could be resolved"));
            }
        }
        tracing::info!(
            "Node will be listening at {}:{} internal address",
            config.network_api.address,
            config.network_api.port
        );
        // After the gateway loop because it needs the resolved gateway
        // addresses. `build()` already migrated the common persisted case, so
        // this fires for a loopback set by flag or env, a non-default loopback
        // value, or one `build()` deliberately kept (a gateway, or a
        // `skip_load_from_network` node) that still lists a remote gateway.
        if loopback_listener_with_remote_gateways(config.network_api.address, &gateway_addrs) {
            tracing::warn!(
                network_address = %config.network_api.address,
                "network-address {} is a loopback address, so this node can only exchange \
                 packets with this machine and cannot reach its non-loopback gateways \
                 (#5798). Check the --network-address flag, the NETWORK_ADDRESS \
                 environment variable and config.toml; use :: (or 0.0.0.0 on an \
                 IPv4-only host) to listen on all interfaces.",
                config.network_api.address
            );
        }
        if let Some(own_addr) = &config.peer_id {
            tracing::info!("Node external address: {}", own_addr.socket_addr());
        }
        let connection_limit = config.connection_limit();
        connection_limit.log(config.is_gateway, config.memory_profile());
        let location = config
            .location
            .map(Location::try_from)
            .transpose()
            .map_err(|e| {
                anyhow::anyhow!(
                    "invalid configured node location {:?} (expected a finite value in [0.0, 1.0]): {e}",
                    config.location
                )
            })?;
        Ok(NodeConfig {
            should_connect: true,
            is_gateway: config.is_gateway,
            key_pair: config.transport_keypair().clone(),
            gateways,
            own_addr: config.peer_id.clone().map(|p| p.socket_addr()),
            telemetry_learned_addr: Default::default(),
            network_listener_ip: config.network_api.address,
            network_listener_port: config.network_api.port,
            location,
            config: Arc::new(config.clone()),
            max_hops_to_live: None,
            rnd_if_htl_above: None,
            max_number_conn: Some(connection_limit.max),
            min_number_conn: Some(config.network_api.min_connections),
            max_upstream_bandwidth: None,
            max_downstream_bandwidth: None,
            blocked_addresses: config.network_api.blocked_addresses.clone(),
            transient_budget: config.network_api.transient_budget,
            connect_backoff_base: None,
            gateway_version_probe_interval: None,
            transient_ttl: Duration::from_secs(config.network_api.transient_ttl_secs),
            relay_ready_connections: if config.network_api.skip_load_from_network {
                Some(0) // Local/test networks: disable relay gate
            } else {
                Some(3) // Production: require 3 relay-ready upstream peers
            },
            summary_first_put_floor_override: None,
            hash_first_summaries_floor_override: None,
            ack_version_floor_override: None,
            broadcast_target_list_floor_override: None,
            anti_entropy_digest_floor_override: None,
            hash_before_stream_floor_override: None,
            code_hash_first_floor_override: None,
            plumtree_floor_override: None,
            stream_delta_floor_override: None,
            delta_summary_digest_floor_override: None,
            advertised_version_override: None,
            quic_native_floor_override: None,
            native_connect_override: None,
            native_joiner_off: false,
            native_refuses_decisions: false,
            native_gateway_join_override: None,
            native_wire_pre_floor: false,
            quic_idle_timeout_override: None,
            advertise_seeded_hosts: false,
            hosting_time_source_override: None,
            update_rate_limit_time_source_override: None,
            tier0_count_cap_override: None,
        })
    }

    /// Every address `address` resolves to, in the order to try them; never
    /// empty. A gateway with both A and AAAA records is given both, because
    /// only dialling shows which family works for this node (#3666).
    pub(crate) async fn resolve_gateway_addrs(
        address: &Address,
    ) -> anyhow::Result<Vec<SocketAddr>> {
        let (hostname, port) = match address {
            // New form: host and port already separated. `port` is always
            // populated (defaulted to DEFAULT_GATEWAY_PORT at deserialize time).
            crate::config::Address::Host { host, port } => {
                let host_with_port = format!("{host}:{port}");
                if let Ok(addrs) = host_with_port.to_socket_addrs() {
                    let addrs = order_gateway_addrs(addrs);
                    if !addrs.is_empty() {
                        return Ok(addrs);
                    }
                }
                (Cow::Borrowed(host.as_str()), Some(*port))
            }
            crate::config::Address::Hostname(hostname) => {
                match hostname.rsplit_once(':') {
                    None => {
                        // No port found. Default to the gateway port (31337), NOT
                        // a random local port — we are addressing a gateway we need
                        // to reach (issue #1388).
                        let hostname_with_port =
                            format!("{}:{}", hostname, crate::config::DEFAULT_GATEWAY_PORT);

                        if let Ok(addrs) = hostname_with_port.to_socket_addrs() {
                            let addrs = order_gateway_addrs(addrs);
                            if !addrs.is_empty() {
                                return Ok(addrs);
                            }
                        }

                        (Cow::Borrowed(hostname.as_str()), None)
                    }
                    Some((host, port)) => match port.parse::<u16>() {
                        Ok(port) => {
                            if let Ok(addrs) = hostname.to_socket_addrs() {
                                let addrs = order_gateway_addrs(addrs);
                                if !addrs.is_empty() {
                                    return Ok(addrs);
                                }
                            }

                            (Cow::Borrowed(host), Some(port))
                        }
                        Err(_) => return Err(anyhow::anyhow!("Invalid port number: {port}")),
                    },
                }
            }
            Address::HostAddress(addr) => return Ok(vec![*addr]),
        };

        let resolver = hickory_resolver::TokioResolver::builder_tokio()?.build()?;

        // only issue one query with .
        let hostname = if hostname.ends_with('.') {
            hostname
        } else {
            Cow::Owned(format!("{hostname}."))
        };

        let ips = resolver.lookup_ip(hostname.as_ref()).await?;
        // No explicit port → default to the gateway port (31337), not a random
        // local port (issue #1388).
        let port = port.unwrap_or(crate::config::DEFAULT_GATEWAY_PORT);
        let addrs = order_gateway_addrs(ips.iter().map(|ip| SocketAddr::new(ip, port)));
        if addrs.is_empty() {
            anyhow::bail!("Fail to resolve IP address of {hostname}");
        }
        Ok(addrs)
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn is_gateway(&mut self) -> &mut Self {
        let was_server = self.config.memory_profile() == crate::config::MemoryProfile::Server;
        let prev_limit = self.config.connection_limit().max;
        self.is_gateway = true;
        // Keep the embedded Config in sync so downstream consumers (Ring,
        // OpManager, RuntimePool, QUIC settings/policy) resolve
        // MemoryProfile::Server for simulated gateways too.
        let cfg = Arc::make_mut(&mut self.config);
        cfg.is_gateway = true;
        if !was_server
            && cfg.module_cache_budget_bytes
                == crate::wasm_runtime::default_module_cache_budget_bytes_for_profile(
                    crate::config::MemoryProfile::Desktop,
                )
        {
            cfg.module_cache_budget_bytes =
                crate::wasm_runtime::default_module_cache_budget_bytes_for_profile(
                    crate::config::MemoryProfile::Server,
                );
        }
        if self.max_number_conn == Some(prev_limit) {
            self.max_number_conn = Some(self.config.connection_limit().max);
        }
        self
    }

    pub fn first_gateway(&mut self) {
        self.should_connect = false;
    }

    pub fn with_should_connect(&mut self, should_connect: bool) -> &mut Self {
        self.should_connect = should_connect;
        self
    }

    pub fn max_hops_to_live(&mut self, num_hops: usize) -> &mut Self {
        self.max_hops_to_live = Some(num_hops);
        self
    }

    pub fn rnd_if_htl_above(&mut self, num_hops: usize) -> &mut Self {
        self.rnd_if_htl_above = Some(num_hops);
        self
    }

    pub fn max_number_of_connections(&mut self, num: usize) -> &mut Self {
        self.max_number_conn = Some(num);
        self
    }

    pub fn min_number_of_connections(&mut self, num: usize) -> &mut Self {
        self.min_number_conn = Some(num);
        self
    }

    pub fn relay_ready_connections(&mut self, num: Option<usize>) -> &mut Self {
        self.relay_ready_connections = num;
        self
    }

    pub fn with_own_addr(&mut self, addr: SocketAddr) -> &mut Self {
        self.own_addr = Some(addr);
        self
    }

    pub fn with_location(&mut self, loc: Location) -> &mut Self {
        self.location = Some(loc);
        self
    }

    /// Connection info for an already existing peer. Required in case this is not a gateway node.
    pub fn add_gateway(&mut self, peer: InitPeerNode) -> &mut Self {
        self.gateways.push(peer);
        self
    }

    /// Builds a node using the default backend connection manager.
    pub async fn build<const CLIENTS: usize>(
        self,
        clients: [BoxedClient; CLIENTS],
    ) -> anyhow::Result<Node> {
        let (node, _flush_handle) = self.build_with_flush_handle(clients).await?;
        Ok(node)
    }

    /// Builds a node and returns flush handle for event aggregation (for testing).
    pub async fn build_with_flush_handle<const CLIENTS: usize>(
        mut self,
        clients: [BoxedClient; CLIENTS],
    ) -> anyhow::Result<(Node, crate::tracing::EventFlushHandle)> {
        let (event_register, flush_handle) = {
            use super::tracing::{DynamicRegister, TelemetryReporter};

            let mut registers: Vec<Box<dyn NetEventRegister>> = Vec::new();

            // The local append-only diagnostic log (`_EVENT_LOG`) is opt-in on
            // network nodes (#4968). Measured on a live 0.2.111 peer it cost
            // ~61 MiB/hour of appends and accounted for 95% of every fsync the
            // process issued, for a forensic record nothing currently harvests
            // (no `freenet service report` path reads it; `fdev verify-state`
            // reads the Local-mode `_EVENT_LOG_LOCAL`, which stays on by
            // default). This gate does NOT affect the `TelemetryReporter`
            // added below — that is a separate sink fed in-memory off the same
            // event stream, and it is what feeds telemetry.freenet.org.
            let flush_handle = if self.config.event_log_enabled() {
                let event_reg = EventRegister::new(self.config.event_log());
                let handle = event_reg.flush_handle();
                registers.push(Box::new(event_reg));
                handle
            } else {
                crate::tracing::EventFlushHandle::noop()
            };

            // Add OpenTelemetry register if feature enabled
            #[cfg(feature = "trace-ot")]
            {
                use super::tracing::OTEventRegister;
                registers.push(Box::new(OTEventRegister::new()));
            }

            // Add telemetry reporter if enabled in config. The local
            // peer id (public key + best-effort address, same
            // construction as the shadow-RTT events in `p2p_impl.rs`)
            // attributes transport-level events — transfer_failed,
            // transport_snapshot, timeout — which otherwise carry an
            // empty peer_id and cannot be correlated to a sender in
            // the collector (#4345 observability gap).
            if let Some(telemetry) =
                TelemetryReporter::new(&self.config.telemetry, self.local_peer_id())
            {
                registers.push(Box::new(telemetry));
            }

            // Independent of the TelemetryReporter above: a separate opt-in
            // (`otel-telemetry-enabled`), a separate endpoint, and a separate
            // collector. It is not a NetEventRegister — it installs a global
            // meter provider that instrumentation reaches via
            // `opentelemetry::global::meter`.
            // The transport keypair, NOT a `PeerId`: it yields both identity
            // resource attributes and, in `freenet` auth mode, the token
            // signing key. A PeerId renders as `{pub_key}@{addr}`, which would
            // put this node's socket address on every exported batch and
            // re-identify the node on every address change.
            crate::tracing::otel::init(&self.config.otel, &self.key_pair);

            (DynamicRegister::new(registers), flush_handle)
        };
        if self.is_gateway && !self.config.is_gateway {
            self.is_gateway();
        }
        let cfg = self.config.clone();
        let drain_timeout = std::time::Duration::from_secs(cfg.shutdown_drain_secs);
        let (node_inner, shutdown_tx) = NodeP2P::build::<NetworkContractHandler, CLIENTS, _>(
            self,
            clients,
            event_register,
            cfg,
        )
        .await?;
        let shutdown_handle = ShutdownHandle {
            tx: shutdown_tx,
            inflight_client_ops: node_inner.op_manager.inflight_client_ops_handle(),
            inflight_client_op_deadlines: node_inner
                .op_manager
                .inflight_client_op_deadlines_handle(),
            shutting_down: node_inner.op_manager.shutting_down_handle(),
            drain_timeout,
        };
        Ok((
            Node {
                inner: node_inner,
                shutdown_handle,
            },
            flush_handle,
        ))
    }

    pub fn get_own_addr(&self) -> Option<SocketAddr> {
        self.own_addr
    }

    /// Returns all specified gateways for this peer, one entry per address: a gateway with several
    /// addresses appears once for each, under the same key. Code that dials gateways picks one
    /// address of each with `GatewayDials::one_address_each`. Returns an error if the peer is not
    /// a gateway and no gateways are specified.
    fn get_gateways(&self) -> anyhow::Result<Vec<PeerKeyLocation>> {
        let gateways: Vec<PeerKeyLocation> =
            self.gateways.iter().flat_map(InitPeerNode::peers).collect();

        if !self.is_gateway && gateways.is_empty() {
            anyhow::bail!(
                "At least one remote gateway is required to join an existing network for non-gateway nodes."
            )
        } else {
            Ok(gateways)
        }
    }
}

/// The most addresses kept for one gateway. A gateway has one or two (IPv4 and
/// IPv6); the bound only stops a DNS answer from listing addresses to dial
/// without limit.
const MAX_GATEWAY_ADDRS: usize = 8;

/// The resolved addresses of one gateway in the order to try them: as the
/// resolver ordered them, but alternating between address families, since an
/// address that fails often fails with its whole family.
fn order_gateway_addrs(resolved: impl IntoIterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut unique: Vec<SocketAddr> = Vec::new();
    for addr in resolved {
        if !unique.contains(&addr) {
            unique.push(addr);
        }
    }
    let first_is_v4 = unique.first().is_some_and(SocketAddr::is_ipv4);
    let (first, second): (Vec<_>, Vec<_>) = unique
        .into_iter()
        .partition(|addr| addr.is_ipv4() == first_is_v4);
    let (mut first, mut second) = (first.into_iter(), second.into_iter());
    let mut ordered = Vec::new();
    loop {
        let pair = [first.next(), second.next()];
        if pair == [None, None] {
            break;
        }
        ordered.extend(pair.into_iter().flatten());
    }
    ordered.truncate(MAX_GATEWAY_ADDRS);
    ordered
}

/// Gateway node to use for joining the network.
#[derive(Clone, Serialize, Deserialize, Debug)]
pub struct InitPeerNode {
    peer_key_location: PeerKeyLocation,
    location: Location,
    /// The gateway index marks this gateway native (`GatewayConfig::native`).
    #[serde(default)]
    pub(crate) native: bool,
    /// The gateway's other addresses, tried in turn when the one in
    /// `peer_key_location` fails (#3666).
    #[serde(default)]
    other_addresses: Vec<SocketAddr>,
}

impl InitPeerNode {
    pub fn new(peer_key_location: PeerKeyLocation, location: Location) -> Self {
        Self {
            peer_key_location,
            location,
            native: false,
            other_addresses: Vec::new(),
        }
    }

    /// This gateway, also reachable at `addresses`.
    pub fn with_other_addresses(mut self, addresses: Vec<SocketAddr>) -> Self {
        self.other_addresses = addresses;
        self
    }

    /// The gateway once per address, first the one to try first.
    pub(crate) fn peers(&self) -> impl Iterator<Item = PeerKeyLocation> + '_ {
        let key = self.peer_key_location.pub_key();
        std::iter::once(self.peer_key_location.clone()).chain(
            self.other_addresses
                .iter()
                .map(move |addr| PeerKeyLocation::new(key.clone(), *addr)),
        )
    }

    /// This gateway, marked native or not (`GatewayConfig::native`).
    pub fn with_native(mut self, native: bool) -> Self {
        self.native = native;
        self
    }

    /// The gateway's addresses, if the index marks it native.
    pub(crate) fn native_addrs(&self) -> Vec<SocketAddr> {
        if !self.native {
            return Vec::new();
        }
        self.peers().filter_map(|gw| gw.socket_addr()).collect()
    }

    /// The gateway's key and advertised location.
    pub(crate) fn peer_key_location(&self) -> &PeerKeyLocation {
        &self.peer_key_location
    }
}

async fn report_result(
    tx: Option<Transaction>,
    op_result: Result<(), OpError>,
    op_manager: &OpManager,
    _event_listener: &mut dyn NetEventRegister,
) {
    // Add UPDATE-specific debug logging at the start
    if let Some(tx_id) = tx {
        if matches!(tx_id.transaction_type(), TransactionType::Update) {
            tracing::debug!("report_result called for UPDATE transaction {}", tx_id);
        }
    }

    match op_result {
        Ok(()) => {
            // No legacy `OpEnum` to report. Task-per-tx drivers publish
            // their own `HostResult` via `result_router_tx`, record
            // route events through `record_relay_route_event` /
            // `record_acceptor_outcome`, and handle dashboard
            // classification inline. Nothing remains for this branch
            // to do beyond the dispatch site's own logging.
            tracing::debug!(?tx, "Network message dispatch finished");
        }
        Err(err) => {
            // Mark operation as completed and notify waiting clients of the error
            if let Some(tx) = tx {
                // Sub-operations (e.g., Subscribe spawned by PUT) have no client
                // registered — sending errors for them would pollute the
                // SessionActor's pending_results cache.
                if !tx.is_sub_operation() {
                    let client_error = freenet_stdlib::client_api::ClientError::from(
                        freenet_stdlib::client_api::ErrorKind::OperationError {
                            cause: err.to_string().into(),
                        },
                    );
                    op_manager.send_client_result(tx, Err(client_error));
                }

                op_manager.completed(tx);
            }
            #[cfg(any(debug_assertions, test))]
            {
                use std::io::Write;
                #[cfg(debug_assertions)]
                let OpError::InvalidStateTransition { tx, state, trace } = err else {
                    tracing::error!("Finished transaction with error: {err}");
                    return;
                };
                #[cfg(not(debug_assertions))]
                let OpError::InvalidStateTransition { tx } = err else {
                    tracing::error!("Finished transaction with error: {err}");
                    return;
                };
                // todo: this can be improved once std::backtrace::Backtrace::frames is stabilized
                #[cfg(debug_assertions)]
                let trace = format!("{trace}");
                #[cfg(debug_assertions)]
                {
                    let mut tr_lines = trace.lines();
                    let trace = tr_lines
                        .nth(2)
                        .map(|second_trace| {
                            let second_trace_lines =
                                [second_trace, tr_lines.next().unwrap_or_default()];
                            second_trace_lines.join("\n")
                        })
                        .unwrap_or_default();
                    let peer = op_manager.ring.connection_manager.own_location();
                    let log = format!(
                        "Transaction ({tx} @ {peer}) error trace:\n {trace} \nstate:\n {state:?}\n"
                    );
                    std::io::stderr().write_all(log.as_bytes()).unwrap();
                }
                #[cfg(not(debug_assertions))]
                {
                    let peer = op_manager.ring.connection_manager.own_location();
                    let log = format!("Transaction ({tx} @ {peer}) error\n");
                    std::io::stderr().write_all(log.as_bytes()).unwrap();
                }
            }
            #[cfg(not(any(debug_assertions, test)))]
            {
                tracing::debug!("Finished transaction with error: {err}");
            }
        }
    }
}

/// Process a network message and deliver results to clients via the canonical
/// path: report_result → send_client_result → ResultRouter → SessionActor.
pub(crate) async fn process_message_decoupled<CB>(
    msg: NetMessage,
    source_addr: Option<std::net::SocketAddr>,
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    mut event_listener: Box<dyn NetEventRegister>,
    pending_op_result: Option<tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
) where
    CB: NetworkBridge + Clone + 'static,
{
    let tx = *msg.id();

    let op_result = handle_pure_network_message(
        msg,
        source_addr,
        op_manager.clone(),
        conn_manager,
        event_listener.as_mut(),
        pending_op_result,
    )
    .await;

    // Report result and deliver to clients via the single canonical path:
    // report_result → send_client_result → ResultRouter → SessionActor
    report_result(Some(tx), op_result, &op_manager, &mut *event_listener).await;
}

/// Pure network message handling (no client concerns)
#[allow(clippy::too_many_arguments)]
async fn handle_pure_network_message<CB>(
    msg: NetMessage,
    source_addr: Option<std::net::SocketAddr>,
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    event_listener: &mut dyn NetEventRegister,
    pending_op_result: Option<tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
) -> Result<(), crate::node::OpError>
where
    CB: NetworkBridge + Clone + 'static,
{
    match msg {
        NetMessage::V1(msg_v1) => {
            handle_pure_network_message_v1(
                msg_v1,
                source_addr,
                op_manager,
                conn_manager,
                event_listener,
                pending_op_result,
            )
            .await
        }
    }
}

/// Forward an inbound reply directly to the awaiting
/// [`OpCtx::send_and_await`][ocxawait] caller.
///
/// Returns `true` if a callback was registered (message forwarded or
/// dropped on a closed receiver — either way the caller must not fall
/// through to other handling). Returns `false` if no callback is
/// registered.
///
/// # Safety argument
///
/// `p2p_protoc::pending_op_results` is only populated via
/// `p2p_protoc::handle_op_execution`, driven by `op_execution_sender`.
/// The only way to obtain a clone of that sender is through
/// [`crate::node::OpManager::op_ctx`], whose round-trip method is
/// [`OpCtx::send_and_await`][ocxawait]. This is a **structural
/// invariant**: the sender field is `pub(crate)` and there is no other
/// `pub` accessor on `EventLoopNotificationsSender`.
///
/// [ocxawait]: crate::operations::OpCtx::send_and_await
///
/// # Channel safety
///
/// Uses `try_send` on the bounded reply channel created by the
/// `OpCtx::send_*` family. A `try_send` failure means the reply could not
/// be handed to the OpCtx driver and is dropped — which is benign and
/// expected, not an error. The two failure modes (surfaced in the logged
/// `err` field) are:
///
/// - `TrySendError::Closed`: the driver's receiver is gone because the
///   caller already finished, timed out, or was cancelled. The dominant
///   source is SUBSCRIBE renewals, whose ~25s outer cancel deadline fires
///   before the ~60s per-attempt peer wait (see issue #4350), so a peer's
///   reply routinely lands after the renewal task was dropped.
///   `send_fire_and_forget` / `send_local_loopback` (UPDATE,
///   originator-loopback PUT) also drop the receiver by design, so they
///   produce `Closed` here as normal operation.
/// - `TrySendError::Full`: the reply channel is at capacity. For a
///   capacity-1 caller (GET/PUT/SUBSCRIBE via `send_and_await`) that means a
///   duplicate reply arrived before the driver drained the first; for the
///   capacity-N CONNECT fan-in (`send_to_and_collect_replies`) it means a
///   burst of distinct replies exceeded the buffer — an expected overflow,
///   see `compute_reply_capacity` in `connect/op_ctx_task.rs`.
///
/// In every case the channel is intentionally lossy
/// (`.claude/rules/channel-safety.md`: drop when full rather than block) and
/// the operation makes progress without this reply, so the drop is logged at
/// `debug`, matching `.claude/rules/operations.md` ("WHEN a reply arrives
/// with no waiter → Benign → debug log"). Logging it at `error` produced a
/// steady stream of false-alarm errors on busy gateways (~30/hr on nova
/// after the v0.2.69 rollout, when ~745 hosted contracts re-subscribe at
/// once after a restart); `warn` is likewise wrong because the CONNECT
/// fan-in legitimately hits the full-channel case under load.
///
/// Either way the handler still makes progress and returns `true`.
fn try_forward_driver_reply(
    pending_op_result: Option<&tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
    reply: impl Into<crate::node::WaiterReply>,
    op_label: &'static str,
) -> bool {
    let reply = reply.into();
    let tx_id = reply.reply_tx();
    let Some(callback) = pending_op_result else {
        // Was silent at every level. Finding the clobber bug required patching
        // a node to see this branch at all, because "no waiter is registered"
        // is exactly the symptom a displaced waiter produces.
        tracing::debug!(
            ?tx_id,
            %op_label,
            "try_forward_driver_reply: no waiter registered for this tx; dropping the reply"
        );
        return false;
    };
    if let Err(err) = callback.try_send(reply) {
        // Benign, expected, and intentionally lossy (see `# Channel safety`):
        // the reply could not be delivered (receiver closed, or the channel
        // full for a CONNECT-style capacity-N fan-in) and the operation
        // proceeds without it. `err` distinguishes Closed vs Full.
        tracing::debug!(
            %err,
            ?tx_id,
            op = op_label,
            "Driver reply dropped (OpCtx receiver closed or reply channel full); operation proceeds without it"
        );
    }
    true
}

/// Fill in an acceptor's external address from `source_addr` when the
/// `ConnectMsg::Response` arrives with `acceptor.peer_addr = Unknown`.
///
/// An acceptor behind NAT does not know its own external address; the
/// inbound transport's `source_addr` is used to backstop the missing
/// value before the driver reads it. The driver itself does not see
/// `source_addr`, so the rewrite must happen at the dispatch site.
///
/// Non-`Response` variants and `Response` with an already-`Known`
/// acceptor address pass through unchanged.
fn fill_connect_response_acceptor_addr(
    op: connect::ConnectMsg,
    source_addr: Option<std::net::SocketAddr>,
) -> connect::ConnectMsg {
    #[allow(clippy::wildcard_enum_match_arm)]
    match op {
        connect::ConnectMsg::Response { id, mut payload } => {
            if payload.acceptor.peer_addr.is_unknown() {
                if let Some(addr) = source_addr {
                    payload.acceptor.peer_addr = crate::ring::PeerAddr::Known(addr);
                    tracing::debug!(
                        acceptor_pub_key = %payload.acceptor.pub_key(),
                        acceptor_addr = %addr,
                        "connect bypass: filled acceptor address from source_addr"
                    );
                } else {
                    tracing::warn!(
                        acceptor_pub_key = %payload.acceptor.pub_key(),
                        "connect bypass: response received without source_addr, cannot fill acceptor address"
                    );
                }
            }
            connect::ConnectMsg::Response { id, payload }
        }
        other => other,
    }
}

/// Pure network message processing for V1 messages (no client concerns)
#[allow(clippy::too_many_arguments, clippy::needless_return)]
async fn handle_pure_network_message_v1<CB>(
    msg: NetMessageV1,
    source_addr: Option<std::net::SocketAddr>,
    op_manager: Arc<OpManager>,
    conn_manager: CB,
    event_listener: &mut dyn NetEventRegister,
    pending_op_result: Option<tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
) -> Result<(), crate::node::OpError>
where
    CB: NetworkBridge + Clone + 'static,
{
    // Register network events (pure network concern)
    event_listener
        .register_events(NetEventLog::from_inbound_msg_v1(
            &msg,
            &op_manager,
            source_addr,
        ))
        .await;

    let tx = Some(*msg.id());
    tracing::debug!(?tx, "Processing pure network operation");

    match msg {
        NetMessageV1::Connect(ref op) => {
            // CONNECT reply forwarding: the joiner expects fan-in
            // (up to `target_connections` `Response`s over time).
            // The waiter (`OpCtx::send_and_collect_replies`) has a
            // multi-reply receiver, so this bypass forwards every
            // non-`Request` variant without short-circuiting after
            // the first hit.
            //
            // `Request` is NEVER forwarded here: it spawns a relay
            // driver via the dispatch gate below.
            if matches!(
                op,
                connect::ConnectMsg::Response { .. }
                    | connect::ConnectMsg::Rejected { .. }
                    | connect::ConnectMsg::ObservedAddress { .. }
                    | connect::ConnectMsg::ConnectFailed { .. }
            ) {
                if let connect::ConnectMsg::ConnectFailed {
                    id,
                    failed_acceptor_addr,
                } = op
                    && source_addr.is_some()
                    && source_addr == op_manager.relay_connect_upstream(id)
                    && let Some(driver) = pending_op_result.as_ref()
                {
                    let report = crate::node::WaiterReply::UpstreamConnectFailed {
                        failed_acceptor: *failed_acceptor_addr,
                    };
                    if let Err(err) = driver.try_send(report) {
                        tracing::debug!(
                            %err,
                            tx_id = %id,
                            "CONNECT relay: failed-acceptor report dropped (driver gone or channel full)"
                        );
                    }
                    return Ok(());
                }
                let forwarded_op = fill_connect_response_acceptor_addr(op.clone(), source_addr);
                if try_forward_driver_reply(
                    pending_op_result.as_ref(),
                    NetMessage::V1(NetMessageV1::Connect(forwarded_op)),
                    "connect",
                ) {
                    return Ok(());
                }
            }

            // Relay-CONNECT dispatch: fresh inbound `Request` with
            // a real upstream address and no running relay driver
            // spawns `start_relay_connect`. The driver owns the
            // entire transaction lifetime in task locals. The
            // `active_relay_connect_txs` check dedups against
            // GC-spawned retries and duplicate Requests.
            //
            // `source_addr.is_none()` (originator loopback) cannot
            // reach this branch — the reply bypass above handles
            // joiner-side replies first. Originator state lives in
            // `start_client_connect` task locals; there is no
            // joiner-side legacy state machine.
            if let connect::ConnectMsg::Request { id, payload } = op {
                if let Some(upstream_addr) = source_addr {
                    match op_manager.active_relay_connect_txs.get(id).map(|v| *v) {
                        None => {
                            if let Err(err) = connect::op_ctx_task::start_relay_connect(
                                op_manager.clone(),
                                *id,
                                payload.clone(),
                                upstream_addr,
                            )
                            .await
                            {
                                tracing::error!(
                                    tx = %id,
                                    %upstream_addr,
                                    error = %err,
                                    "CONNECT relay dispatch: start_relay_connect failed"
                                );
                            }
                        }
                        Some(active_upstream) if active_upstream == upstream_addr => {
                            tracing::debug!(
                                tx = %id,
                                %upstream_addr,
                                "CONNECT: duplicate Request from same upstream, relay driver already running"
                            );
                        }
                        Some(_active_upstream) => {
                            // Distinct upstream (DFS sibling branch or active cycle):
                            // the running driver serves `active_upstream` and will
                            // never reply to `upstream_addr`, so reject immediately
                            // instead of stalling the sibling until OPERATION_TTL (#6512).
                            tracing::debug!(
                                tx = %id,
                                %upstream_addr,
                                "CONNECT: Request from distinct upstream while relay driver active, rejecting"
                            );
                            let mut ctx = op_manager.op_ctx(*id);
                            if let Err(err) = ctx
                                .send_fire_and_forget(
                                    upstream_addr,
                                    NetMessage::V1(NetMessageV1::Connect(
                                        connect::ConnectMsg::Rejected {
                                            id: *id,
                                            desired_location: payload.desired_location,
                                        },
                                    )),
                                )
                                .await
                            {
                                tracing::debug!(
                                    tx = %id,
                                    %upstream_addr,
                                    error = %err,
                                    "CONNECT: failed to send Rejected to distinct upstream"
                                );
                            }
                        }
                    }
                } else {
                    tracing::debug!(
                        tx = %id,
                        "CONNECT: Request without source_addr ignored (no legacy joiner path)"
                    );
                }
            } else {
                tracing::debug!(
                    tx = %op.id(),
                    ?op,
                    "CONNECT: non-Request variant ignored \
                     (Response/Rejected/ObservedAddress/ConnectFailed already handled by bypass)"
                );
            }
            return Ok(());
        }
        NetMessageV1::Put(ref op) => {
            // Forward only **terminal** Response/ResponseStreaming/Error
            // messages to the originator's awaiting task via the
            // bypass. Non-terminal messages (Request,
            // RequestStreaming, ForwardingAck) must NOT be
            // forwarded: they would fill the capacity-1 reply
            // channel and cause `classify_reply` to fail.
            //
            // `Error` is terminal-by-construction (issue #4111): the
            // originator-loopback failure path emits it via
            // `send_local_loopback` so the originator's
            // `start_client_put` retry loop classifies the local
            // contract-side rejection as `Terminal(Err(cause))` once,
            // rather than burning the retry budget against a closed
            // per-attempt reply channel.
            if matches!(
                op,
                put::PutMsg::Response { .. }
                    | put::PutMsg::ResponseStreaming { .. }
                    | put::PutMsg::Error { .. }
                    | put::PutMsg::ProbeResponse { .. }
                    | put::PutMsg::NeedCode { .. }
            ) && try_forward_driver_reply(
                pending_op_result.as_ref(),
                NetMessage::V1(NetMessageV1::Put((*op).clone())),
                "put",
            ) {
                return Ok(());
            }

            // Phase 7 ban-list gate (inbound REQUEST variants only).
            // Responses to our OWN outbound requests pass through
            // above; here we drop new PUTs for banned contracts so
            // the contract can't get re-hosted while banned.
            #[allow(clippy::wildcard_enum_match_arm)]
            let banned_key = match op {
                put::PutMsg::Request { contract, .. } => Some(contract.key()),
                put::PutMsg::RequestStreaming { contract_key, .. } => Some(*contract_key),
                put::PutMsg::ProbeRequest { contract_key, .. } => Some(*contract_key),
                put::PutMsg::ProbeReconcile { key, .. } => Some(*key),
                put::PutMsg::RequestCodeHash { key, .. } => Some(*key),
                _ => None,
            };
            if let Some(key) = banned_key {
                if op_manager.ring.contract_ban_list.is_banned(key.id()) {
                    tracing::debug!(
                        tx = %op.id(),
                        %key,
                        phase = "put_banned_drop",
                        "PUT dispatch: dropping request for banned contract"
                    );
                    return Ok(());
                }
            }

            // Relay PUT dispatch. `start_relay_put` handles
            // non-streaming Request (with upgrade-on-forward to
            // streaming when payload > threshold);
            // `start_relay_put_streaming` handles direct
            // `RequestStreaming` inbound. `ForwardingAck` is a
            // no-op kept for backward compatibility.
            //
            // Originator loopback: `start_client_put`'s
            // `send_and_await(target=None)` arrives with
            // `source_addr=None`. Pass `originator_loopback` explicitly
            // alongside `upstream_addr = source_addr.or_else(|| own_addr)`
            // so the same driver handles both relay hops and originator
            // loopback without inferring loopback from `upstream_addr == own_addr`.
            let originator_loopback = source_addr.is_none();
            let effective_upstream =
                source_addr.or_else(|| op_manager.ring.connection_manager.get_own_addr());
            if let Some(upstream_addr) = effective_upstream {
                #[allow(clippy::wildcard_enum_match_arm)]
                match op {
                    put::PutMsg::Request {
                        id,
                        contract,
                        related_contracts,
                        value,
                        htl,
                        skip_list,
                    } => {
                        if let Err(err) = put::op_ctx_task::start_relay_put(
                            op_manager.clone(),
                            conn_manager.clone(),
                            *id,
                            contract.clone(),
                            related_contracts.clone(),
                            value.clone(),
                            *htl,
                            skip_list.clone(),
                            upstream_addr,
                            originator_loopback,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                contract = %contract.key(),
                                error = %err,
                                "PUT relay dispatch: start_relay_put failed"
                            );
                        }
                    }
                    put::PutMsg::RequestCodeHash {
                        id,
                        key,
                        params,
                        related_contracts,
                        value,
                        htl,
                        skip_list,
                    } if !originator_loopback => {
                        if let Err(err) = put::op_ctx_task::start_relay_put_code_hash(
                            op_manager.clone(),
                            conn_manager.clone(),
                            *id,
                            *key,
                            params.clone(),
                            related_contracts.clone(),
                            value.clone(),
                            *htl,
                            skip_list.clone(),
                            upstream_addr,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                contract = %key,
                                error = %err,
                                "PUT relay dispatch: start_relay_put_code_hash failed"
                            );
                        }
                    }
                    put::PutMsg::RequestStreaming {
                        id,
                        stream_id,
                        contract_key,
                        total_size,
                        htl,
                        skip_list,
                        subscribe,
                    } => {
                        if let Err(err) = put::op_ctx_task::start_relay_put_streaming(
                            op_manager.clone(),
                            conn_manager.clone(),
                            *id,
                            *stream_id,
                            *contract_key,
                            *total_size,
                            *htl,
                            skip_list.clone(),
                            *subscribe,
                            upstream_addr,
                            originator_loopback,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                contract = %contract_key,
                                error = %err,
                                "PUT relay dispatch: start_relay_put_streaming failed"
                            );
                        }
                    }
                    put::PutMsg::ProbeRequest {
                        id,
                        contract_key,
                        summary,
                        htl,
                        skip_list,
                    } => {
                        if let Err(err) = put::op_ctx_task::start_relay_probe(
                            op_manager.clone(),
                            *id,
                            *contract_key,
                            summary.clone(),
                            *htl,
                            skip_list.clone(),
                            upstream_addr,
                            originator_loopback,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                contract = %contract_key,
                                error = %err,
                                "PUT relay dispatch: start_relay_probe failed"
                            );
                        }
                    }
                    put::PutMsg::ProbeReconcile {
                        id,
                        key,
                        delta,
                        htl,
                        skip_list,
                    } => {
                        // A reconcile delivers a delta that is merged through
                        // `update_contract`, the same path an UPDATE takes, so it
                        // is charged to the UPDATE rate limiter
                        // (ANT-2026-0ILTPRIJ), in its own class: a separate stamp
                        // in the same (sender, contract) entry, at the request
                        // interval. Sharing the Request stamp would refuse a
                        // client's UPDATE that follows its PUT within the
                        // interval through the same first hop, and a refused
                        // `RequestUpdate` is lost until anti-entropy. A sender
                        // alternating opcodes gains at most one extra bounded
                        // budget. Only a remote sender is charged; `source_addr`
                        // is `None` for this node's own loopback.
                        //
                        // A refused reconcile is not repaired: it is best-effort
                        // by design (the originator holds the merged state and
                        // anti-entropy heals the receiver, see
                        // `drive_relay_probe_reconcile`), and the limiter records
                        // the refusal in its counters and its once-a-minute log.
                        if let Some(sender_addr) = source_addr {
                            let decision = op_manager.ring.update_rate_limiter.check_and_record(
                                sender_addr,
                                *key.id(),
                                crate::ring::update_rate_limit::UpdateClass::Reconcile,
                            );
                            if !decision.is_allowed() {
                                tracing::debug!(
                                    tx = %id,
                                    contract = %key,
                                    %sender_addr,
                                    ?decision,
                                    phase = "put_probe_reconcile_rate_limited",
                                    "PUT dispatch: ProbeReconcile refused by the UPDATE rate limiter"
                                );
                                return Ok(());
                            }
                        }
                        if let Err(err) = put::op_ctx_task::start_relay_probe_reconcile(
                            op_manager.clone(),
                            *id,
                            *key,
                            delta.clone(),
                            *htl,
                            skip_list.clone(),
                            upstream_addr,
                            originator_loopback,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                contract = %key,
                                error = %err,
                                "PUT relay dispatch: start_relay_probe_reconcile failed"
                            );
                        }
                    }
                    _ => {
                        tracing::debug!(
                            tx = %op.id(),
                            %op,
                            "PUT: non-dispatch variant ignored \
                             (Response/ResponseStreaming/Error/NeedCode/ProbeResponse \
                             already handled by bypass; ForwardingAck is no-op)"
                        );
                    }
                }
            } else {
                tracing::debug!(
                    tx = %op.id(),
                    %op,
                    "PUT: no own_addr available — pre-handshake \
                     message ignored"
                );
            }
            return Ok(());
        }
        NetMessageV1::Get(ref op) => {
            // Forward only **terminal** Response/ResponseStreaming
            // messages to the originator's awaiting task. Other
            // variants must NOT be forwarded — they would fill the
            // capacity-1 reply channel.
            if matches!(
                op,
                get::GetMsg::Response { .. }
                    | get::GetMsg::ResponseStreaming { .. }
                    | get::GetMsg::ResponseCodeHash { .. }
                    | get::GetMsg::ResponseCodeHashStreaming { .. }
                    | get::GetMsg::CodeResponse { .. }
                    | get::GetMsg::CodeResponseStreaming { .. }
            ) && try_forward_driver_reply(
                pending_op_result.as_ref(),
                // Names the peer: a GET may be waiting on two (hedging).
                WaiterReply::from_peer(
                    NetMessage::V1(NetMessageV1::Get((*op).clone())),
                    source_addr,
                ),
                "get",
            ) {
                return Ok(());
            }

            // Phase 7 ban-list gate (inbound REQUEST only). Responses
            // pass through above. We refuse to serve state for a
            // banned contract.
            if let get::GetMsg::Request { instance_id, .. } = op {
                if op_manager.ring.contract_ban_list.is_banned(instance_id) {
                    tracing::debug!(
                        tx = %op.id(),
                        %instance_id,
                        phase = "get_banned_drop",
                        "GET dispatch: dropping request for banned contract"
                    );
                    return Ok(());
                }
            }

            // Relay GET dispatch. Originator loopback
            // (`source_addr=None`) is passed explicitly rather than
            // inferred from `upstream_addr == own_addr`.
            let originator_loopback = source_addr.is_none();
            let effective_upstream =
                source_addr.or_else(|| op_manager.ring.connection_manager.get_own_addr());
            if let Some(upstream_addr) = effective_upstream {
                #[allow(clippy::wildcard_enum_match_arm)]
                match op {
                    get::GetMsg::Request {
                        id,
                        instance_id,
                        fetch_contract,
                        htl,
                        visited,
                        subscribe,
                    } => {
                        if let Err(err) = get::op_ctx_task::start_relay_get(
                            op_manager.clone(),
                            conn_manager.clone(),
                            *id,
                            *instance_id,
                            *htl,
                            upstream_addr,
                            originator_loopback,
                            visited.clone(),
                            *fetch_contract,
                            *subscribe,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %instance_id,
                                error = %err,
                                "GET relay dispatch: start_relay_get failed"
                            );
                        }
                    }
                    get::GetMsg::FetchCode { id, code_hash } if !originator_loopback => {
                        if let Err(err) = get::op_ctx_task::start_code_fetch_responder(
                            op_manager.clone(),
                            conn_manager.clone(),
                            *id,
                            *code_hash,
                            upstream_addr,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %code_hash,
                                error = %err,
                                "GET dispatch: start_code_fetch_responder failed"
                            );
                        }
                    }
                    _ => {
                        tracing::debug!(
                            tx = %op.id(),
                            %op,
                            "GET: non-dispatch variant ignored \
                             (Response/ResponseStreaming/ResponseCodeHash/\
                             ResponseCodeHashStreaming/CodeResponse/\
                             CodeResponseStreaming already handled by bypass; \
                             ForwardingAck is no-op; ResponseStreamingAck \
                             handled by stream layer)"
                        );
                    }
                }
            } else {
                tracing::debug!(
                    tx = %op.id(),
                    %op,
                    "GET: no own_addr available — pre-handshake \
                     message ignored"
                );
            }
            return Ok(());
        }
        NetMessageV1::Update(ref op) => {
            // UPDATE is fire-and-forget end-to-end — no upstream
            // reply to await. For relay hops
            // (`source_addr.is_some()`) dispatch the matching
            // driver and return. `source_addr.is_none()` would
            // mean an internal caller; there are none, so the else
            // branch logs and drops.
            if let Some(sender_addr) = source_addr {
                // Phase 2 front-line rate limit. Applied uniformly WITHIN
                // each `UpdateClass`, not across all six wire variants —
                // the pre-#5510 wording said the latter and is no longer
                // true. The anti-bypass property it protected survives:
                // the six broadcast opcodes share ONE budget and
                // the two `RequestUpdate*` opcodes share the other, so
                // switching opcode gains at most the broadcast class,
                // which is itself bounded and whose trade-off is written
                // out on `MIN_BROADCAST_INTERVAL`. What changed is that
                // charging co-host fan-out at the client-write cadence
                // was refusing honest traffic and diverging peers, not
                // throttling a flood. The check happens BEFORE the
                // dedup gate inside the relay drivers — that ordering
                // is what made the previous PR-MVP iteration race-
                // free per Codex review: rejected attempts never enter
                // the dedup set, so a legitimate retry of the same
                // tx is not silently dropped as a duplicate. See
                // `crate::ring::update_rate_limit` for design.
                let key = match op {
                    update::UpdateMsg::RequestUpdate { key, .. }
                    | update::UpdateMsg::BroadcastTo { key, .. }
                    | update::UpdateMsg::RequestUpdateStreaming { key, .. }
                    | update::UpdateMsg::BroadcastToStreaming { key, .. }
                    | update::UpdateMsg::BroadcastToV2 { key, .. }
                    | update::UpdateMsg::BroadcastToStreamingV2 { key, .. }
                    | update::UpdateMsg::OfferState { key, .. }
                    | update::UpdateMsg::OfferResponse { key, .. }
                    | update::UpdateMsg::BroadcastPrune { key, .. }
                    | update::UpdateMsg::BroadcastGraft { key, .. }
                    | update::UpdateMsg::BroadcastToDeltaStreaming { key, .. }
                    | update::UpdateMsg::BroadcastDeltaDigest { key, .. } => *key,
                };

                // Phase 7 ban-list gate. Runs BEFORE offer control handling and
                // the rate limiter so a banned contract's traffic doesn't even
                // touch offer admission or the per-(sender, contract) window.
                if op_manager.ring.contract_ban_list.is_banned(key.id()) {
                    tracing::debug!(
                        tx = %op.id(),
                        %key,
                        %sender_addr,
                        phase = "update_dispatch_banned_drop",
                        "UPDATE dispatch: dropping request for banned contract"
                    );
                    return Ok(());
                }

                // Hash-before-stream control variants (`OfferState` /
                // `OfferResponse`) are handled BEFORE the payload rate limiter
                // and `contract_merge_budget`:
                // - Charging `OfferState` to `UpdateClass::Broadcast` would
                //   stamp `(sender, key)` with the 20 ms `MIN_BROADCAST_INTERVAL`
                //   and cause the immediate follow-up `BroadcastToStreaming*` or
                //   downgraded inline `BroadcastTo*` on fast (<20 ms) links to
                //   self-throttle and emit spurious `ResyncRequest`s.
                // - `OfferResponse` performs no merge and is gated by O(1)
                //   membership in our bounded `StreamOfferRegistry` (checked
                //   before cloning); `OfferState` is gated by its own per-peer,
                //   global, per-(peer, contract) interval, reply-rate, and
                //   in-flight size guards inside `StreamOfferRegistry`.
                match op {
                    update::UpdateMsg::OfferState {
                        id,
                        key,
                        state_hash,
                        ..
                    } => {
                        update::stream_offer::handle_inbound_offer_state(
                            op_manager.clone(),
                            *id,
                            *key,
                            *state_hash,
                            sender_addr,
                        );
                        return Ok(());
                    }
                    update::UpdateMsg::OfferResponse { id, key, decision } => {
                        if !op_manager
                            .stream_offers
                            .resolve_ref(*id, sender_addr, *key, decision)
                        {
                            update::broadcast_tree::handle_inbound_lazy_offer_response(
                                op_manager.clone(),
                                *id,
                                *key,
                                sender_addr,
                                decision,
                            );
                        }
                        return Ok(());
                    }
                    update::UpdateMsg::BroadcastPrune { key, .. } => {
                        op_manager.broadcast_tree.handle_inbound_broadcast_prune(
                            &op_manager,
                            *key,
                            sender_addr,
                        );
                        return Ok(());
                    }
                    update::UpdateMsg::BroadcastGraft { key, .. } => {
                        op_manager.broadcast_tree.handle_inbound_broadcast_graft(
                            &op_manager,
                            *key,
                            sender_addr,
                        );
                        return Ok(());
                    }
                    update::UpdateMsg::RequestUpdate { .. }
                    | update::UpdateMsg::BroadcastTo { .. }
                    | update::UpdateMsg::RequestUpdateStreaming { .. }
                    | update::UpdateMsg::BroadcastToStreaming { .. }
                    | update::UpdateMsg::BroadcastToV2 { .. }
                    | update::UpdateMsg::BroadcastToStreamingV2 { .. }
                    | update::UpdateMsg::BroadcastToDeltaStreaming { .. }
                    | update::UpdateMsg::BroadcastDeltaDigest { .. } => {}
                }

                // Which budget this message is charged against (#5510).
                // Matched exhaustively, and the six broadcast opcodes map
                // to ONE class so switching between them gains nothing:
                // see `crate::ring::update_rate_limit::UpdateClass`. A new
                // UPDATE wire variant will fail to compile here, which is
                // the point: it must be classified deliberately rather
                // than fall into whichever class a catch-all named.
                // Pinned by `every_broadcast_opcode_is_charged_to_the_broadcast_class`.
                // That pin reads this match as text, strips whitespace, and
                // decides each opcode's class from the first `UpdateClass::`
                // token that FOLLOWS it — so do NOT write `UpdateClass::Request`
                // or `UpdateClass::Broadcast` in a comment inside this match. A
                // mention in a comment is indistinguishable from the arm body to
                // the pin and would silently mis-attribute the opcode above it.
                let update_class = match op {
                    update::UpdateMsg::RequestUpdate { .. }
                    | update::UpdateMsg::RequestUpdateStreaming { .. } => {
                        crate::ring::update_rate_limit::UpdateClass::Request
                    }
                    update::UpdateMsg::BroadcastTo { .. }
                    | update::UpdateMsg::BroadcastToV2 { .. }
                    | update::UpdateMsg::BroadcastToStreaming { .. }
                    | update::UpdateMsg::BroadcastToStreamingV2 { .. }
                    | update::UpdateMsg::BroadcastToDeltaStreaming { .. }
                    | update::UpdateMsg::BroadcastDeltaDigest { .. } => {
                        crate::ring::update_rate_limit::UpdateClass::Broadcast
                    }
                    update::UpdateMsg::OfferState { .. }
                    | update::UpdateMsg::OfferResponse { .. }
                    | update::UpdateMsg::BroadcastPrune { .. }
                    | update::UpdateMsg::BroadcastGraft { .. } => {
                        tracing::warn!(
                            tx = %op.id(),
                            %sender_addr,
                            "unexpected control message reached rate limiter; ignoring"
                        );
                        return Ok(());
                    }
                };

                let rate_decision = op_manager.ring.update_rate_limiter.check_and_record(
                    sender_addr,
                    *key.id(),
                    update_class,
                );
                if !rate_decision.is_allowed() {
                    use crate::ring::update_rate_limit::RateLimitDecision;
                    // Matched exhaustively on purpose: a new drop reason
                    // that fell into a catch-all would be logged at
                    // `debug!` and therefore be invisible in release
                    // builds, which is exactly how #4981 stayed hidden.
                    match rate_decision {
                        RateLimitDecision::CapacityExceeded => {
                            // `info!` because `debug!` is compiled out of release
                            // builds by `release_max_level_info`, which is how this
                            // path came to drop legitimate relayed UPDATEs with no
                            // greppable evidence on a production node (#4981).
                            // Since that fix the limiter evicts instead of refusing,
                            // so reaching here means the map was full AND every
                            // admission attempt lost its freed slot to a concurrent
                            // caller — rare, and worth seeing when it happens.
                            tracing::info!(
                                tx = %op.id(),
                                %key,
                                %sender_addr,
                                phase = "update_dispatch_capacity_dropped",
                                "UPDATE dispatch: dropped, rate-limiter map at capacity and \
                                 contended (see ring::update_rate_limit)"
                            );
                        }
                        RateLimitDecision::SenderNewPairBudget => {
                            // Deliberately NOT logged per drop: a sender
                            // over this budget is over it on every
                            // message, so a line here would be a steady
                            // stream. The limiter logs it once a minute
                            // with the sender, and the drop is counted in
                            // `new_pair_budget_rejected_total`.
                            tracing::debug!(
                                tx = %op.id(),
                                %key,
                                %sender_addr,
                                phase = "update_dispatch_fresh_id_dropped",
                                "UPDATE dispatch: dropped, sender over its new-pair budget"
                            );
                        }
                        RateLimitDecision::Rejected { .. } => {
                            // Per-drop detail stays at `debug!` (a rejected pair
                            // is rejected on every message, so a per-drop
                            // `info!` here would be the log flood it is meant
                            // to report). The RELEASE-VISIBLE signal is emitted
                            // by the limiter itself, throttled to one line per
                            // minute PER CLASS with the sender, the contract,
                            // the class and the running total — see
                            // `update_rate_limit::UpdateRateLimiter::log_rejected`.
                            // Before #5510 this drop had NO release-visible
                            // record at all: `release_max_level_info` compiles
                            // `debug!` out, so a field node dropped broadcasts
                            // with nothing to grep.
                            tracing::debug!(
                                tx = %op.id(),
                                %key,
                                %sender_addr,
                                ?rate_decision,
                                phase = "update_dispatch_rate_limited",
                                "UPDATE dispatch: rejected by per-(sender, contract) rate limit"
                            );

                            // #5510: a dropped BROADCAST needs a repair; a
                            // dropped REQUEST does not.
                            //
                            // For the five `BroadcastTo*` variants the sender
                            // has ALREADY cached its own summary as ours
                            // (`broadcast_queue.rs::record_delivery_to_interest`
                            // refreshes on a local enqueue, not on a receiver
                            // ack), and since #5464 every later delta is a true
                            // difference against that belief — so the entries in
                            // this dropped message are excluded from every
                            // subsequent broadcast and the two peers stay
                            // diverged. Nothing else heals it: the
                            // delta-apply-failure `ResyncRequest` needs an apply
                            // that FAILED, and nothing was applied here;
                            // anti-entropy is 300s at minimum and 40-75 min at
                            // field shared-set sizes (#5238/#5346). So route the
                            // drop into the same throttled repair the queue-full
                            // drop uses.
                            //
                            // `RequestUpdate*` is deliberately NOT repaired: it
                            // caches no summary of us, so a resync would correct
                            // nothing and would be pure amplification onto a node
                            // already refusing this sender's traffic. It is NOT
                            // retried either: UPDATE is fire-and-forget, so the
                            // write reaches the mesh only through the originator's
                            // own local apply and fan-out, or anti-entropy.
                            //
                            // The repair rides `NetMessageV1::InterestSync`, a
                            // different wire variant from `NetMessageV1::Update`,
                            // so neither the `ResyncRequest` nor the
                            // `ResyncResponse` it provokes is subject to THIS
                            // limiter. The repair cannot be silenced by the
                            // condition it repairs.
                            //
                            // TWO GATES, both required, and both learned the
                            // hard way in review:
                            //
                            // 1. This arm ONLY. The emit used to sit after the
                            //    match and therefore ran for EVERY non-allowed
                            //    decision. `SenderNewPairBudget` was the bad
                            //    one: that decision means a sender is churning
                            //    FRESH contract ids past its #4997 burst, so
                            //    every gate downstream is vacant by
                            //    construction — a fresh (contract, sender) key
                            //    means `begin_resync_request` grants, a fresh
                            //    contract means `resync_emit_limiter` grants —
                            //    and we would emit roughly one ResyncRequest per
                            //    refused message straight back at the flooder,
                            //    each one inviting a full-state ResyncResponse
                            //    that the correlation record authorizes into a
                            //    WASM merge. The #4997 budget exists precisely
                            //    so that traffic is FREE to refuse; a repair
                            //    hung off it hands the refusal a cost.
                            //
                            // 2. We must actually HOLD the contract. `key` is
                            //    attacker-supplied and nothing above this point
                            //    checks it. The queue-full call sites in
                            //    `op_ctx_task` are reached only AFTER
                            //    `update_contract` returned `ContractQueueFull`,
                            //    which proves the executor holds it; this arm
                            //    proves nothing. Without the gate an attacker
                            //    picks unlimited fresh keys and each one is a
                            //    fresh (contract, sender) throttle entry and a
                            //    fresh emit-limiter bucket, so the per-key
                            //    bounds never bind.
                            //
                            //    `should_summarize_or_broadcast` is
                            //    `(is_hosting_contract || contract_in_use) &&
                            //    contract_state_present` (#4610). It is
                            //    SYNCHRONOUS — no store await on a refusal path
                            //    — and strictly stronger than the state-presence
                            //    check the `ResyncRequest` HANDLER uses on the
                            //    responder side, because it also requires that
                            //    something here actually wants the contract.
                            //    There is nothing to repair for a contract we do
                            //    not hold: the sender's cached summary of us for
                            //    it is meaningless to us.
                            //
                            //    This does NOT contradict the argument against
                            //    keying the BUDGET on interest relationship. That
                            //    would be self-granting, because receiving a
                            //    broadcast is itself what registers the sender as
                            //    interested. Hosting is different: an attacker
                            //    cannot make this node hold a contract by sending
                            //    it a `BroadcastTo`.
                            //
                            // KNOWN LIMITATION, deliberate and pre-existing:
                            // this `ResyncRequest` is indistinguishable at the
                            // SENDER from evidence that a delta we sent it
                            // FAILED TO APPLY. Its handler passes every inbound
                            // request to `delta_incompat.note_resync_request`,
                            // which counts a strike whenever it delivered a
                            // delta to us for this contract inside
                            // `DELTA_ATTRIBUTION_WINDOW` (60s) — which is
                            // exactly the case here, since the dropped
                            // broadcast IS that delta. Three such strikes from
                            // >= 2 distinct peers reach `INCOMPAT_TRIP_THRESHOLD`
                            // and force a perfectly delta-capable contract into
                            // full-state-only fan-out for `DELTA_INCOMPAT_TTL`
                            // (10 min). Wire-ambiguous resync arms stay capped
                            // at `DELTA_INCOMPAT_TTL` and never escalate along
                            // `DELTA_INCOMPAT_TTL_LADDER` (which is restricted
                            // to locally-verified delta-apply rejections).
                            //
                            // The pre-existing queue-full repair (#4857) has
                            // the identical attribution, so this is not a new
                            // defect, and it self-heals on the 10 min TTL. Fixing it
                            // needs a reason on the wire, which means a
                            // version-gated APPEND of a new variant (never a
                            // field added to an existing one — see the repo's
                            // wire-append lesson), and that is out of scope
                            // here. Tracked separately; do NOT "fix" this by
                            // changing the wire format in a bugfix PR.
                            if update_class
                                == crate::ring::update_rate_limit::UpdateClass::Broadcast
                                // Gate B. NOTE on non-redb builds:
                                // `contract_state_present` returns true
                                // unconditionally there, so this degrades to
                                // `is_hosting || in_use`. That arm is
                                // unreachable in any build that COMPILES — the
                                // crate has no working SQLite-only feature
                                // combination (see the TODO(#4869) in this
                                // file's tests; ci.yml always passes `redb`).
                                // If that ever changes, switch this to the
                                // backend-aware `contract_state_present_async`
                                // rather than leaving the weaker gate in place.
                                && op_manager.ring.should_summarize_or_broadcast(&key)
                            {
                                update::op_ctx_task::send_dropped_broadcast_resync_request(
                                    &op_manager,
                                    key,
                                    sender_addr,
                                    *op.id(),
                                    update::op_ctx_task::DroppedBroadcastReason::RateLimited,
                                )
                                .await;
                            }
                        }
                        RateLimitDecision::Allowed => {
                            // Unreachable: this whole block is inside
                            // `!rate_decision.is_allowed()`. Kept as its own arm
                            // rather than folded into another so the match stays
                            // exhaustive with NO catch-all — a new decision
                            // variant must be classified deliberately, including
                            // deciding whether it deserves a repair, instead of
                            // inheriting one silently (#4981/#5510).
                        }
                    }
                    return Ok(());
                }

                // Per-contract merge budget (#6190), summed over all senders.
                // The per-pair limiter above bounds each neighbour; this bounds
                // the contract, which is what a merge that never settles needs:
                // every neighbour's broadcast is another state change, so the
                // per-pair bound multiplies by the neighbour count.
                //
                // BROADCASTS ONLY. A routed `RequestUpdate*` is a client write
                // whose originator has already reported success (UPDATE is
                // fire-and-forget), so a drop here would silently lose it; it is
                // bounded per neighbour by the request interval above and does
                // not drive a merge loop.
                //
                // The check spends nothing and never creates an entry: the
                // broadcast drivers charge a token only when a merge changed the
                // state, so a contract this node never merges is always admitted
                // and attacker-chosen keys cost nothing. Local client UPDATEs
                // never reach this arm. See `crate::ring::contract_merge_budget`.
                if update_class == crate::ring::update_rate_limit::UpdateClass::Broadcast
                    && !op_manager
                        .ring
                        .contract_merge_budget
                        .admit(*key.id())
                        .is_allowed()
                {
                    tracing::debug!(
                        tx = %op.id(),
                        %key,
                        %sender_addr,
                        phase = "update_dispatch_merge_budget_dropped",
                        "UPDATE dispatch: broadcast dropped, contract over this node's merge budget"
                    );
                    // The sender has already cached its summary as ours, for the
                    // reason written out on the `Rejected` arm above, so the drop
                    // needs the same repair, behind the same Gate B: only for a
                    // contract this node holds.
                    if op_manager.ring.should_summarize_or_broadcast(&key) {
                        update::op_ctx_task::send_dropped_broadcast_resync_request(
                            &op_manager,
                            key,
                            sender_addr,
                            *op.id(),
                            update::op_ctx_task::DroppedBroadcastReason::MergeBudget,
                        )
                        .await;
                    }
                    return Ok(());
                }

                #[allow(clippy::wildcard_enum_match_arm)]
                match op {
                    update::UpdateMsg::RequestUpdate {
                        id,
                        key,
                        related_contracts,
                        value,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_request_update(
                            op_manager.clone(),
                            *id,
                            *key,
                            related_contracts.clone(),
                            value.clone(),
                            sender_addr,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_request_update failed"
                            );
                        }
                        return Ok(());
                    }
                    // The legacy variant carries no target list, so the
                    // relayer suppresses nothing and behaves exactly as it does
                    // today. `CoveredPeers::empty()` is that "nobody is
                    // covered" statement, not a missing value.
                    update::UpdateMsg::BroadcastTo {
                        id,
                        key,
                        payload,
                        sender_summary_bytes,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_broadcast_to(
                            op_manager.clone(),
                            *id,
                            *key,
                            payload.clone(),
                            sender_summary_bytes.clone().into(),
                            sender_addr,
                            crate::ring::broadcast_coverage::CoveredPeers::empty(),
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_broadcast_to failed"
                            );
                        }
                        return Ok(());
                    }
                    // Streaming relay UPDATE: claim stream → assemble
                    // → apply → BroadcastStateChange fans out.
                    update::UpdateMsg::RequestUpdateStreaming {
                        id,
                        key,
                        stream_id,
                        total_size,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_request_update_streaming(
                            op_manager.clone(),
                            *id,
                            *key,
                            *stream_id,
                            *total_size,
                            sender_addr,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_request_update_streaming failed"
                            );
                        }
                        return Ok(());
                    }
                    update::UpdateMsg::BroadcastToStreaming {
                        id,
                        key,
                        stream_id,
                        total_size,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_broadcast_to_streaming(
                            op_manager.clone(),
                            *id,
                            *key,
                            *stream_id,
                            *total_size,
                            sender_addr,
                            crate::ring::broadcast_coverage::CoveredPeers::empty(),
                            false,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_broadcast_to_streaming failed"
                            );
                        }
                        return Ok(());
                    }
                    // #5147. These three arms are the ONLY places a target list
                    // is honored, and that is the security rule rather than an
                    // implementation detail: the list is trusted solely because
                    // it arrived on the message that delivered the payload, so
                    // its author is attesting to sends it actually made. A
                    // relayer therefore cannot fabricate an "everyone is
                    // covered" list to suppress third-party fan-out, because
                    // there is no other message type that carries one. Do NOT
                    // add a `covered` field to a non-payload-bearing variant.
                    update::UpdateMsg::BroadcastToV2 {
                        id,
                        key,
                        payload,
                        sender_summary_bytes,
                        covered,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_broadcast_to(
                            op_manager.clone(),
                            *id,
                            *key,
                            payload.clone(),
                            sender_summary_bytes.clone().into(),
                            sender_addr,
                            covered.clone(),
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_broadcast_to (v2) failed"
                            );
                        }
                        return Ok(());
                    }
                    // `BroadcastToV2` with the sender's summary named by digest.
                    update::UpdateMsg::BroadcastDeltaDigest {
                        id,
                        key,
                        delta,
                        sender_summary_digest,
                        covered,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_broadcast_to(
                            op_manager.clone(),
                            *id,
                            *key,
                            crate::message::DeltaOrFullState::Delta(delta.clone()),
                            update::SenderSummary::Digest(*sender_summary_digest),
                            sender_addr,
                            covered.clone(),
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_broadcast_to (digest) failed"
                            );
                        }
                        return Ok(());
                    }
                    update::UpdateMsg::BroadcastToStreamingV2 {
                        id,
                        key,
                        stream_id,
                        total_size,
                        covered,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_broadcast_to_streaming(
                            op_manager.clone(),
                            *id,
                            *key,
                            *stream_id,
                            *total_size,
                            sender_addr,
                            covered.clone(),
                            false,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_broadcast_to_streaming (v2) failed"
                            );
                        }
                        return Ok(());
                    }
                    update::UpdateMsg::BroadcastToDeltaStreaming {
                        id,
                        key,
                        stream_id,
                        total_size,
                        covered,
                    } => {
                        if let Err(err) = update::op_ctx_task::start_relay_broadcast_to_streaming(
                            op_manager.clone(),
                            *id,
                            *key,
                            *stream_id,
                            *total_size,
                            sender_addr,
                            covered.clone(),
                            true,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %key,
                                error = %err,
                                "UPDATE relay dispatch: start_relay_broadcast_to_streaming (delta) failed"
                            );
                        }
                        return Ok(());
                    }
                    update::UpdateMsg::OfferState { .. }
                    | update::UpdateMsg::OfferResponse { .. }
                    | update::UpdateMsg::BroadcastPrune { .. }
                    | update::UpdateMsg::BroadcastGraft { .. } => {
                        tracing::warn!(
                            tx = %op.id(),
                            %sender_addr,
                            "unexpected control message reached relay dispatch; ignoring"
                        );
                        return Ok(());
                    }
                }
            } else {
                tracing::debug!(
                    tx = %op.id(),
                    %op,
                    "UPDATE: internal-source variant ignored"
                );
            }
            return Ok(());
        }
        NetMessageV1::Subscribe(ref op) => {
            // Forward only **terminal** Response messages to the
            // originator's awaiting task. Other variants must NOT
            // be forwarded — they would fill the capacity-1 reply
            // channel.
            if matches!(op, subscribe::SubscribeMsg::Response { .. })
                && try_forward_driver_reply(
                    pending_op_result.as_ref(),
                    NetMessage::V1(NetMessageV1::Subscribe((*op).clone())),
                    "subscribe",
                )
            {
                return Ok(());
            }

            // Relay SUBSCRIBE dispatch. Originator loopback
            // (`source_addr=None`) is passed explicitly rather than
            // inferred from `upstream_addr == own_addr`.
            let originator_loopback = source_addr.is_none();
            let effective_upstream =
                source_addr.or_else(|| op_manager.ring.connection_manager.get_own_addr());
            if let Some(upstream_addr) = effective_upstream {
                #[allow(clippy::wildcard_enum_match_arm)]
                match op {
                    subscribe::SubscribeMsg::Request {
                        id,
                        instance_id,
                        htl,
                        visited,
                        is_renewal,
                    } => {
                        // Phase 7 ban-list gate. Drop SUBSCRIBE for
                        // banned contracts before reaching the driver
                        // so we don't register interest in something
                        // we have already decided to reject.
                        if op_manager.ring.contract_ban_list.is_banned(instance_id) {
                            tracing::debug!(
                                tx = %id,
                                %instance_id,
                                %upstream_addr,
                                phase = "subscribe_dispatch_banned_drop",
                                "SUBSCRIBE dispatch: dropping request for banned contract"
                            );
                            return Ok(());
                        }

                        if let Err(err) = subscribe::op_ctx_task::start_relay_subscribe(
                            op_manager.clone(),
                            *id,
                            *instance_id,
                            *htl,
                            visited.clone(),
                            *is_renewal,
                            upstream_addr,
                            originator_loopback,
                        )
                        .await
                        {
                            tracing::error!(
                                tx = %id,
                                %instance_id,
                                error = %err,
                                "SUBSCRIBE relay dispatch: start_relay_subscribe failed"
                            );
                        }
                    }
                    subscribe::SubscribeMsg::Unsubscribe { id, instance_id } => {
                        subscribe::handle_unsubscribe_inbound(
                            &op_manager,
                            *id,
                            *instance_id,
                            source_addr,
                        )
                        .await;
                    }
                    _ => {
                        // Response handled by bypass above;
                        // ForwardingAck is a wire-only telemetry
                        // hook (#3570) with no state mutation.
                        tracing::debug!(
                            tx = %op.id(),
                            ?op,
                            "SUBSCRIBE: non-dispatch variant ignored \
                             (Response already handled by bypass; \
                             ForwardingAck is no-op)"
                        );
                    }
                }
            } else {
                tracing::debug!(
                    tx = %op.id(),
                    ?op,
                    "SUBSCRIBE: no own_addr available — pre-handshake \
                     message ignored"
                );
            }
            return Ok(());
        }
        // Non-transactional message types: process once and return immediately.
        // These must NOT fall through to the post-loop "Dropping message" warning,
        // which is only meant for operation retry exhaustion.
        NetMessageV1::NeighborHosting { ref message } => {
            let Some(source) = source_addr else {
                tracing::warn!(
                    "Received NeighborHosting message without source address (pure network)"
                );
                return Ok(());
            };
            tracing::debug!(
                from = %source,
                "Processing NeighborHosting message (pure network)"
            );

            // Note: In the simplified architecture (2026-01 refactor), we no longer
            // attempt to establish subscriptions based on HostingAnnounce messages.
            // Update propagation uses the neighbor hosting manager directly, and subscriptions
            // are lease-based with automatic expiry.

            // Resolve source SocketAddr to TransportPublicKey for neighbor hosting
            let source_pub_key = op_manager
                .ring
                .connection_manager
                .get_peer_by_addr(source)
                .map(|pkl| pkl.pub_key().clone());
            let Some(source_pub_key) = source_pub_key else {
                tracing::debug!(
                    %source,
                    "NeighborHosting: could not resolve source addr to pub_key, skipping"
                );
                return Ok(());
            };
            // `source_pub_key` was resolved above, but this task runs
            // concurrently with the event loop's disconnect handling and
            // applying a large message takes a while. Ring membership is
            // therefore re-checked AFTER the message is applied (see
            // `handle_message_unless_disconnected`); otherwise a peer that
            // drops its connection in between leaves a neighbor-hosting entry
            // behind that nothing ever removes.
            let Some(result) = op_manager
                .neighbor_hosting
                .handle_message_unless_disconnected(
                    &source_pub_key,
                    message.clone(),
                    op_manager.interest_manager.now().into_std(),
                    || {
                        op_manager
                            .ring
                            .connection_manager
                            .get_peer_by_pub_key(&source_pub_key)
                            .is_some()
                    },
                )
            else {
                tracing::debug!(
                    %source,
                    peer = %source_pub_key,
                    "NeighborHosting: sender left the ring while its message was applied, discarded"
                );
                // Reconcile tracked Plumtree contracts in case `handle_message_at`
                // removed a contract from `neighbor_hosting` right before
                // `on_ring_connection_lost` captured `contracts_for_peer`.
                op_manager
                    .broadcast_tree
                    .on_peer_disconnected_reconcile_tracked(&op_manager, &source_pub_key);
                return Ok(());
            };
            // Keep Plumtree's lazy-peer delta synchronized with the exact
            // deduplicated additions/retractions applied to NeighborView.
            if !result.newly_added.is_empty() || !result.actually_removed.is_empty() {
                op_manager.broadcast_tree.on_peer_hosting_changes(
                    &op_manager,
                    &source_pub_key,
                    &result.newly_added,
                    &result.actually_removed,
                );
            }
            if let Some(response) = result.response {
                // Send response back to sender
                let response_msg =
                    NetMessage::V1(NetMessageV1::NeighborHosting { message: response });
                if let Err(err) = conn_manager.send(source, response_msg).await {
                    tracing::error!(%err, %source, "Failed to send NeighborHosting response");
                }
            }
            // Proactive state sync: broadcast our state for shared contracts
            // so the neighbor gets current state if they're stale after restart.
            // Only sync contracts we're actively interested in (receiving updates
            // or have downstream subscribers) — skip cached-only contracts.
            //
            // The ids are already distinct (`handle_message` de-duplicates), and
            // the number of state FETCHES per message is capped at
            // `MAX_STALE_SYNCS_PER_SUMMARIES`, the same budget the `Summaries`
            // path uses (ANT-2026-27GZI7ZB: a repeated id used to cost one
            // full-state fetch and one sync per copy). The budget is charged at
            // the `get_contract_state_by_id` call, not at the emit: the fetch
            // and the `flush_pending_broadcast_on_interest` after it are the
            // work being bounded, and they also run for ids that then fail the
            // post-fetch check or return no state. Ids skipped before the fetch
            // (banned, or neither served nor owing a broadcast) are free.
            // Overflow is not dropped: InterestSync revisits every shared
            // contract within 2*ceil(shared/64)-1 rounds of its 5-minute
            // heartbeat (about 75 minutes for 500 shared contracts). When over
            // the budget the start is rotated at random so the same prefix does
            // not consume it every time.
            let mut overlapping_contracts = result.overlapping_contracts;
            let overlap_budget = stale_sync_emit_budget(overlapping_contracts.len());
            if overlapping_contracts.len() > overlap_budget {
                let start = crate::config::GlobalRng::random_range(0..overlapping_contracts.len());
                overlapping_contracts.rotate_left(start);
            }
            let mut overlap_fetched = 0usize;
            for instance_id in overlapping_contracts {
                if overlap_fetched >= overlap_budget {
                    // Telemetry only: may overstate when the remaining
                    // unvisited ids would all have been skipped for free.
                    op_manager
                        .neighbor_hosting
                        .note_sync_budget_hit(&source_pub_key, overlap_budget);
                    break;
                }
                // Phase 7 egress gate. If we've banned the contract,
                // don't proactively push its state to a sibling peer
                // via the overlap-sync path — that would undermine
                // the wire-boundary drop the ban list is supposed to
                // provide.
                if op_manager.ring.contract_ban_list.is_banned(&instance_id) {
                    tracing::debug!(
                        %instance_id,
                        peer = %source_pub_key,
                        phase = "neighbor_hosting_banned_skip",
                        "skipping proximity sync for banned contract"
                    );
                    continue;
                }
                // Skip the per-contract state fetch — a `GetQuery` that opens
                // the `fetch_contract` span on the single-threaded
                // contract-handling loop — for contracts we neither actively
                // serve nor owe a deferred broadcast. A node carrying phantom
                // interest (e.g. the #4404 placement migration left hundreds
                // of not-held contracts) otherwise fetched state for EVERY
                // overlapping contract on EVERY inbound NeighborHosting
                // announce, only to discard it at the
                // `is_receiving_updates() || has_downstream_subscribers()`
                // gate below. That fetch-then-discard was the residual #4473
                // `fetch_contract` churn on technic (the fetch-path sibling of
                // the #4475 / #4482 summarize gates).
                //
                // The gate reuses the existing discard predicate
                // (`is_receiving_updates || has_downstream_subscribers`), so it
                // changes nothing for served contracts, and adds a
                // `pending_broadcasts` clause so the #4359 fresh-PUT flush at
                // the matching arm still runs for any contract that owes one.
                // Skipping is safe for the flush because a deferred broadcast
                // is only ever stashed for a contract THIS node stored and
                // tried to fan out (broadcast give-up). That includes a remote
                // peer's PUT stored under every-hop hosting, not only
                // contracts this node originated, so the guard here is the
                // `pending_broadcasts` clause above: any contract that owes a
                // flush passes the gate, and every contract the gate skips has
                // no pending entry. The predicates take a
                // synthetic key with a zero code hash: `ContractKey` equality
                // and hashing are instance-only (freenet-stdlib `key.rs`), so
                // the hosting / subscription maps resolve correctly from the
                // instance id alone — `get_contract_state_by_id` is the only
                // path that recovers the full key here, and that is exactly the
                // round-trip we are avoiding.
                let probe_key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
                    instance_id,
                    freenet_stdlib::prelude::CodeHash::new([0u8; 32]),
                );
                if !op_manager.ring.is_receiving_updates(&probe_key)
                    && !op_manager.ring.has_downstream_subscribers(&probe_key)
                    && !op_manager.pending_broadcasts.contains(&instance_id)
                {
                    continue;
                }
                overlap_fetched += 1;
                if let Some((key, state)) =
                    get_contract_state_by_id(&op_manager, &instance_id).await
                {
                    // #4359 (MUST-FIX 1, Source 1 / proximity): this neighbor
                    // just announced it hosts a contract we also host, so it is
                    // now a `neighbors_with_contract` broadcast target. If a
                    // fresh-contract PUT gave up with no targets and is stashed,
                    // flush it here — this is the proximity first-viable-target
                    // signal, distinct from the interest-registration flush sites
                    // (`register_peer_interest`; the Source-2 live fan-out arm
                    // itself was removed in #4642 step 9). Must run BEFORE the
                    // receiving-updates/downstream
                    // gate below, which `continue`s for exactly the
                    // locally-hosted-only fresh-PUT case this fix targets.
                    op_manager.flush_pending_broadcast_on_interest(&key).await;

                    if !op_manager.ring.is_receiving_updates(&key)
                        && !op_manager.ring.has_downstream_subscribers(&key)
                    {
                        continue;
                    }
                    tracing::debug!(
                        contract = %key,
                        peer = %source_pub_key,
                        "Proximity cache overlap — syncing state to neighbor"
                    );
                    // Non-blocking emit: SyncStateToPeer is best-effort
                    // gossip — if dropped, the next interest-sync round
                    // or a subsequent summary mismatch will catch it. A
                    // blocking 30 s `.await` here would itself stack on
                    // the same notification channel that the executor's
                    // try_notify path is trying to keep responsive
                    // (#4145 / #4234).
                    //
                    // Targeted heal: `stale_peer_sync_event` builds a
                    // `SyncStateToPeer` aimed at exactly `source` (the one
                    // neighbor whose proximity announcement overlaps our
                    // hosting), NEVER a `BroadcastStateChange` that would fan
                    // the state out to ALL subscribers. Routing through the
                    // shared builder keeps this second emit site pinned by
                    // `proximity_overlap_emit_site_uses_targeted_builder`
                    // (#3791/#3796) — the exact fan-out regression class.
                    if let Err(e) =
                        op_manager.try_notify_node_event(stale_peer_sync_event(key, state, source))
                    {
                        // Best-effort by design (see comment above);
                        // log at debug to keep the caller layer in
                        // step with the helper-internal downgrade
                        // (#4238).
                        tracing::debug!(
                            contract = %instance_id,
                            error = %e,
                            "Failed to emit SyncStateToPeer for proximity sync (best-effort)"
                        );
                    }
                }
            }
            return Ok(());
        }
        NetMessageV1::InterestSync { message } => {
            let Some(source) = source_addr else {
                tracing::warn!("Received InterestSync message without source address");
                return Ok(());
            };
            tracing::debug!(
                from = %source,
                "Processing InterestSync message"
            );

            // Handle interest synchronization for delta-based updates
            if let Some(response) =
                receive_interest_sync_message(&op_manager, source, message).await
            {
                let response_msg = NetMessage::V1(NetMessageV1::InterestSync { message: response });
                if let Err(err) = conn_manager.send(source, response_msg).await {
                    tracing::error!(%err, %source, "Failed to send InterestSync response");
                }
            }
            return Ok(());
        }
        NetMessageV1::ReadyState { ready } => {
            let Some(source) = source_addr else {
                tracing::warn!("Received ReadyState message without source address");
                return Ok(());
            };
            if ready {
                op_manager.ring.connection_manager.mark_peer_ready(source);
            } else {
                op_manager
                    .ring
                    .connection_manager
                    .mark_peer_not_ready(source);
            }
            tracing::debug!(
                from = %source,
                ready,
                "Processed ReadyState from peer"
            );
            return Ok(());
        }
        NetMessageV1::SubscribeHint(hint) => {
            // Wire variant retained for mixed-version bincode compatibility;
            // SubscribeHint placement migration was permanently retired (#6636).
            tracing::debug!(
                key = %hint.key,
                ?source_addr,
                "Ignoring inbound SubscribeHint (placement migration retired)"
            );
            return Ok(());
        }
        NetMessageV1::Aborted(tx) => {
            // Drivers own their own cancellation; `Aborted` senders are
            // drivers themselves and the bypass handles in-driver delivery.
            tracing::debug!(
                %tx,
                tx_type = ?tx.transaction_type(),
                "Received Aborted message — driver owns cancellation, ignoring"
            );
            Ok(())
        }
    }
}

/// Maximum number of stale-contract `SyncStateToPeer` events emitted per
/// `Summaries` message handled (#3798 Gap 1, anti-amplification hardening).
///
/// A single peer whose summary diverges on N contracts would otherwise trigger
/// N `SyncStateToPeer` emissions in one `handle_interest_sync_message` call —
/// still targeted at one peer (O(1) peer, unlike `BroadcastStateChange`), but
/// an unbounded burst per message. Capping the per-message burst keeps the
/// notification channel responsive under a divergent (or crafted) summary.
///
/// Eventual consistency is preserved without a backlog queue: staleness is
/// re-derived every heartbeat cycle from the durable summary comparison in the
/// `Summaries` arm below (driven by the 5-minute interest heartbeat in
/// `ring::Ring::interest_heartbeat`, expiry-swept every 60 s by
/// `InterestManager::sweep_expired_interests`). Any contract over the cap this
/// cycle is re-detected and synced on a later cycle.
///
/// Starvation avoidance: when the stale set exceeds the cap, the emission loop
/// starts at a random offset and wraps (see the `rotate_left` in
/// `emit_stale_peer_syncs`, the helper both the `Summaries` and
/// `SummaryDigests` arms share), so the cap window slides across the whole
/// cycles instead of always re-processing the same prefix. Without this, a
/// contract stuck in the leading `cap` positions — e.g. one whose
/// `SyncStateToPeer` is dropped on a full channel, lost in transit, or not
/// applied by the peer — would re-consume the budget every cycle and
/// permanently starve every contract past the cap. Random rotation makes each
/// over-cap contract eligible with independent probability each cycle, so its
/// expected wait is bounded regardless of whether the rest of the set
/// converges.
///
/// Value chosen to match the per-message burst-control family of existing
/// caps (`MAX_BROADCAST_RETRIES = 3`, `MAX_BROADCAST_STREAK_ENTRIES = 256`,
/// `MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT = 512`): 32 bounds the burst well
/// below those while staying comfortably above the typical handful of stale
/// contracts a healthy peer reports in one summary exchange.
const MAX_STALE_SYNCS_PER_SUMMARIES: usize = 32;

/// The per-message budget of stale-contract `SyncStateToPeer` emissions
/// (#3798 Gap 1): `min(stale_contracts_len, MAX_STALE_SYNCS_PER_SUMMARIES)`.
///
/// Returns the maximum number of events the `Summaries` handler may emit this
/// call. The caller increments an `emitted` counter only for contracts it
/// actually emits for (banned / no-local-state contracts are skipped without
/// consuming the budget) and stops once `emitted` reaches this value, so the
/// number of `SyncStateToPeer` events is hard-bounded by
/// [`MAX_STALE_SYNCS_PER_SUMMARIES`] regardless of `stale_contracts_len`.
fn stale_sync_emit_budget(stale_contracts_len: usize) -> usize {
    stale_contracts_len.min(MAX_STALE_SYNCS_PER_SUMMARIES)
}

/// Per-message cap on how many DISTINCT contract hashes a `SummaryRequest`
/// may name (#4965).
///
/// # Scope, after #5238
///
/// This constant used to govern the `SummaryDigests` window and the
/// `SummaryRequest` answer as well. It no longer does: the WORK bound on both
/// moved to [`MAX_SUMMARY_COMPARISONS_PER_MESSAGE`], which is two orders of
/// magnitude smaller, because the reasoning recorded below — that per-entry
/// work is a cheap DashMap get — was wrong about the receive side, and being
/// wrong about it in exactly this way is what produced the #5238 storm.
///
/// What is left here is the INPUT filter on `SummaryRequest`'s hash list, where
/// the constant is still doing its original job: stopping a peer naming an
/// arbitrarily long list. The two are now independently tunable, which the
/// paragraph at the end of this comment used to say they were not.
///
/// A digest entry costs the SENDER ~20 bytes and can cost the RECEIVER a
/// `summary_if_hosted_or_in_use` round trip, which is an amplification ratio
/// the full-bytes `Summaries` never had: there, an entry cost the sender a
/// whole `StateSummary`. The cap restores a bound. It is per-message and per
/// DISTINCT hash: a peer repeating one hash is deduplicated before any work,
/// so repetition buys nothing.
///
/// Over-cap hashes are not dropped permanently — the interest heartbeat
/// re-advertises them, though since #5238 that takes `ceil(n / 64)` rounds
/// rather than the next one. The starvation argument
/// [`MAX_STALE_SYNCS_PER_SUMMARIES`] makes still applies wherever a cap binds
/// on this path: `get_matching_contracts` sorts by contract id, so a fixed
/// prefix would starve the tail forever, and every capped site here rotates.
///
/// # Why 4096, measured rather than guessed
///
/// This constant was 256, chosen on the assumption that "a healthy pair shares
/// a handful of contracts". **Production telemetry says otherwise.**
/// `hosting_contract_count` over 16,578 samples from the deployed collector:
///
/// | p50 | p75 | p90 | p95 | p99 | max |
/// |-----|-----|-----|-----|-----|-----|
/// | 417 | 698 | 825 | 976 | 2463 | 2814 |
///
/// **73% of samples exceed 256.** A median peer hosts 417 contracts, so the
/// old value would have bound on the common case, not the abuse case.
///
/// The reason this was not obvious from the bandwidth data — and the reason
/// the byte metrics everyone had been staring at could not have revealed it —
/// is that **entry count is decoupled from message size**:
/// `summary_if_hosted_or_in_use` returns `None` for any contract the responder
/// does not host-or-serve, and a `None` entry costs ~5 bytes on the wire. A
/// pair sharing 400 contracts of which the responder hosts a handful produces
/// a CHEAP 400-entry message. Byte size bounds nothing here.
///
/// 4096 clears the observed maximum (2814) with headroom. The counter that
/// measures this directly per message, `summaries_entries` (#5061), ships in
/// this same release and is the ongoing field validation.
///
/// # What the cap is, and is not
///
/// It is a **backstop, not the operative bound**, and the argument for that
/// used to run: `lookup_by_hash` can only resolve contracts WE already track,
/// so a peer cannot make us summarize something we do not have, and what the
/// cap really bounds is a per-entry DashMap-get loop — cheap, so a generous
/// value costs nothing.
///
/// **The last step of that is what #5238 disproved.** "A peer cannot make us
/// summarize something we do not have" bounds WHICH contracts, not HOW MANY,
/// and on a peer hosting 933 contracts the honest heartbeat is itself hundreds
/// of entries. The per-entry work is a contract-handler round trip that
/// re-enters WASM on a cache miss, not a DashMap get. Left in place because it
/// is the reasoning error, and a future editor is better served by seeing it
/// than by seeing a corrected version that looks like nobody ever got it wrong.
///
/// Its one remaining use is the `SummaryRequest` input slice, and there the
/// original reasoning does hold: a long hash list really is only a
/// `get_matching_contracts` filter, and the summarize loop that follows it is
/// separately bounded by [`MAX_SUMMARY_COMPARISONS_PER_MESSAGE`].
const MAX_SUMMARY_HASHES_PER_MESSAGE: usize = 4096;

/// Per-`Summaries`-message cap on semantic-staleness probes — the WASM
/// `get_state_delta` calls the `Summaries` handler issues to decide, for a
/// byte-differing summary, whether a peer is genuinely stale (#4857 secondary
/// finding). Mirrors the sibling per-message WASM-fan-out caps
/// (`MAX_STALE_SYNCS_PER_SUMMARIES = 32` here, `MAX_DELTA_COMPUTATIONS_PER_FANOUT`
/// in the broadcast path) and the code-style rule that per-recipient WASM work
/// MUST be bounded: without it a peer that sends crafted/novel summary bytes for
/// every hosted contract would force unbounded `get_state_delta` execution on
/// the serial contract-handling loop. 32 matches the burst-control family and
/// sits far above the handful of genuinely-diverged contracts a healthy peer
/// reports per exchange.
const MAX_STALENESS_PROBES_PER_SUMMARIES: usize = 32;

/// What to do about one byte-differing contract when deciding staleness in the
/// `Summaries` handler, given the cheap in-memory cache lookup and how many
/// probes this message has already spent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StalenessProbeAction {
    /// The shared delta cache already answered — use this verdict, no WASM,
    /// no budget consumed. Cache hits are free, so they never count against
    /// the probe budget (a healthy peer with a warm cache is fully evaluated).
    UseCached(bool),
    /// Cache miss with budget remaining — run the WASM `get_state_delta` probe
    /// and count it against the per-message budget.
    RunProbe,
    /// Cache miss with the probe budget exhausted for this message — do NOT
    /// probe; fall back to the conservative byte comparison (differing bytes =>
    /// stale => heal, itself capped downstream by [`MAX_STALE_SYNCS_PER_SUMMARIES`]).
    /// The contract is re-evaluated on the next heartbeat once the cache warms.
    BudgetExhaustedFallBack,
}

/// Decide how to resolve staleness for one byte-differing contract, bounding the
/// number of WASM probes per `Summaries` message to
/// [`MAX_STALENESS_PROBES_PER_SUMMARIES`]. Only cache MISSES (which require WASM)
/// consume the budget; cache hits are free and always answered. Pure so the cap
/// is unit-testable (see `staleness_probe_cap`).
fn plan_staleness_probe(cached: Option<bool>, probes_used: usize) -> StalenessProbeAction {
    match cached {
        Some(has_change) => StalenessProbeAction::UseCached(has_change),
        None if probes_used < MAX_STALENESS_PROBES_PER_SUMMARIES => StalenessProbeAction::RunProbe,
        None => StalenessProbeAction::BudgetExhaustedFallBack,
    }
}

/// Per-contract disposition in the stale-sync emission loop, used to model the
/// loop's cap accounting in a unit test without constructing an `OpManager`.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StaleSyncDisposition {
    /// Contract is not banned and has local state — emits a `SyncStateToPeer`
    /// (and so consumes one unit of the emit budget).
    Emit,
    /// Contract is banned — skipped without emitting or consuming the budget.
    Banned,
    /// No local state available — skipped without emitting or consuming the
    /// budget.
    NoState,
}

/// Pure model of the stale-sync emission loop's cap accounting (#3798 Gap 1).
///
/// Mirrors the `for contract in stale_contracts` loop in the `Summaries` arm of
/// [`handle_interest_sync_message`]: break once `emitted` reaches the budget;
/// `Banned` / `NoState` contracts are skipped without consuming the budget;
/// every `Emit` before the budget is exhausted counts. Returns the number of
/// `SyncStateToPeer` events the real loop would emit for the given sequence.
///
/// Kept in lockstep with the production loop by the
/// `stale_sync_loop_uses_emit_budget_pin` source-scrape test, which asserts the
/// loop still applies this budget-and-break structure.
#[cfg(test)]
fn count_stale_syncs_emitted(dispositions: &[StaleSyncDisposition]) -> usize {
    let budget = stale_sync_emit_budget(dispositions.len());
    let mut emitted = 0usize;
    for d in dispositions {
        if emitted >= budget {
            break;
        }
        if *d == StaleSyncDisposition::Emit {
            emitted += 1;
        }
    }
    emitted
}

/// Pure model of which original stale-contract indices the capped loop emits
/// for, given the random rotation start used in the `Summaries` arm (#3798
/// Gap 1 starvation avoidance).
///
/// Mirrors `stale_contracts.rotate_left(start)` followed by the capped
/// emit loop where every contract is emittable (the all-`Emit` case, which is
/// the worst case for starvation): after rotation, loop position `p` holds
/// original index `(start + p) % total`, and the loop emits the first `budget`
/// positions. Returns the set of original indices that would be emitted this
/// cycle. Used to prove that, across rotation starts, the cap window covers the
/// whole stale set (no index is permanently unreachable).
#[cfg(test)]
fn emitted_indices_for_rotation(total: usize, start: usize) -> Vec<usize> {
    let budget = stale_sync_emit_budget(total);
    (0..budget).map(|p| (start + p) % total).collect()
}

/// Build the `NodeEvent` that heals a single peer by sending it our local
/// state for one contract.
///
/// Two production emit sites route through this builder:
///
/// 1. The summary-mismatch heal in `handle_interest_sync_message`'s
///    `Summaries` arm — `target` is the peer that reported the stale summary.
/// 2. The proximity-cache overlap path in `handle_connect_msg` — `target` is
///    the neighbor whose interest announcement just overlapped a contract we
///    also host.
///
/// This MUST be a `SyncStateToPeer` — a **targeted** send to exactly the one
/// peer (`target`) — and MUST NOT be a `BroadcastStateChange`, which fans the
/// state out to *all* subscribers of the contract. Both sites are the same
/// fan-out regression class (#3791/#3796): a single overlap/mismatch must cost
/// O(1) peer transmissions, not O(subscribers).
///
/// # Why this is its own function (regression guard for #3791 / #3796)
///
/// A six-week-old regression (#3791) had the summary-mismatch handler emit
/// `BroadcastStateChange` here. A misleading comment claimed it "sends state
/// only to peers with stale summaries", but the production dispatch
/// (`handle_broadcast_state_change` → `get_broadcast_targets_update`) fanned out
/// to every subscriber (~28 peers), turning one mismatch into O(N × fan-out)
/// transmissions and producing 19:1–163:1 upload/download ratios in production.
///
/// The original regression test only covered `InterestManager` data logic and
/// would have stayed green if the `node.rs` dispatch were reverted. Isolating
/// the dispatch *decision* (which `NodeEvent` variant, aimed at which peer) in
/// this pure function lets `stale_peer_sync_event_is_targeted_not_broadcast`
/// pin it directly: reverting to a `BroadcastStateChange` here fails that test.
///
/// See `.claude/rules/operations.md` (Event emission review) and
/// `docs/architecture/event-dispatch.md` for the targeted-vs-fan-out
/// distinction.
fn stale_peer_sync_event(
    key: freenet_stdlib::prelude::ContractKey,
    new_state: freenet_stdlib::prelude::WrappedState,
    target: std::net::SocketAddr,
) -> crate::message::NodeEvent {
    crate::message::NodeEvent::SyncStateToPeer {
        key,
        new_state,
        target,
    }
}

/// What a peer's advertised summary digest tells us about that contract.
///
/// Pure classification of one [`crate::message::SummaryDigestEntry`] against
/// OUR OWN summary, factored out so the one comparison the whole hash-first
/// exchange rests on is unit-testable without a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DigestVerdict {
    /// The peer's digest equals a digest of our own summary, so we know their
    /// summary bytes without them sending any: they are ours.
    ///
    /// This is the 98.1% case (#4965) and the entire point of the exchange.
    Agree,
    /// The peer reported no summary at all (`summary_digest: None`) — they are
    /// interested but hold no state. Identical in meaning to a
    /// `SummaryEntry { summary_bytes: None }`, and handled identically: clear
    /// our cached summary for them, no heal (there is no divergence to heal
    /// when one side has nothing).
    PeerHasNoState,
    /// We cannot settle this entry from the digest alone and must ask for the
    /// bytes. Either the digests differ (real divergence, or a
    /// non-deterministically-serialized summary), or the peer has a summary
    /// and we do not — in which case we still need their bytes to seed the
    /// peer-summary cache (#4952) and keep them off the full-state broadcast
    /// path.
    NeedBytes,
}

/// Classify one advertised digest against our own summary.
///
/// Both inputs come from FACT, never belief: `our_summary` is this node's
/// actual state summary (`summary_if_hosted_or_in_use`), and `their_digest` is
/// what the peer computed from its actual state. The cached
/// `PeerInterest.summary` — our *belief* about the peer — is deliberately not
/// consulted, because every failure anti-entropy exists to repair is precisely
/// that belief being wrong.
fn classify_summary_digest(
    our_summary: Option<&freenet_stdlib::prelude::StateSummary<'static>>,
    their_digest: Option<&crate::ring::interest::SummaryDigest>,
) -> DigestVerdict {
    match (our_summary, their_digest) {
        (_, None) => DigestVerdict::PeerHasNoState,
        (None, Some(_)) => DigestVerdict::NeedBytes,
        (Some(ours), Some(theirs)) => {
            if crate::ring::interest::summary_digest(ours.as_ref()) == *theirs {
                DigestVerdict::Agree
            } else {
                DigestVerdict::NeedBytes
            }
        }
    }
}

/// Choose the wire form for a `Summaries` reply aimed at `target`: the
/// hash-first [`InterestMessage::SummaryDigests`] when the peer is new enough
/// to decode it, otherwise the full-bytes [`InterestMessage::Summaries`].
///
/// The digest form is derived from the very `SummaryEntry` values we would
/// otherwise have sent, so the two forms cannot describe different state: the
/// digest is a pure function of the exact bytes the fallback carries.
///
/// Fail-closed on an unknown peer version (see
/// [`crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION`]): the fallback is what
/// every peer does today, so the cost of guessing wrong is bandwidth, never
/// convergence.
///
/// # Only the REPLY legs use this (#4965 review §2)
///
/// `ChangeInterestsReply` routes through here. `InterestsReply` no longer
/// does: #5155 needs the form BEFORE it builds entries, so that it can bound
/// what the full-bytes fallback carries, and it calls [`summary_reply_form`]
/// and [`summaries_reply_in_form`] separately rather than reading the gate
/// twice. The encoding decision is identical; only the point at which it is
/// taken moved.
///
/// The heading said "MULTI-ENTRY reply legs" until 2026-08-12; corrected per
/// #5153 review F1, because **`ChangeInterestsReply` is single-entry** (one
/// contract per `broadcast_change_interests` gossip; measured mean 1.000
/// entries/msg, `max_entries` 1, over 418,476 messages on 1,284 peers). Only
/// `InterestsReply` is genuinely multi-entry. The distinction is load-bearing
/// for the R4b agreement-rate instrument, which cannot read the emitter tag and
/// so uses message length as its proxy: `ChangeInterestsReply` is that proxy's
/// largest contaminant, and calling it multi-entry is what made the proxy look
/// clean. See `network_bridge::outbound_message_mix`.
///
/// `Notification` and `Rejection` are also single-entry, but call
/// [`full_summaries_message`] directly and ship full bytes this release — which
/// is why a single-entry observation on the DIGEST leg cannot be a notification
/// today.
///
/// The reason is evidential, not technical: the 98.1% agreement rate that
/// justifies hash-first was measured on a heartbeat-dominated population, and
/// the state-change-driven legs are the population least likely to agree
/// (their receivers may not have applied the update yet). A mismatch turns 1
/// message into 3 for the same bytes, which is the wrong direction on the
/// #4861 messages/s axis. Extend to those legs once the agreement counters
/// give a field reading.
pub(crate) fn summaries_reply_for_peer(
    op_manager: &OpManager,
    target: std::net::SocketAddr,
    entries: Vec<crate::message::SummaryEntry>,
    emitter: crate::message::SummariesEmitter,
) -> crate::message::InterestMessage {
    summaries_reply_in_form(summary_reply_form(op_manager, target), entries, emitter)
}

/// Maximum number of entries in one full-bytes summary fallback reply (#5155).
///
/// The fallback carries every shared contract's summary in a single message.
/// At the measured 265.91 shared contracts and 16,675 B per summary that is a
/// multi-megabyte message every 5 minutes, and the largest single message
/// observed in the field was 1.26 MB. Bounding it is what stops one peer we
/// cannot negotiate digests with from costing more than every peer we can.
///
/// 64 comes from tying the fallback's cost to the digest message it stands in
/// for: a digest reply over the same set is 265.91 x 21 B ~= 5.6 KB, and a
/// full-bytes entry averages 143 B, so ~39 entries is break-even. 64 spends
/// about 9.2 KB for a shorter rotation.
///
/// # This is the SECONDARY bound, and on a real fallback link it is inert
///
/// 143 B/entry is the interests_reply average across the whole fleet, which is
/// dominated by 21-byte digest entries and by entries for contracts the sender
/// does not host (those carry no summary at all). It does not describe the
/// population that takes this path. A peer whose shared set is mostly hosted
/// River rooms carries ~16.7 KB per entry, so
/// [`MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY`] binds after the first hosted
/// contract and this cap is never reached.
///
/// The entry cap is therefore best read as the guard for the OPPOSITE
/// extreme — a wide set of contracts we do not host, where each entry costs
/// almost nothing and the byte budget would never bind — not as the number
/// that governs how fast the rotation turns. Quote the byte budget for that.
const MAX_FALLBACK_SUMMARIES_PER_REPLY: usize = 64;

/// Byte budget for one full-bytes summary fallback reply (#5155).
///
/// [`MAX_FALLBACK_SUMMARIES_PER_REPLY`] on its own does NOT bound the message.
/// An entry carries a whole summary and summaries are not uniform: a contract
/// we do not host contributes no summary bytes at all, while a River room
/// contributes ~16.7 KB. The 143 B/entry that the entry cap is derived from is
/// a fleet AVERAGE, so it describes the typical mix rather than the worst case,
/// and 64 heavy entries is ~1.07 MB — the message class this change exists to
/// remove, reproduced under a cap that looks like it forbids it.
///
/// 9 KiB is the same break-even target expressed in the unit that actually
/// bounds the wire (64 x 143 B ~= 9.2 KB). On a typical mix it never binds and
/// the entry cap governs; it binds exactly where the entry cap would have
/// failed.
///
/// The budget is checked BEFORE adding each entry and never blocks the first
/// one, so a reply is at most `budget + one summary` and a contract whose
/// summary alone exceeds the budget still gets sent rather than stalling the
/// rotation forever. That trade is deliberate: a single oversized summary is
/// bounded by the contract, an unbounded reply is not.
///
/// # What this actually costs, in rounds
///
/// Because the budget usually binds before the entry cap, the cycle length is
/// governed by BYTES, not by entry count:
///
/// ```text
/// rounds per cycle ~= total summary bytes for the shared set / 9 KiB
/// ```
///
/// For the heaviest links this change targets — the reconstructed ~1.16 MB
/// reply behind the 1.26 MB largest message observed in the field — that is
/// ~130 rounds at a 5-minute heartbeat, so **on the order of ten hours** to
/// come back round, not the ~25 minutes a naive `ceil(266 / 64)` reading
/// suggests. Worst case, a set where every summary exceeds the whole budget,
/// it degenerates to one contract per round.
///
/// That is the real, stated cost of this bound. It is defensible because this
/// is the backstop layer and not the delivery path — the event-driven paths
/// (push-on-update, request-full-state-when-too-far-behind, resend-on-failed-
/// patch) are untouched and still bound detection for any contract anybody
/// touches — but it must not be quoted as minutes. The alternative on those
/// same links is a multi-megabyte message every 5 minutes; there is no setting
/// of this constant that is both cheap and fast, which is the argument for
/// repairing the version gate (#5156 / #5161) rather than tuning here.
///
/// # Before retuning either constant, get the field reading
///
/// Everything above is a MODEL, derived from fleet averages. That is how the
/// entry cap came to be sized off a mean of 143 B/entry when the population it
/// governs is nothing like the mean — the error survived review of the
/// arithmetic because no counter contradicted it. **#5168** adds
/// entries-per-reply and bytes-per-reply on this path. Do not move either
/// constant on the strength of another average; read the distribution.
///
/// Those counters are also the cleanest read on #5161: as gateway links learn
/// peer versions and stop taking this path at all, they should fall toward
/// zero.
const MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY: usize = 9 * 1024;

/// Maximum number of contract summaries one periodic `Interests` reply computes
/// on the hash-first DIGEST path (#5238).
///
/// #5155 bounded the full-bytes fallback and deliberately left this path alone,
/// on the reasoning that digests are cheap to SEND. They are — 21 bytes each.
/// But an entry of either form costs one `summary_if_hosted_or_in_use` call to
/// PRODUCE, and that call is a contract-handler round trip that re-enters WASM
/// whenever the memoised state-hash misses. Bounding bytes never bounded that,
/// so once digest-capability became the common case (#5066 merged 2026-07-31,
/// floor 0.2.116) the periodic heartbeat was left looping over the WHOLE shared
/// interest set, on every message, in both directions.
///
/// That produced the third `summarize_contract_state` storm in the family
/// (#4473 -> #4610 -> #5238): a real NATed peer hosting 933 contracts over 18
/// connections sustained ~54 calls/sec against the 30/sec per-callsite log
/// limiter, resuming within seconds of every restart. It is NOT a
/// phantom-hosting recurrence — every call in that loop is a correctly-gated
/// summarize of a genuinely hosted contract (`should_summarize_or_broadcast`
/// holds), and the `Contract state not found in store` WARN that was #4610's
/// signature does not appear. The defect is that nothing bounded HOW MANY.
///
/// # Where 64 comes from
///
/// The cost bounded here is CPU, so it is sized against a CPU budget rather
/// than a message size. Per heartbeat and per peer we pay two summarize-heavy
/// legs: the reply we build here, and the peer's reply that we compare against
/// our own state in the `SummaryDigests` arm (bounded by
/// [`MAX_SUMMARY_COMPARISONS_PER_MESSAGE`]). So
///
/// ```text
/// summarize calls/sec ~= 2 x cap x connected_peers / INTEREST_HEARTBEAT_INTERVAL
/// ```
///
/// At 64 and the observed 18 connections that is ~7.7/sec — about a quarter of
/// the 30/sec per-callsite limiter these storms are measured against, and an
/// ~7x reduction from the measured 54/sec. It is also the same number as
/// [`MAX_FALLBACK_SUMMARIES_PER_REPLY`], which restores the property #5155's
/// split lost: one periodic reply costs the same whichever wire form it takes.
///
/// # What it costs in convergence
///
/// A stable shared set of `n` contracts is covered in `ceil(n / 64)` heartbeats
/// (the window rotates and wraps — see `rotation_window_indices`). At the
/// ~450-contract shared sets implied by the field measurement that is 8 rounds,
/// or **~40 minutes** for the anti-entropy backstop to come back round to a
/// given contract, against 5 minutes before. Two reasons that is affordable,
/// and one caveat:
///
/// - This is the BACKSTOP layer, not the delivery path. A committed update goes
///   to every connected advertised co-host immediately via live fan-out, with
///   no INTEREST check and untouched by this change; the event-driven repairs
///   (resend-on-failed-patch, request-full-state-when-too-far-behind) are also
///   untouched. Anti-entropy only has to catch a divergence that ALL of those
///   missed.
///
///   Read "no interest check" narrowly, because live fan-out is not
///   unconditional. It has a SUMMARY gate — `plan_fanout_send` returns `Skip`
///   when our cached belief about the peer's summary is byte-equal to ours —
///   and that gate is fed by the very cache this change warms more slowly. A
///   MISSING belief is safe in the direction that matters (see the
///   second-order cost below: it makes us send more, never skip). A WRONG
///   belief is the case this bullet must not be read as covering: after a lost
///   stream tail the sender can believe a peer has state it does not have,
///   nothing is sent, so no delta fails and the ResyncRequest repair cannot
///   fire either. For a contract that then goes quiet, anti-entropy is the
///   only correction, and this change stretches that window by roughly 8x.
///   It stays bounded, and it is confined to quiescent contracts, but it is a
///   real cost of this change rather than one the delivery path absorbs.
///   `broadcast_queue.rs` carries the same note where the belief is cached.
/// - It is far tighter than the cost already accepted on the sibling path:
///   [`MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY`] documents cycles on the order of
///   ten HOURS for the heaviest full-bytes links, shipped in #5155.
/// - **The layer being slowed almost never finds anything.** Measured
///   fleet-wide over ~27,500 node-minutes: 26,457,275 summary comparisons
///   agreed against 44,305 that differed — 99.83% identical. Anti-entropy is
///   paying a continuous CPU cost to discover a divergence roughly one time in
///   six hundred, which is what makes trading its latency for that CPU the
///   right side of the deal.
///
/// # The second-order cost: the peer-summary cache warms at the same rate
///
/// Not obvious, and it lands on the majority of links rather than the minority
/// #5155's equivalent did, so it is stated here rather than left to be
/// discovered. `SummaryPopulationSource::DigestAgreement` is the only thing
/// that seeds our cached belief about a peer's summary for a QUIESCENT contract
/// on a digest link, and it now fires for at most 64 contracts per heartbeat.
/// The broadcast path sends a delta only to a peer whose summary we hold, so
/// for up to `ceil(n / 64)` heartbeats after a connection forms, the first
/// update to a not-yet-covered contract ships FULL STATE instead of a delta.
///
/// Two things bound it. The direction is safe — a missing cached summary makes
/// us send more, never skip — so no update is lost. And `Delivery` seeds the
/// cache after any successful send, so only the FIRST update per
/// (contract, peer) pays, and #5153 found 57.5% of cold-start sends fire before
/// any heartbeat could have helped anyway. It is a bytes-for-bytes trade
/// against a CPU saving, not purely a latency one.
///
/// # The caveat, and the retune candidate
///
/// This is a per-REPLY cap, so the per-NODE rate still scales with connection
/// count. A 200-connection gateway sharing 64+ contracts with every peer would
/// model to ~85 calls/sec even at this cap. Capping is monotone — it can only
/// lower what a reply computes, never raise it — so no peer is made worse off,
/// but an aggregate node-wide budget is a real remaining gap. Sizing one needs
/// the entries-per-reply distribution (#5168), not another fleet average; see
/// [`MAX_FALLBACK_SUMMARIES_PER_REPLY`] for how retuning off a mean went wrong
/// last time.
///
/// **128 is the obvious retune candidate and was deliberately not taken here.**
/// It models to ~15.4 calls/sec at 18 connections, still half the limiter, and
/// it would halve both the convergence latency and the cache-warm latency
/// above. The reason to ship 64 first is that the node this was measured on is
/// pinned at its 2 GB cgroup cap right now, so the larger margin is worth more
/// than the latency; and that the equality with
/// [`MAX_FALLBACK_SUMMARIES_PER_REPLY`] is a symmetry argument, not a budget
/// one, so it should not by itself hold the value down once #5168 gives a
/// distribution to read.
const MAX_DIGEST_SUMMARIES_PER_REPLY: usize = 64;

/// Maximum number of inbound entries one `SummaryDigests` (or `Summaries`)
/// message may COMPARE against local state (#5238), where "compare" means the
/// entries that cost us a `summary_if_hosted_or_in_use` call.
///
/// The digest exchange has two summarize-heavy legs, not one, and they are
/// independent: the sender pays [`MAX_DIGEST_SUMMARIES_PER_REPLY`] calls to
/// build the message, and the receiver pays one call per COSTED entry to
/// compute its OWN summary for the comparison. Bounding only the send side
/// would move half the storm rather than remove it, and would leave the
/// receiver exposed to any peer that has not upgraded (or is not honest)
/// sending a full set.
///
/// # It bounds CALLS, not entries (#5338)
///
/// An entry advertising no summary — `summary_digest: None`, or
/// `summary_bytes: None` on the full-bytes twin — is settled without our
/// summary being consulted at all (`classify_summary_digest`'s `(_, None)` arm;
/// the `_ => false` staleness arm on the twin), so the receiver skips the round
/// trip and does not charge it. Entry COUNT is bounded separately, by
/// [`MAX_SUMMARY_ENTRIES_PER_MESSAGE`].
///
/// # One exception, and it is deliberate: `SimulationIdleTimeout`
///
/// Under that flag (`emit_confirmed`, off in production, on for every
/// direct-runner simulation) both receive arms fetch our summary for free
/// entries too, so the round trips are bounded by
/// [`MAX_SUMMARY_ENTRIES_PER_MESSAGE`] rather than by this constant — up to 2x.
/// Bounded, not unbounded, but a different bound, so **a simulation's
/// receive-leg summarize count reads high and cannot be used to measure this
/// path's CPU cost.** Do not size a future cap from a simulation number without
/// subtracting the telemetry probes.
///
/// The exception is not an oversight and removing it is not a cleanup. The
/// `StateConfirmed` events those fetches produce feed the convergence checker
/// via `EventKind::stored_state_hash()`; without them a peer's recorded state
/// hash goes stale or the peer drops out of the check's per-contract map
/// entirely, which takes the contract below the two-peer threshold and skips it
/// SILENTLY. Trading a suite that can pass vacuously for an accurate CPU
/// number in a measurement nobody is currently taking is the wrong way round.
/// #5338 made that trade once, on a consumer search for the literal variant
/// name — the consumption goes through a generic accessor, so the name does not
/// appear at the consumers and the search came back empty.
///
/// Until #5338 this cap counted entries, which was the same number because the
/// send leg charged its own budget the same way. Once the send leg stopped
/// charging free entries its replies could exceed 64 entries, and an
/// entry-counting receiver would have truncated them back — discarding a random
/// subset of the digests the sender spent its whole budget producing, and
/// turning the send window's contiguous tiling into a random sample at the
/// receiver. The two legs charge on the same basis so that cannot happen.
///
/// Equal to [`MAX_DIGEST_SUMMARIES_PER_REPLY`] on purpose: a sender running
/// this release never COSTS us more than that, so between two upgraded peers
/// this cap never truncates and the two legs cover exactly the same contracts
/// each round. It binds only on a message from a peer that predates this
/// change.
///
/// This REPLACES [`MAX_SUMMARY_HASHES_PER_MESSAGE`] (4096) as the WORK bound on
/// this arm. That constant is unchanged and still bounds the `SummaryRequest`
/// input, where it remains the right anti-abuse ceiling.
///
/// Over-ceiling messages are still processed from a random offset (the existing
/// `rotate_left`), so truncating never starves the tail of a set the sender
/// happens to emit in contract-id order.
///
/// # What truncation costs, when it binds
///
/// The random offset is a fresh uniform draw each round rather than the
/// id-keyed cursor the send side uses, so coverage of an over-cap sender's set
/// is coupon-collector rather than `ceil(n / 64)`: about `(n / 64) * H_n`
/// rounds, ~43 rounds (a few hours) for n = 450, against 8. That is worth
/// knowing and is NOT the same guarantee the send side gives.
///
/// It is nevertheless the right trade, for a reason specific to who can reach
/// it. Only a pre-#5238 sender emits an over-cap message, so this binds during
/// a rollout and then stops. In that window the degraded direction is only "we
/// notice that IT is stale"; the old peer's own view is repaired by our SEND
/// leg, which is cursor-rotated and covers in `ceil(n / 64)`, and which the old
/// peer compares in full because it has no cap. So the un-upgraded peer
/// converges on the normal schedule and only our detection of its staleness is
/// a slower random walk. Giving this leg a cursor too would need the truncated
/// set sorted and a second cursor cache keyed the same way; worth doing if a
/// long-lived mixed-version population ever becomes normal, and not worth the
/// machinery for a rollout window.
const MAX_SUMMARY_COMPARISONS_PER_MESSAGE: usize = MAX_DIGEST_SUMMARIES_PER_REPLY;

/// Absolute ceiling on the number of ENTRIES one periodic summary exchange
/// carries or processes, in either wire form (#5338).
///
/// Distinct from [`MAX_DIGEST_SUMMARIES_PER_REPLY`] /
/// [`MAX_SUMMARY_COMPARISONS_PER_MESSAGE`], which bound the expensive thing (a
/// `summary_if_hosted_or_in_use` call). Since #5338 an entry that costs no such
/// call is not charged against those, so they no longer bound the entry count
/// on their own and something else has to: entries still cost wire bytes on the
/// way out and a `lookup_by_hash` plus a `clear_peer_summary` on the way in.
///
/// **Why it is 2x rather than 1x.** At 1x this ceiling would bind before the
/// summarize budget did and the #5338 fix would be a no-op — a reply would
/// still stop at 64 entries however few of them were hosted. 2x lets the window
/// walk past a shared set that is up to half not-hosted-by-us and still fill
/// all 64 summarize slots with contracts we can actually advertise. Past that
/// point the fix degrades gracefully rather than failing: a set that is 70%
/// not-hosted still gets ~38 costed entries per round against the ~19 it gets
/// today.
///
/// **Why not 4x**, which was the first value here and buys a fully-filled
/// budget out to 75% not-hosted. Every entry past the summarize budget is a
/// free rider on two things worth rationing, and 4x quadruples both where 2x
/// doubles them:
///
/// - On the RECEIVE leg each free entry drives a `clear_peer_summary`, and per
///   the #4952 note there that turns the peer from a delta target into a
///   full-state broadcast target for that contract. Full-state broadcast volume
///   is exactly what #5153 is investigating right now, so this is a lever on a
///   number somebody is actively trying to bring down.
/// - A peer below [`HASH_FIRST_SUMMARIES_MIN_VERSION`] has no receive-side cap
///   at all and summarizes every entry it is sent (see the mixed-version note
///   below), so the ceiling is the whole of its per-message cost.
///
/// # The adversarial case, in numbers
///
/// State it explicitly, because this ceiling is the ONLY thing bounding it and
/// the honest case above is not the one that decides the value.
///
/// A hostile or broken peer's message is truncated to this ceiling, so the
/// worst FULLY-PROCESSED message is 128 entries. Of those:
///
/// - **Summarize round trips: at most 64, unchanged by #5338.**
///   [`MAX_SUMMARY_COMPARISONS_PER_MESSAGE`] still caps them, and free entries
///   cannot consume that budget because they make no call. (The full-bytes arm
///   charges per ENTRY, so a hash collision can still make one entry fetch for
///   several contracts — a pre-existing property, noted at that loop.)
/// - **`clear_peer_summary` calls: at most 128, up from 64.** A message of
///   nothing but free entries reaches the summarize budget never, so every one
///   of them is processed. That is the 2x, and it is a 2x on the lever
///   described above; at 4x it would have been 256.
///
/// **`break` instead of `continue` past the budget would not help**, which is
/// worth recording so the next reader does not reach for it as the cheap fix. A
/// message of pure free entries never reaches the budget at all, so the `break`
/// would never fire and the count would be identical. Charging free entries
/// against the budget would bound it — and would also delete the fix. Lowering
/// the ceiling is the only lever that moves this number, which is the second
/// reason it is 2x rather than 4x.
///
/// The benefit above 2x is speculative — nobody has measured the not-hosted
/// fraction of a real shared set — while the cost above 2x is concrete and
/// lands on a number #5153 is actively measuring. Raise it when there IS a
/// measurement (#5168's entries-per-reply distribution is the natural one),
/// which is a one-line change that
/// `an_all_free_window_stops_at_the_entry_ceiling` will notice.
///
/// A digest entry is 21 bytes, so 128 of them is ~2.7 KB, well inside the 9 KiB
/// the full-bytes path already spends per reply
/// ([`MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY`]).
///
/// **It is deliberately the same number on both legs.** The receive leg
/// truncates an over-ceiling message (random offset, as its siblings do), so a
/// sender that respects this ceiling is never truncated by a receiver that
/// enforces it. Lower it on the receive side alone and the send window's
/// `ceil(n / 64)` tiling silently becomes a random sample at the receiver —
/// which is the class of "narrower than advertised" defect #5338 is about.
///
/// # Mixed versions
///
/// The two legs have DIFFERENT baselines in the shipped release, and an earlier
/// version of this comment got that wrong by treating them as one. In
/// v0.2.127's `Interests` arm the window is `None` for `Digests` and
/// `Some(MAX_FALLBACK_SUMMARIES_PER_REPLY)` for `FullBytes` (#5164), so:
///
/// - **A peer receiving DIGESTS** (at or above [`HASH_FIRST_SUMMARIES_MIN_VERSION`],
///   which is most of the fleet) is sent the ENTIRE shared set today — hundreds
///   of entries, the storm #5238 exists to stop. For that population this
///   ceiling is a large reduction whatever it is set to.
/// - **A peer receiving FULL BYTES** (below that floor) is already sent at most
///   `MAX_FALLBACK_SUMMARIES_PER_REPLY` = 64 entries today, and does not skip
///   the free ones on receipt. For that population this ceiling is an INCREASE,
///   up to 2x, in the number of summarize round trips one reply can cost it.
///
/// That second bullet is a real regression for that population, and it is the
/// honest reason the ceiling is 2x rather than 4x.
///
/// **It COULD be version-gated away, and is not.** An earlier revision claimed
/// gating was impossible because the entries pushing a reply past 64 are
/// precisely the free ones, so withholding them would withhold their
/// `PeerHasNoState` repairs. That reasoning is measured against the NEW
/// behaviour and is wrong against the shipped one: v0.2.127's full-bytes window
/// counts ENTRIES, not costed entries, so such a peer already receives 64
/// entries of which some are free today. Gating `FullBytes` back to
/// [`MAX_FALLBACK_SUMMARIES_PER_REPLY`] would restore exactly today's behaviour
/// for it and drop no repair it currently gets.
///
/// So this is a judgement rather than an impossibility, and the judgement is:
/// one uniform ceiling, because a version-conditional bound adds a second thing
/// to reason about in code whose invariants have already needed correcting
/// twice, and because the size of the affected population is **unmeasured** —
/// `hash_first_declined_pre_floor` and `hash_first_declined_unknown_version` in
/// `connection_manager.rs` would answer it. If that measurement ever shows the
/// pre-floor population is not negligible, gate it; do not assume it is small
/// because this comment is short.
const MAX_SUMMARY_ENTRIES_PER_MESSAGE: usize = 2 * MAX_DIGEST_SUMMARIES_PER_REPLY;

/// The send ceiling must not exceed the receive ceiling, or our own replies
/// would be truncated by an upgraded peer — see
/// [`MAX_SUMMARY_ENTRIES_PER_MESSAGE`]. Trivially true while one constant
/// serves both; the assertion is here so that splitting it into two later
/// cannot silently invert the inequality.
const _: () = assert!(
    MAX_SUMMARY_ENTRIES_PER_MESSAGE >= MAX_DIGEST_SUMMARIES_PER_REPLY
        && MAX_SUMMARY_ENTRIES_PER_MESSAGE >= MAX_FALLBACK_SUMMARIES_PER_REPLY,
    "the per-message entry ceiling must leave room for a full summarize budget, \
     or the budget can never be spent"
);

/// The `Summaries` receive-leg cap is documented (see its comment above) as
/// never binding against a peer running #5155 or later, because such a peer
/// caps its own `InterestsReply` fallback at
/// [`MAX_FALLBACK_SUMMARIES_PER_REPLY`]. That is a relationship BETWEEN two
/// independently-motivated constants, not a property of either one: the
/// fallback cap has its own byte-budget rationale, and raising it alone would
/// start silently truncating legitimate replies from upgraded peers with no
/// test failing. The alias above keeps the 64 -> 128 retune this module
/// actively invites self-consistent; this assertion is what keeps the OTHER
/// side of the inequality honest.
///
/// Since #5338 both sides of this inequality count SUMMARIZE CALLS rather than
/// entries, so what it now forbids is an upgraded sender costing an upgraded
/// receiver more comparisons than the receiver will make. The entry-count
/// analogue is asserted separately, on
/// [`MAX_SUMMARY_ENTRIES_PER_MESSAGE`].
const _: () = assert!(
    MAX_FALLBACK_SUMMARIES_PER_REPLY <= MAX_SUMMARY_COMPARISONS_PER_MESSAGE,
    "raising MAX_FALLBACK_SUMMARIES_PER_REPLY above MAX_SUMMARY_COMPARISONS_PER_MESSAGE \
     would make the Summaries receive-leg cap truncate replies from #5155+ peers"
);

/// Which wire form a multi-entry `Summaries` reply to a peer takes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum SummaryReplyForm {
    /// Peer is at or above the hash-first floor: 21-byte digests, bounded and
    /// rotated by entry COUNT (#5238 — #5155 left this form unbounded because
    /// it was bounding bytes, and digests are 21 bytes each; what stormed was
    /// the summarize call each entry costs to produce).
    Digests,
    /// Peer is pre-floor, or its version is unknown: full summary bytes,
    /// bounded and rotated by entry count AND by bytes (#5155).
    FullBytes,
}

/// Resolve the reply's wire form ONCE, so the size decision and the encoding
/// decision cannot disagree.
///
/// The caller needs the answer twice — to decide how many entries to build, and
/// to encode them — and reading the version gate twice would open a window in
/// which a reconnect changes it in between. The dangerous direction is known ->
/// unknown: `record_remote_version` writes `None` THROUGH on the
/// joiner->gateway path (`ring/connection_manager.rs`), clearing the entry, so
/// a re-read could build the FULL entry set believing it was headed for digests
/// and then encode it as full bytes. That is precisely the unbounded message
/// this change removes, reassembled from two correct-looking halves. One read,
/// threaded through.
pub(crate) fn summary_reply_form(
    op_manager: &OpManager,
    target: std::net::SocketAddr,
) -> SummaryReplyForm {
    if op_manager
        .ring
        .connection_manager
        .supports_hash_first_summaries(target)
    {
        SummaryReplyForm::Digests
    } else {
        SummaryReplyForm::FullBytes
    }
}

/// Encode `entries` in an already-resolved [`SummaryReplyForm`].
///
/// Split out of [`summaries_reply_for_peer`] so a caller that must know the
/// form in advance (to bound what it builds) can reuse the one decision rather
/// than taking a second, possibly different, reading of the gate.
pub(crate) fn summaries_reply_in_form(
    form: SummaryReplyForm,
    entries: Vec<crate::message::SummaryEntry>,
    emitter: crate::message::SummariesEmitter,
) -> crate::message::InterestMessage {
    use crate::message::{InterestMessage, SummaryDigestEntry};

    match form {
        SummaryReplyForm::Digests => {
            crate::config::GlobalTestMetrics::record_summary_digest_msg();
            InterestMessage::SummaryDigests {
                entries: entries.iter().map(SummaryDigestEntry::from_entry).collect(),
                emitter,
            }
        }
        SummaryReplyForm::FullBytes => full_summaries_message(entries, emitter),
    }
}

/// After `upstream` answered our SUBSCRIBE for `key`, tell it which state we
/// hold, so that it sends us its own if ours is older (#6841).
///
/// A `Subscribed` reply carries no state. Without this check a subscriber that
/// already had an old copy kept it until the next update or the ~5 min
/// interest heartbeat. The check is one digest of our summary, and the peer
/// handles it in its unchanged `SummaryDigests` arm: equal digests end it there,
/// so a renewal between converged peers sends no state and no summary bytes. A
/// different digest makes the peer ask for our summary and, if we are behind,
/// send a targeted `SyncStateToPeer` (a delta where it can).
///
/// Only for a peer known to decode digests. The full-bytes fallback would ship
/// a whole summary on every ~6 min lease renewal; such a peer keeps the heartbeat
/// as its only repair. (A refusal still counts in `hash_first_declined_*`.)
///
/// Best effort and spawned: the summarize runs on the contract handler's
/// background lane and must not delay the subscribe's own completion. A check
/// that is shed or dropped is made up for by the heartbeat or the next renewal.
pub(crate) fn spawn_subscribe_state_check(
    op_manager: &Arc<OpManager>,
    key: freenet_stdlib::prelude::ContractKey,
    upstream: std::net::SocketAddr,
) {
    let form = summary_reply_form(op_manager, upstream);
    if !matches!(form, SummaryReplyForm::Digests) {
        return;
    }
    let op_manager = op_manager.clone();
    crate::config::GlobalExecutor::spawn(async move {
        let SummaryProbeOutcome::Available(summary) =
            summary_if_hosted_or_in_use(&op_manager, &key).await
        else {
            return;
        };
        let entry = crate::message::SummaryEntry::from_summary(
            crate::ring::interest::contract_hash(&key),
            Some(&summary),
        );
        let message = summaries_reply_in_form(
            form,
            vec![entry],
            crate::message::SummariesEmitter::SubscribeCheck,
        );
        let queued =
            op_manager.try_notify_node_event(crate::message::NodeEvent::SendInterestMessage {
                target: upstream,
                message,
            });
        #[cfg(any(test, feature = "testing"))]
        if queued.is_ok() {
            stale_peer_heal_observations::record_subscribe_check(&key);
        }
        if let Err(error) = queued {
            tracing::debug!(
                contract = %key,
                %upstream,
                %error,
                "Failed to queue the state check after a subscribe (best-effort)"
            );
        }
    });
}

/// Build a full-bytes [`InterestMessage::Summaries`] and record the summary
/// payload it puts on the wire (#4965).
///
/// **This is the only way production code may construct a `Summaries`**, and
/// `no_uninstrumented_full_summaries_construction` pins that. The falsifier
/// for this whole change is "`summary_full_bytes() == 0` means not one summary
/// byte was sent"; a construction site that bypassed the counter would make
/// that reading silently false rather than merely untested. Taking the
/// recording inside the constructor makes the bypass unrepresentable instead
/// of discouraged — the same reasoning that moved the per-message dedup inside
/// `record_summary_comparison`.
pub(crate) fn full_summaries_message(
    entries: Vec<crate::message::SummaryEntry>,
    emitter: crate::message::SummariesEmitter,
) -> crate::message::InterestMessage {
    // Only the summaries themselves, not the enclosing bincode framing: the
    // framing is the same handful of bytes in both wire forms, and including
    // it would blur the one number the falsifier rests on.
    let payload_bytes: u64 = entries
        .iter()
        .filter_map(|e| e.summary_bytes.as_ref())
        .map(|b| b.len() as u64)
        .sum();
    crate::config::GlobalTestMetrics::record_summary_full_msg(payload_bytes);
    crate::message::InterestMessage::Summaries { entries, emitter }
}

/// Emit targeted `SyncStateToPeer` heals for the contracts on which `source`
/// was found stale, bounded by [`stale_sync_emit_budget`].
///
/// Extracted from the `Summaries` arm so the `SummaryDigests` arm shares the
/// IDENTICAL heal path rather than growing a second copy that can drift. The
/// hash-first exchange must not cost convergence, so there is exactly one
/// implementation of "we decided this peer is stale, now fix it".
///
/// `peer_key` is the stable identity of `source`, used by the futile-repair
/// detector (`crate::ring::futile_repair`) to attribute repair attempts and
/// apply quarantine suppression on the same `(contract, peer)` edge where
/// outcomes are observed. A `None` here fails open (suppresses neither heals
/// nor diagnostics for unknown peers).
async fn emit_stale_peer_syncs(
    op_manager: &Arc<OpManager>,
    source: std::net::SocketAddr,
    peer_key: Option<&crate::ring::interest::PeerKey>,
    mut stale_contracts: Vec<freenet_stdlib::prelude::ContractKey>,
) {
    // #3798 Gap 1: cap the number of SyncStateToPeer events emitted per
    // message so a peer diverging on many contracts cannot trigger an
    // unbounded burst in one handler call. `emit_budget` bounds *emitted*
    // events (not loop iterations) — banned and no-local-state contracts are
    // skipped without consuming the budget. Overflow is not dropped
    // permanently: each later heartbeat re-derives the still-stale set from
    // the durable summary comparison and syncs the next batch (see
    // MAX_STALE_SYNCS_PER_SUMMARIES rustdoc for the eventual-consistency
    // argument).
    let total_stale = stale_contracts.len();
    let emit_budget = stale_sync_emit_budget(total_stale);
    // Starvation avoidance: when the stale set exceeds the cap, rotate the
    // start of the iteration by a random offset so the cap window slides
    // across the whole set over successive cycles. Without this, a contract
    // stuck in the leading `cap` positions (dropped emit, lost packet, peer
    // fails to apply) would re-consume the budget every cycle and permanently
    // starve everything past the cap. No rotation when total_stale <= cap —
    // every contract is emitted anyway, so the order does not matter.
    // GlobalRng keeps this deterministic under simulation/test.
    if total_stale > emit_budget {
        let start = crate::config::GlobalRng::random_range(0..total_stale);
        stale_contracts.rotate_left(start);
    }
    let mut emitted = 0usize;
    for contract in stale_contracts {
        if emitted >= emit_budget {
            // Cap reached; the still-stale remainder (any that are not
            // banned / have local state) is re-detected and synced on a
            // subsequent interest-sync cycle rather than emitted now.
            tracing::warn!(
                stale_peer = %source,
                total_stale,
                emitted,
                cap = MAX_STALE_SYNCS_PER_SUMMARIES,
                "Stale-contract sync cap hit for Summaries message; \
                 deferring the remainder to a later interest-sync cycle"
            );
            break;
        }
        // Phase 7 egress gate. Don't repair a stale peer's summary mismatch by
        // pushing state for a contract we have banned — same rationale as the
        // inbound wire-boundary drop, applied to the proactive heal path.
        if op_manager.ring.contract_ban_list.is_banned(contract.id()) {
            tracing::debug!(
                %contract,
                stale_peer = %source,
                phase = "interest_sync_banned_skip",
                "skipping summary-mismatch sync for banned contract"
            );
            continue;
        }
        // #5153: suppress anti-entropy heals on quarantined (contract, peer)
        // edges whose consecutive repairs never converged, unless verify-soon
        // has an active force mark for our own originated write. Fast-path
        // check BEFORE `get_contract_state` avoids contract-handler IPC and
        // preserves `emit_budget` for healthy edges.
        let force_verify_soon = peer_key.is_some_and(|pk| {
            op_manager
                .verify_soon
                .has_forced(&contract, pk, op_manager.ring.time_source.now())
        });
        if let Some(pk) = peer_key
            && !force_verify_soon
            && op_manager
                .interest_manager
                .should_suppress_futile_repair(&contract, pk)
        {
            tracing::debug!(
                %contract,
                stale_peer = %source,
                phase = "interest_sync_futile_quarantine_skip",
                "skipping summary-mismatch sync for quarantined futile-repair edge"
            );
            continue;
        }
        let Some(state) = get_contract_state(op_manager, &contract).await else {
            tracing::trace!(
                contract = %contract,
                "Skipping stale-peer sync — no local state available"
            );
            continue;
        };
        // Atomically check quarantine and record the repair attempt AFTER
        // `get_contract_state().await` (past ban, quarantine, no-local-state,
        // and emit-budget gates) to close the TOCTOU window between concurrent
        // `Summaries` handlers racing to emit a post-cooldown re-probe.
        if let Some(pk) = peer_key
            && !op_manager.interest_manager.try_record_repair_attempt(
                &contract,
                pk,
                force_verify_soon,
            )
        {
            tracing::debug!(
                %contract,
                stale_peer = %source,
                phase = "interest_sync_futile_quarantine_race_skip",
                "skipping summary-mismatch sync for quarantined futile-repair edge (in-flight re-probe)"
            );
            continue;
        }
        // Count this contract against the emit budget: it has local state and
        // is not banned or quarantined, so we are about to emit a
        // SyncStateToPeer event for it. Increment before the emit so a
        // channel-full drop still consumes the budget: the dropped event is
        // retried next cycle exactly like an over-cap one.
        emitted += 1;
        // Fires per stale-peer detection during interest sync, which is
        // dominant on hot contracts. Diagnostic-grade rather than
        // user-actionable; keep accessible via RUST_LOG=…=debug.
        tracing::debug!(
            contract = %contract,
            stale_peer = %source,
            "Summary mismatch in interest sync — syncing state to stale peer"
        );
        // Non-blocking emit: SyncStateToPeer is best-effort gossip — if
        // dropped, the next interest-sync round will retry. Blocking here
        // would stack the heal path on the same notification channel the
        // executor is trying to keep responsive (#4145 / #4234).
        // Targeted heal: `stale_peer_sync_event` builds a `SyncStateToPeer`
        // aimed at exactly `source`, NEVER an all-subscriber fan-out. Pinned
        // by `stale_peer_sync_event_is_targeted_not_broadcast` (#3791/#3796).
        let queued =
            op_manager.try_notify_node_event(stale_peer_sync_event(contract, state, source));
        #[cfg(any(test, feature = "testing"))]
        if queued.is_ok() {
            stale_peer_heal_observations::record_heal_emitted(&contract);
        }
        if let Err(e) = queued {
            // Best-effort by design (see comment above); log at debug to keep
            // the caller layer in step with the helper-internal downgrade
            // (#4238).
            tracing::debug!(
                contract = %contract,
                error = %e,
                "Failed to emit SyncStateToPeer for stale peer correction (best-effort)"
            );
        }
    }
}

/// Per-contract record of the summary-mismatch heal path, for simulation
/// tests (#6143). Keyed by contract because simulation tests share one
/// process; each test uses its own contract.
#[cfg(any(test, feature = "testing"))]
pub mod stale_peer_heal_observations {
    use freenet_stdlib::prelude::ContractKey;
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    /// What the `Summaries` arm, `emit_stale_peer_syncs` and the verify-soon
    /// check decided for one contract, summed over every node in the process.
    #[derive(Debug, Default, Clone, PartialEq, Eq)]
    pub struct Observations {
        /// Two-sided comparisons in the `Summaries` arm that found the peer
        /// stale.
        pub peers_found_stale: u64,
        /// Two-sided comparisons in the `Summaries` arm that found the peer
        /// converged.
        pub peers_converged: u64,
        /// `SyncStateToPeer` heals queued by `emit_stale_peer_syncs`.
        pub heals_emitted: u64,
        /// State checks queued to the peer that answered a subscribe.
        pub subscribe_checks: u64,
        /// Sends of the contract's state to one peer, full or delta, whether a
        /// broadcast leg or a targeted heal.
        pub state_sends: u64,
        /// Verify-soon `SummaryRequest`s queued, per target address.
        pub verify_requests_to: std::collections::BTreeMap<std::net::SocketAddr, u64>,
        /// Verify-soon replies that found the peer stale (including
        /// escalations).
        pub verify_stale: u64,
        /// Verify-soon replies that found the peer converged.
        pub verify_converged: u64,
        /// Verify-soon escalations to a forced full-state stream.
        pub verify_forced: u64,
        /// Legs built carrying a forced full state on the stream.
        pub verify_forced_legs: u64,
        /// Forced streams delivered (each arms its pair).
        pub verify_forced_delivered: u64,
        /// Stale in a confirm round but not forced, by reason.
        pub verify_not_forced_evidence: u64,
        pub verify_not_forced_floor: u64,
        pub verify_not_forced_no_progress: u64,
        pub verify_not_forced_cap: u64,
        pub verify_not_forced_busy: u64,
        pub verify_not_forced_slot: u64,
        pub verify_not_forced_peer_failed: u64,
        /// Stale verdicts in a confirm round (also in `verify_stale`).
        pub verify_stale_confirm: u64,
        /// Rounds that ended at their deadline with a target unanswered.
        pub verify_rounds_timed_out: u64,
        /// Broadcast targets dropped before queueing because the summary cache
        /// showed they already hold the state.
        pub pre_enqueue_skips: u64,
        /// Nodes that stored a fetched copy without broadcasting it.
        pub fresh_installs_suppressed_at: std::collections::BTreeSet<std::net::SocketAddr>,
    }

    impl Observations {
        /// Every verify-soon `SummaryRequest` queued, to any target.
        pub fn verify_requests(&self) -> u64 {
            self.verify_requests_to.values().sum()
        }
    }

    pub(crate) fn record_verify_request(key: &ContractKey, target: std::net::SocketAddr) {
        *state()
            .entry(*key)
            .or_default()
            .verify_requests_to
            .entry(target)
            .or_default() += 1;
    }

    pub(crate) fn record_verify_verdict(
        key: &ContractKey,
        verdict: crate::operations::update::verify_soon::Verdict,
    ) {
        use crate::operations::update::verify_soon::{Hold, Verdict};
        let mut state = state();
        let obs = state.entry(*key).or_default();
        match verdict {
            Verdict::Ignored => {}
            Verdict::Converged => obs.verify_converged += 1,
            Verdict::Stale => obs.verify_stale += 1,
            Verdict::Escalate => {
                obs.verify_stale += 1;
                obs.verify_stale_confirm += 1;
                obs.verify_forced += 1;
            }
            Verdict::Held(hold) => {
                obs.verify_stale += 1;
                obs.verify_stale_confirm += 1;
                match hold {
                    Hold::Evidence => obs.verify_not_forced_evidence += 1,
                    Hold::Floor => obs.verify_not_forced_floor += 1,
                    Hold::NoProgress => obs.verify_not_forced_no_progress += 1,
                    Hold::Cap => obs.verify_not_forced_cap += 1,
                    Hold::Busy => obs.verify_not_forced_busy += 1,
                    Hold::Slot => obs.verify_not_forced_slot += 1,
                    Hold::PeerFailed => obs.verify_not_forced_peer_failed += 1,
                }
            }
        }
    }

    pub(crate) fn record_verify_timeout(key: &ContractKey) {
        state().entry(*key).or_default().verify_rounds_timed_out += 1;
    }

    pub(crate) fn record_forced_delivered(key: &ContractKey) {
        state().entry(*key).or_default().verify_forced_delivered += 1;
    }

    pub(crate) fn record_forced_leg(key: &ContractKey) {
        state().entry(*key).or_default().verify_forced_legs += 1;
    }

    fn state() -> std::sync::MutexGuard<'static, HashMap<ContractKey, Observations>> {
        static STATE: OnceLock<Mutex<HashMap<ContractKey, Observations>>> = OnceLock::new();
        STATE
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn record_comparison(key: &ContractKey, stale: bool) {
        let mut state = state();
        let obs = state.entry(*key).or_default();
        if stale {
            obs.peers_found_stale += 1;
        } else {
            obs.peers_converged += 1;
        }
    }

    pub(crate) fn record_subscribe_check(key: &ContractKey) {
        state().entry(*key).or_default().subscribe_checks += 1;
    }

    pub(crate) fn record_state_send(key: &ContractKey) {
        state().entry(*key).or_default().state_sends += 1;
    }

    pub(crate) fn record_pre_enqueue_skip(key: &ContractKey) {
        state().entry(*key).or_default().pre_enqueue_skips += 1;
    }

    pub(crate) fn record_fresh_install_suppressed(key: &ContractKey, node: std::net::SocketAddr) {
        state()
            .entry(*key)
            .or_default()
            .fresh_installs_suppressed_at
            .insert(node);
    }

    pub(crate) fn record_heal_emitted(key: &ContractKey) {
        state().entry(*key).or_default().heals_emitted += 1;
    }

    /// Everything recorded for `key` since it was last cleared.
    pub fn get(key: &ContractKey) -> Observations {
        state().get(key).cloned().unwrap_or_default()
    }

    /// Forget everything recorded for `key`.
    pub fn clear(key: &ContractKey) {
        state().remove(key);
    }
}

/// Entry point for an InterestSync message off the wire: refuses one that is
/// over the per-message or per-address limits, then handles it.
async fn receive_interest_sync_message(
    op_manager: &Arc<OpManager>,
    source: std::net::SocketAddr,
    message: crate::message::InterestMessage,
) -> Option<crate::message::InterestMessage> {
    if !op_manager
        .interest_manager
        .admit_interest_message(source, &message)
    {
        return None;
    }
    handle_interest_sync_message(op_manager, source, message).await
}

/// Handle incoming InterestSync messages for delta-based state synchronization.
///
/// This function processes the interest exchange protocol:
/// - `Interests`: Connection-time discovery of shared contract interests
/// - `InterestsDigest`: Digest-first periodic interest heartbeat (#5157)
/// - `InterestsRequest`: Full-list fallback on `InterestsDigest` miss/mismatch (#5157)
/// - `Summaries`: State summaries for shared contracts
/// - `SummaryDigests`: hash-first advertisement of those same summaries (#4965)
/// - `SummaryRequest`: the bytes-on-mismatch follow-up to `SummaryDigests`
/// - `ChangeInterests`: Incremental interest changes
/// - `ResyncRequest`: Request full state when delta application fails
async fn handle_interest_sync_message(
    op_manager: &Arc<OpManager>,
    source: std::net::SocketAddr,
    message: crate::message::InterestMessage,
) -> Option<crate::message::InterestMessage> {
    use crate::message::{InterestMessage, SummariesEmitter, SummaryEntry};
    use crate::ring::interest::contract_hash;

    match message {
        InterestMessage::Interests { hashes } => {
            tracing::debug!(
                from = %source,
                hash_count = hashes.len(),
                "Received Interests message"
            );

            let peer_key = get_peer_key_from_addr(op_manager, source);
            if let Some(ref pk) = peer_key {
                op_manager
                    .interest_manager
                    .record_peer_interest_hashes(pk, &hashes);
                // Post-write ring-membership check (ANT-2026-VLEFNWN1 pattern):
                // if the peer left the ring while we wrote its cache entry,
                // evict immediately so a departed peer cannot linger in the LRU.
                if op_manager
                    .ring
                    .connection_manager
                    .get_peer_by_pub_key(&pk.0)
                    .is_none()
                {
                    op_manager
                        .interest_manager
                        .evict_peer_interest_hash_cache(pk);
                }
            }
            handle_peer_interests_hashes(
                op_manager,
                source,
                peer_key,
                PeerHashesInput::Raw(&hashes),
            )
            .await
        }

        InterestMessage::Summaries { entries, .. } => {
            tracing::debug!(
                from = %source,
                entry_count = entries.len(),
                "Received Summaries message"
            );

            // Update peer summaries and detect stale peers (#3221).
            //
            // Compare each peer summary with our own before storing it. If they
            // differ, the peer missed an earlier broadcast. We send state only
            // to the specific peer that reported the stale summary via
            // SyncStateToPeer (not BroadcastStateChange which fans out to ALL
            // subscribers). This avoids O(peers^2) broadcast storms where N
            // peers each trigger a full fan-out broadcast. See #3791.
            //
            // Both sides may detect the same mismatch (A sees B is stale, B sees
            // A is stale). This is safe: the contract's merge semantics (CRDTs
            // etc.) ensure the newer/correct state wins regardless of push order.
            //
            // When either summary is None, we skip the comparison. A peer with
            // no summary has no state yet and should receive it via the normal
            // subscription/GET flow, not via broadcast.
            let peer_key = get_peer_key_from_addr(op_manager, source);
            let mut stale_contracts = Vec::new();
            // Collect (contract, state_hash) for deferred StateConfirmed telemetry.
            // Only emitted in direct-runner mode to avoid .await points that change
            // turmoil task scheduling.
            let emit_confirmed = crate::config::SimulationIdleTimeout::is_enabled();
            let mut confirmed_states: Vec<(freenet_stdlib::prelude::ContractKey, String)> =
                Vec::new();

            // Cloned rather than moved so `peer_key` survives for the
            // `emit_stale_peer_syncs` call below, which needs the peer's stable
            // identity to attribute the heal to a futile-repair edge. A
            // `PeerKey` wraps an x25519 `PublicKey` — a 32-byte `Copy` — so
            // this is a byte copy, not a key operation, and it happens once per
            // InterestSync message.
            if let Some(pk) = peer_key.clone() {
                // Per-message budget for semantic-staleness WASM probes
                // (`get_state_delta`), spent across ALL entries/contracts in
                // this Summaries message. Bounds the DoS surface of a peer
                // sending novel summary bytes for every hosted contract. See
                // `MAX_STALENESS_PROBES_PER_SUMMARIES` / `plan_staleness_probe`.
                let mut staleness_probes_used = 0usize;
                // Contracts already counted by the #4965 summary-comparison
                // measurement in THIS message. Scoped to one message, so it
                // cannot accumulate across a connection. Its size is bounded by
                // the number of DISTINCT locally-known contracts the entries
                // resolve to — `lookup_by_hash` only yields contracts this node
                // already tracks, so a peer cannot grow it with unknown ids —
                // and it holds contract ids only, no state.
                let mut compared_contracts: HashSet<ContractInstanceId> = HashSet::new();
                // Separate dedup set from `compared_contracts`: a contract is
                // either a two-sided comparison or a one-sided observation,
                // never both in one message, and sharing one set would let the
                // first kind silence the second.
                let mut one_sided_counted: HashSet<ContractInstanceId> = HashSet::new();
                // R4b instrument (#5153). THIS is the arm that reads `p`
                // BACKWARD: a proactive summary notification lands here today as
                // a single-entry FULL-BYTES `Summaries`, and the loop below
                // already performs exactly the comparison a 21-byte digest would
                // have made. So classifying by message shape measures the
                // notification leg's agreement rate on real production traffic
                // before R4b ships anything — no wire change, no new variant, no
                // version gate. See `OutboundMix::record_summary_comparison` for
                // why shape is the only available discriminator (the emitter tag
                // is `#[serde(skip)]`) and for the measured contamination.
                //
                // Computed BEFORE the loop consumes `entries`, and before the
                // #5238 truncation below, so it classifies the length of the
                // message the peer actually sent rather than the windowed
                // remainder. Same expression as the `SummaryDigests` arm's, so
                // the two legs stay comparable.
                let single_entry = entries.len() == 1;

                // #5238: bound this leg too. It is the full-bytes twin of the
                // `SummaryDigests` arm and pays the same per-entry summarize
                // cost, with neither that arm's per-message memo nor its pair
                // dedup, so it was the cheapest remaining path in the family
                // once the other three were bounded — the same argument the
                // `SummaryRequest` arm records.
                //
                // It never binds on a peer running #5155 or later: an
                // `InterestsReply` fallback is capped at
                // `MAX_FALLBACK_SUMMARIES_PER_REPLY` entries and a
                // `SummaryRequestReply` answers a request we ourselves capped
                // at `MAX_SUMMARY_COMPARISONS_PER_MESSAGE`. Random offset
                // rather than a prefix, for the tail-starvation reason the
                // sibling arms document.
                //
                // #5338: the ENTRY ceiling and the SUMMARIZE budget are two
                // different numbers now, for the reason the `SummaryDigests`
                // arm states at length — an entry carrying no summary bytes
                // reaches the `_ => false` staleness arm and a
                // `clear_peer_summary` without our summary being needed, so it
                // costs no round trip and must not be charged one.
                let mut entries = entries;
                if entries.len() > MAX_SUMMARY_ENTRIES_PER_MESSAGE {
                    let start = crate::config::GlobalRng::random_range(0..entries.len());
                    entries.rotate_left(start);
                    entries.truncate(MAX_SUMMARY_ENTRIES_PER_MESSAGE);
                }
                // #5153 prerequisite 2: make the per-message staleness-probe
                // budget position-independent for contracts with an unsettled
                // repair attempt. Without this, padding a `Summaries` message
                // with 32 novel-byte entries puts later stuck contracts into
                // `OutcomeEvidence::ProbeBudgetExhausted` indefinitely so they
                // can never advance toward quarantine. Deduplicate by wire hash
                // (`entry.hash`) so neither repeated entries nor k-way FNV-1a
                // hash collisions can multiply probes ahead of other pending
                // contracts, and rotate whenever `pending_entries.len() > 1` so
                // wire order cannot deterministically pin a stuck contract past
                // the 32-probe cap even under hash collisions.
                let pending_repair = op_manager.interest_manager.pending_repair_contracts(&pk);
                if !pending_repair.is_empty() {
                    let mut pending_entries = Vec::new();
                    let mut other_entries = Vec::with_capacity(entries.len());
                    let mut seen_pending_hashes: HashSet<u32> = HashSet::new();
                    for entry in entries {
                        let is_first_pending = entry.summary_bytes.is_some()
                            && !seen_pending_hashes.contains(&entry.hash)
                            && op_manager
                                .interest_manager
                                .lookup_by_hash(entry.hash)
                                .into_iter()
                                .any(|c| {
                                    op_manager.interest_manager.has_local_interest(&c)
                                        && pending_repair.contains(&c)
                                });
                        if is_first_pending {
                            seen_pending_hashes.insert(entry.hash);
                            pending_entries.push(entry);
                        } else {
                            other_entries.push(entry);
                        }
                    }
                    if pending_entries.len() > 1 {
                        let start =
                            crate::config::GlobalRng::random_range(0..pending_entries.len());
                        pending_entries.rotate_left(start);
                    }
                    pending_entries.extend(other_entries);
                    entries = pending_entries;
                }
                // Charged per ENTRY rather than per contract, as the pre-#5338
                // cap was: a hash collision makes one entry fetch for several
                // contracts, so this is the same slight under-count it always
                // had, bounded by the collision rate rather than by anything a
                // peer chooses.
                let mut charged = 0usize;
                for entry in entries {
                    let costs_a_summarize = entry.summary_bytes.is_some();
                    if costs_a_summarize {
                        if charged >= MAX_SUMMARY_COMPARISONS_PER_MESSAGE {
                            // See the sibling arm: free entries past the budget
                            // still carry their repair and still cost nothing.
                            continue;
                        }
                        charged += 1;
                    }
                    for contract in op_manager.interest_manager.lookup_by_hash(entry.hash) {
                        if !op_manager.interest_manager.has_local_interest(&contract) {
                            continue;
                        }

                        let their_summary = entry.to_summary();
                        // Only summarize contracts we host or actively serve (see
                        // `summary_if_hosted_or_in_use`, #4473). A contract skipped
                        // here is neither hosted nor has a live subscriber, so it
                        // has nothing to advertise and no subscriber whose stale
                        // copy we'd heal: `our_summary` is None → not stale → no
                        // SyncStateToPeer, while the loop round-trip is avoided.
                        //
                        // #5338: skipped outright when the peer sent no summary
                        // bytes — the comparison below cannot reach a two-sided
                        // arm, so our summary could only ever have been
                        // discarded. `emit_confirmed` (simulation only) keeps
                        // paying it so the convergence checker still receives a
                        // `StateConfirmed` for these contracts — see the
                        // `SummaryDigests` twin for the consumer chain, the
                        // vacuous-pass failure mode it prevents, and why a
                        // search for the variant name wrongly reports it unused.
                        let our_summary = if costs_a_summarize || emit_confirmed {
                            summary_if_hosted_or_in_use(op_manager, &contract)
                                .await
                                .into_local_summary()
                        } else {
                            None
                        };

                        if emit_confirmed {
                            if let Some(ref summary) = our_summary {
                                confirmed_states.push((contract, hex::encode(summary.as_ref())));
                            }
                        }

                        // Semantic staleness (#4857 secondary finding / the
                        // 2.56M `summarize_contract_state` storm). A raw byte
                        // comparison of summaries is WRONG: a contract whose
                        // summary serializes non-deterministically (HashMap /
                        // HashSet order) yields different summary bytes for the
                        // SAME logical state across peers, so a byte compare
                        // flags a converged peer stale and fires a full-state
                        // heal every heartbeat. Only pay the (bounded, cached)
                        // contract delta probe when the summaries actually
                        // differ byte-wise; ask the contract itself whether we
                        // hold state the peer lacks. See
                        // `summary_indicates_stale_peer`.
                        // Futile-repair detector (`crate::ring::futile_repair`). What the
                        // `is_stale` below actually RESTS ON. `is_stale` is the
                        // right heal decision in all three cases, but only one
                        // of them is evidence about convergence: the other two
                        // default to stale with nothing behind them, and their
                        // frequency grows with peer breadth and node load
                        // rather than with brokenness. Tracked alongside rather
                        // than re-derived afterwards, because only the branch
                        // that TOOK the default knows it took one. See
                        // `crate::ring::futile_repair::OutcomeEvidence`.
                        let mut evidence = crate::ring::futile_repair::OutcomeEvidence::Verdict;
                        let is_stale = match (our_summary.as_ref(), their_summary.as_ref()) {
                            (Some(ours), Some(theirs)) => {
                                let identical = ours.as_ref() == theirs.as_ref();
                                // #4965 falsifier: how often are the two sides
                                // byte-identical? That fraction is exactly what a
                                // hash-first `Summaries` exchange would save, since
                                // `SummaryEntry` ships full summary bytes
                                // unconditionally today. Recorded here rather than
                                // at the send site because only the receiver can
                                // compare, and only in this arm because a `None` on
                                // either side is not a comparison at all.
                                //
                                // Counted once per contract per message: `entries`
                                // is peer-supplied and may repeat a hash, and
                                // without this a peer could inflate either bucket
                                // at will — corrupting the very ratio that decides
                                // whether the wire change is worth building. The
                                // dedup guards ONLY the measurement; the staleness
                                // logic below still runs per entry exactly as
                                // before, so this changes no behavior.
                                op_manager.outbound_mix.record_summary_comparison(
                                    contract.id(),
                                    ours.as_ref(),
                                    theirs.as_ref(),
                                    crate::node::network_bridge::outbound_message_mix::
                                        SummaryObservation::full_bytes(single_entry),
                                    &mut compared_contracts,
                                );
                                let delta_verdict = if identical {
                                    // Byte-identical => converged; skip the probe.
                                    None
                                } else {
                                    // Cheap in-memory cache lookup first (no WASM,
                                    // no budget). Only a genuine cache MISS needs a
                                    // WASM `get_state_delta`, so only misses are
                                    // rationed by the per-message probe budget.
                                    let cached =
                                        op_manager.interest_manager.cached_staleness_verdict(
                                            &contract,
                                            theirs.as_ref(),
                                            ours.as_ref(),
                                        );
                                    match plan_staleness_probe(cached, staleness_probes_used) {
                                        StalenessProbeAction::UseCached(has_change) => {
                                            Some(has_change)
                                        }
                                        StalenessProbeAction::RunProbe => {
                                            staleness_probes_used += 1;
                                            let verdict = op_manager
                                                .interest_manager
                                                .peer_summary_has_pending_state(
                                                    op_manager, &contract, theirs, ours,
                                                )
                                                .await
                                                .ok();
                                            if verdict.is_none() {
                                                // The probe ran and produced no
                                                // answer (delta error, timeout,
                                                // unexpected response), so the
                                                // byte-compare default below is
                                                // not a convergence verdict.
                                                evidence = crate::ring::futile_repair::
                                                    OutcomeEvidence::ProbeUnavailable;
                                            }
                                            verdict
                                        }
                                        StalenessProbeAction::BudgetExhaustedFallBack => {
                                            // Budget spent for this message: fall
                                            // back to the conservative byte-compare
                                            // (differing bytes => stale => heal,
                                            // capped by MAX_STALE_SYNCS_PER_SUMMARIES).
                                            // Re-evaluated next heartbeat once the
                                            // cache warms. `None` => byte-compare in
                                            // `summary_indicates_stale_peer`.
                                            //
                                            // This is the load-correlated channel:
                                            // everything past the 32-probe budget
                                            // reads as stale every round with no
                                            // divergence at all, so it must never
                                            // reach the futile-repair detector as a
                                            // verdict.
                                            evidence = crate::ring::futile_repair::
                                                OutcomeEvidence::ProbeBudgetExhausted;
                                            None
                                        }
                                    }
                                };
                                crate::ring::interest::summary_indicates_stale_peer(
                                    ours,
                                    theirs,
                                    delta_verdict,
                                )
                            }
                            // One side has no summary => no basis to heal
                            // (unchanged from the prior `.zip()` semantics).
                            //
                            // #4965 review S2: count the WE-have-nothing /
                            // THEY-have-something case. It was never in the
                            // 98.1%-identical denominator (that counted only
                            // `(Some, Some)`), and it is not neutral under
                            // hash-first — it classifies as `NeedBytes`, so it
                            // costs +2 messages for bytes this path delivers
                            // immediately. Sizing it keeps the headline honest.
                            (None, Some(_)) => {
                                op_manager.outbound_mix.record_summary_one_sided(
                                    contract.id(),
                                    crate::node::network_bridge::outbound_message_mix::
                                        SummaryObservation::full_bytes(single_entry),
                                    &mut one_sided_counted,
                                );
                                false
                            }
                            _ => false,
                        };

                        // Futile-repair detector (`crate::ring::futile_repair`).
                        // This is the OUTCOME observation: a two-sided
                        // comparison (both sides reported a real summary) that
                        // settles whatever heal we last sent on this edge and
                        // updates quarantine state. Gated on two-sidedness
                        // because a one-sided comparison is not a verdict about
                        // convergence; the `(None, Some(_))` and `_` arms above
                        // return `false` for "no basis to heal", not for
                        // "agreed", and feeding that in would score every
                        // contract we don't host as a successful repair.
                        //
                        // Passing `!is_stale` rather than a constant is the
                        // whole detector: it is what separates a repair that
                        // failed to converge from one that worked. `evidence`
                        // is what keeps the two conservative defaults out of
                        // that number.
                        if our_summary.is_some() && their_summary.is_some() {
                            op_manager
                                .interest_manager
                                .record_repair_outcome(&contract, &pk, !is_stale, evidence);
                            #[cfg(any(test, feature = "testing"))]
                            stale_peer_heal_observations::record_comparison(&contract, is_stale);
                            // #6143 verify-soon: an answer to a check of our own
                            // originated write. Decided BEFORE the heal below is
                            // emitted, so an escalation's force mark is in place
                            // when that heal's leg is built.
                            crate::operations::update::verify_soon::on_summary_comparison(
                                op_manager,
                                &contract,
                                &pk,
                                is_stale,
                                evidence,
                                their_summary.as_ref().map_or(&[][..], |s| s.as_ref()),
                            );
                        }

                        // #4952: upsert (not update) when the peer reported a
                        // real summary, so the ~5-min anti-entropy exchange can
                        // seed a summary for an advertised co-host we don't
                        // interest-track — otherwise those peers stay full-state
                        // broadcast targets forever. A `None` report keeps the
                        // old clear-only semantics (no entry is created just to
                        // hold `None`).
                        //
                        // LOAD-BEARING POSITION, not just a write: this runs
                        // OUTSIDE the `is_stale` branch, on converged and stale
                        // peers alike, and it is what refreshes the peer's
                        // interest TTL here — both `set_summary` and
                        // `clear_summary` end in `PeerInterest::refresh`. There
                        // is no explicit `refresh_peer_interest` on this path;
                        // the refresh is a CONSEQUENCE of the write.
                        //
                        // So moving this inside the staleness branch — which
                        // reads as a pure optimisation ("why rewrite a summary
                        // we just proved unchanged?") — silently stops
                        // refreshing every converged peer, and they age out at
                        // `INTEREST_TTL` while every test stays green. That is
                        // the #3046/#3093 bug class, which has already appeared
                        // at two other sites in this same fan-out logic (the
                        // production and sim-only converged skips, both fixed in
                        // #5055). Pinned by
                        // `summaries_arm_writes_summary_outside_staleness_branch_pin`.
                        //
                        // Bounded against OUR summary of the same contract
                        // when we have it (#5647, #5781): a peer's summary far
                        // larger than ours is not stored, because its bytes are
                        // charged to the hosting budget.
                        match their_summary {
                            Some(theirs) => {
                                op_manager.interest_manager.upsert_peer_summary_bounded(
                                    &contract,
                                    &pk,
                                    theirs,
                                    crate::ring::interest::SummaryPopulationSource::InterestSummary,
                                    our_summary.as_ref(),
                                );
                            }
                            None => {
                                // Our summary, when we computed it, sizes the
                                // contract's summary cap even if this peer sent
                                // none (#5781).
                                if let Some(ours) = our_summary.as_ref() {
                                    op_manager
                                        .interest_manager
                                        .note_own_summary(&contract, ours);
                                }
                                op_manager.interest_manager.clear_peer_summary(
                                    &contract,
                                    &pk,
                                    crate::ring::interest::SummaryMissingReason::ClearedByNoneReport,
                                )
                            }
                        }

                        if is_stale && !stale_contracts.contains(&contract) {
                            stale_contracts.push(contract);
                        }
                    }
                }
            }

            // Send current state only to the specific peer that reported a stale
            // summary. Previously this emitted BroadcastStateChange which fanned
            // out to ALL subscribers (~28 peers), causing O(peers^2) traffic when
            // many peers reported mismatches within the same heartbeat cycle.
            // The bounded, targeted emission lives in `emit_stale_peer_syncs`,
            // shared verbatim with the `SummaryDigests` arm.
            emit_stale_peer_syncs(op_manager, source, peer_key.as_ref(), stale_contracts).await;

            // Emit deferred StateConfirmed telemetry so the convergence
            // checker has up-to-date state hashes for CRDT-merged state.
            for (key, state_hash) in confirmed_states {
                if let Some(event) =
                    crate::tracing::NetEventLog::state_confirmed(&op_manager.ring, key, state_hash)
                {
                    op_manager
                        .ring
                        .register_events(either::Either::Left(event))
                        .await;
                }
            }

            // No response needed for Summaries
            None
        }

        InterestMessage::SummaryDigests { entries, .. } => {
            tracing::debug!(
                from = %source,
                entry_count = entries.len(),
                "Received SummaryDigests message"
            );

            // Hash-first half of the summary exchange (#4965).
            //
            // The peer told us what its summaries HASH to instead of shipping
            // them. For each entry we compute OUR OWN summary from actual
            // local state — exactly as the `Summaries` arm does — and compare.
            //
            // # This does not short-circuit the heal
            //
            // A digest match proves the peer's summary bytes EQUAL ours. That
            // is the same input the `Summaries` arm's staleness check gets, so
            // this arm runs that check for real rather than assuming its
            // answer: `record_summary_comparison` is called with the operands
            // it would have been called with, `summary_indicates_stale_peer`
            // is invoked, and a `true` verdict lands in the SAME
            // `emit_stale_peer_syncs` the `Summaries` arm uses. Nothing is
            // skipped on the strength of "identical summaries are never
            // stale"; that stays a property of the predicate, not an
            // assumption baked in here.
            //
            // Everything the digest CANNOT settle — differing digests, or a
            // peer holding state we don't — is answered with a
            // `SummaryRequest`, and the bytes come back as a plain
            // `Summaries` that runs the untouched original handler, including
            // its semantic (`get_state_delta`) staleness probe. Divergence
            // therefore costs one extra round trip (sub-second) against a
            // ~5-min heartbeat, and is never silently dropped. If the request
            // or its answer IS lost, the contract simply stays diverged until
            // a later heartbeat re-advertises it — the same outcome a lost
            // `Summaries` has today, not a new failure mode.
            //
            // #5238 made "a later heartbeat" materially later: the reply is
            // windowed, so re-advertisement takes up to `ceil(shared / 64)`
            // rounds rather than the very next one — on the order of an hour
            // for a peer sharing the whole of a 933-contract hosted set,
            // against 5 minutes before. Still bounded, still not a new failure
            // mode, but this sentence used to lean on a latency it no longer
            // has, so read it with that number rather than the old one.
            //
            // Telemetry note: the #4965 identical/differing counters are
            // recorded on AGREEMENT here and on ARRIVAL of the requested bytes
            // in the `Summaries` arm, so each contract is counted exactly once
            // per exchange. A request whose answer never arrives is the one
            // case that goes uncounted, biasing the ratio very slightly toward
            // "identical"; read the counters as a floor on the agreement rate,
            // not a point estimate.
            let peer_key = get_peer_key_from_addr(op_manager, source);
            let mut stale_contracts = Vec::new();
            let emit_confirmed = crate::config::SimulationIdleTimeout::is_enabled();
            let mut confirmed_states: Vec<(freenet_stdlib::prelude::ContractKey, String)> =
                Vec::new();
            let mut request_hashes: Vec<u32> = Vec::new();

            // Cloned rather than moved so `peer_key` survives for the
            // `emit_stale_peer_syncs` call below, which needs the peer's stable
            // identity to attribute the heal to a futile-repair edge. A
            // `PeerKey` wraps an x25519 `PublicKey` — a 32-byte `Copy` — so
            // this is a byte copy, not a key operation, and it happens once per
            // InterestSync message.
            if let Some(pk) = peer_key.clone() {
                // See `MAX_SUMMARY_COMPARISONS_PER_MESSAGE`: entries are
                // peer-supplied and cheap for the peer to fabricate, so
                // deduplicate by hash and process a bounded window. The window
                // starts at a random offset when the cap binds, for the same
                // starvation reason `emit_stale_peer_syncs` rotates — a
                // sender's entries arrive in contract-id order, so a fixed
                // prefix would starve the tail on every cycle forever.
                //
                // #5238: this cap was `MAX_SUMMARY_HASHES_PER_MESSAGE` (4096),
                // which bounds the MESSAGE but not the WORK — each entry costs
                // a `summary_if_hosted_or_in_use` call below, so a routine
                // heartbeat from a peer sharing hundreds of contracts ran
                // hundreds of them. This is the receiving half of the same
                // storm the send-side window closes; both legs of one
                // round-trip pay it independently.
                //
                // #5338: the ceiling that bounds the ENTRY count is now
                // `MAX_SUMMARY_ENTRIES_PER_MESSAGE`, and
                // `MAX_SUMMARY_COMPARISONS_PER_MESSAGE` bounds only the
                // entries that cost us a summarize (below). An entry whose
                // digest is `None` is settled by
                // `classify_summary_digest`'s `(_, None)` arm without
                // consulting our summary at all, so it costs no round trip
                // and charging it one was bounding the wrong thing —
                // symmetrically with the send leg, whose replies since #5338
                // may carry free entries past the summarize budget. Sized to
                // match the send ceiling exactly, so an upgraded peer's reply
                // is never truncated here.
                let mut entries = entries;
                if entries.len() > MAX_SUMMARY_ENTRIES_PER_MESSAGE {
                    let start = crate::config::GlobalRng::random_range(0..entries.len());
                    entries.rotate_left(start);
                    entries.truncate(MAX_SUMMARY_ENTRIES_PER_MESSAGE);
                }
                // #4965 agreement-rate proxy: the state-change-driven send
                // sites (proactive notification, rejection summary-back) are
                // single-entry by construction, and only `InterestsReply` (the
                // ~5-min heartbeat) is genuinely multi-entry. The emitter tag
                // is non-wire so the receiver cannot read it; this is the
                // closest available discriminator.
                //
                // It is a CONTAMINATED discriminator, and on THIS arm — the
                // digest leg — the contamination is the whole population.
                // `ChangeInterestsReply` is single-entry 100% of the time
                // (measured mean exactly 1.000, `max_entries` 1, over 418,476
                // messages on 1,284 peers; corroborated in two further
                // windows), because `broadcast_change_interests` gossips one
                // ADDED contract per message (removals, which a disconnect
                // batches, get no reply). It is ALSO version-gated to digests and
                // the fleet is past the floor, so 95-99% of its sends arrive
                // here. Meanwhile a notification ships full bytes
                // unconditionally (`send_proactive_summary_notification`), so a
                // single-entry observation on the digest leg is churn-leg or a
                // check after a subscribe (`SubscribeCheck`, #6841) BY
                // CONSTRUCTION and is not the R4b population at all — which is
                // why `SummaryObservation::digest` keeps it in separate buckets
                // rather than folding it into `*_single`. Do not read this flag
                // here as "this was a notification"; it is not, today.
                //
                // Reads `entries.len()` AFTER the ceiling above, which since
                // #5338 both reorders and truncates. For any message at or under
                // the ceiling — every message from a peer running this release —
                // that is the length the peer actually sent. An over-ceiling
                // message is classified by the truncated length instead, which
                // only affects the `single_entry` flag, and a message long
                // enough to be truncated is not single-entry either way.
                let single_entry = entries.len() == 1;
                // Dedup on the (hash, digest) PAIR, not on the hash alone.
                //
                // The sender emits one entry per CONTRACT, and two DISTINCT
                // contracts can collide on the 32-bit FNV-1a `contract_hash`
                // — `lookup_by_hash` returns a Vec precisely because that
                // happens. Deduping on hash alone dropped the second colliding
                // entry, and that is not a lost optimisation but permanent
                // silent divergence: with both local summaries byte-identical,
                // the FIRST entry's digest agrees against BOTH contracts, so
                // both record as converged while the entry carrying the
                // genuinely-diverged digest never runs. No request fires, and
                // every later heartbeat repeats it. The full-bytes `Summaries`
                // arm has no such dedup, so this was a REGRESSION for the
                // collision input class, not a pre-existing gap.
                //
                // Pinned by `colliding_contract_hashes_do_not_drop_the_second_entry`.
                let mut seen_pairs: HashSet<(u32, Option<crate::ring::interest::SummaryDigest>)> =
                    HashSet::new();
                // Separate from the pair set: the REQUEST list stays deduped by
                // hash, so N colliding entries still ask for their shared hash
                // once. That bound is what stops a collision (or a crafted
                // message) inflating the reply, and it is independent of the
                // per-entry dedup above.
                let mut requested_hashes: HashSet<u32> = HashSet::new();
                // Cache of OUR summaries for the hash CURRENTLY being
                // processed, keyed by contract. Cleared whenever the hash
                // changes (see `cached_for_hash`).
                //
                // It bounds the expensive operation. Pair-dedup (above) is
                // required for correctness but removed the incidental bound
                // hash-dedup used to provide: a peer can name ONE known hash
                // with many distinct fabricated digests, and without this each
                // pair would rerun `summary_if_hosted_or_in_use` — a
                // contract-handler round trip — for every contract matching
                // that hash, sequentially, on the loop the executor needs
                // responsive (`.claude/rules/code-style.md`, fan-out cost).
                //
                // PER-HASH, not per-message, and that scoping is the memory
                // bound. These are OWNED summary clones; a message-scoped cache
                // retains one per matched contract until the whole message
                // finishes, so a peer naming many distinct locally-hosted
                // hashes accumulates (matched contracts x summary size) —
                // hundreds of MB at the cap with River-scale summaries. That is
                // the large-value retention class `contract/executor.rs`
                // byte-bounds its own summary cache for.
                //
                // Per-hash scoping costs nothing real: distinct hashes resolve
                // to ~disjoint contract sets, so cross-hash caching never had
                // hits to give. And within one hash the skip below holds
                // processed pairs to ~2, so stopping the second pair from
                // refetching is the cache's entire job — which a per-hash cache
                // does completely. An attacker interleaving A,B,A,B to force
                // clears gains nothing either: each hash goes inert after its
                // first mismatch arms the skip.
                //
                // Retention is therefore bounded by ONE hash's contract set,
                // with no byte-budget machinery needed.
                let mut local_summaries: std::collections::HashMap<
                    ContractInstanceId,
                    Option<freenet_stdlib::prelude::StateSummary<'static>>,
                > = std::collections::HashMap::new();
                let mut cached_for_hash: Option<u32> = None;
                let mut compared_contracts: HashSet<ContractInstanceId> = HashSet::new();
                // No `one_sided_counted` set here, unlike the `Summaries` arm:
                // this arm no longer records one-sided observations at all
                // (#5153 review F2 — it double-counted against the full-bytes
                // reply that follows). Its absence is a nudge, NOT a guard: a
                // re-added recording could pass `&mut HashSet::new()` as a
                // temporary and compile fine. The actual guard is the test
                // `digest_arm_records_no_one_sided_observation`, which fails if
                // this arm regains a one-sided call.
                // WIRE-ORDER INDEPENDENCE — the invariant this grouping exists
                // to establish.
                //
                // The receiver's work must depend on the message's CONTENT, not
                // on the order the peer chose to send it in. Take the bounded,
                // pair-deduped set and GROUP IT BY HASH before doing any work,
                // so every hash is visited exactly once, contiguously.
                //
                // This is a root-cause fix, not another patch. Three separate
                // findings on this arm were all instances of peer-controlled
                // ordering: with entries walked in wire order, a peer choosing
                // an interleaving (A, B, A, B, ...) forced the per-hash cache to
                // clear and refetch on every revisit. An earlier comment here
                // argued that could not happen because "the skip arms after a
                // hash's first mismatch" — that argument was WRONG and is
                // removed: `DigestVerdict::Agree` does not set `needs_bytes`
                // (only the `NeedBytes` arm does), so a round of non-arming
                // entries leaves every hash live and revisitable.
                //
                // Grouping makes the whole class unreachable rather than
                // patching its instances, and restores both bounds at once:
                // <=1 fetch per contract per message (CPU) and retention <= one
                // hash's contract set (memory). The pair dedup, the request-list
                // hash dedup and the skip all remain — grouping does not replace
                // them, it removes the ordering freedom they were being asked to
                // absorb.
                let mut bounded: Vec<crate::message::SummaryDigestEntry> = Vec::new();
                // Distinct PAIRS that cost a summarize, matching what is
                // actually paid for — counting distinct hashes would no longer
                // bound the work now that several pairs can share a hash, and
                // counting ENTRIES would charge the free ones (#5338).
                let mut charged = 0usize;
                for entry in entries {
                    // Whether this entry can make us summarize, decided from
                    // the entry itself: an absent digest is settled by
                    // `classify_summary_digest` without our summary, so the
                    // fetch below is skipped for it. That makes this an upper
                    // bound on the round trips — never an under-count, which is
                    // the direction a budget has to err in.
                    let costs_a_summarize = entry.summary_digest.is_some();
                    if costs_a_summarize && charged >= MAX_SUMMARY_COMPARISONS_PER_MESSAGE {
                        // `continue`, not `break`: the free entries after this
                        // point still cost nothing and still carry a real
                        // repair (`clear_peer_summary`), so dropping them would
                        // discard information for no saving.
                        continue;
                    }
                    if !seen_pairs.insert((entry.hash, entry.summary_digest)) {
                        continue;
                    }
                    if costs_a_summarize {
                        charged += 1;
                    }
                    bounded.push(entry);
                }
                // Stable sort by hash: equal hashes become contiguous, and the
                // relative order WITHIN a hash is preserved, so behaviour for a
                // single hash is unchanged from before the grouping.
                bounded.sort_by_key(|e| e.hash);

                for entry in bounded {
                    // Once a hash is on the request list, further pairs naming
                    // it are inert: the full-bytes `Summaries` reply we are
                    // about to receive carries OUR summaries for ALL contracts
                    // matching the hash, so any divergence those pairs would
                    // have found is resolved there anyway.
                    //
                    // This cannot lose a heal — it defers one, to the reply that
                    // is already on its way.
                    if requested_hashes.contains(&entry.hash) {
                        continue;
                    }
                    // Drop the previous hash's summaries before moving to the
                    // next. This is the retention bound, and with the grouping
                    // above it fires exactly once per distinct hash.
                    if cached_for_hash != Some(entry.hash) {
                        local_summaries.clear();
                        cached_for_hash = Some(entry.hash);
                    }
                    crate::config::GlobalTestMetrics::note_summary_cache_size(
                        local_summaries.len(),
                    );
                    // One hash can resolve to several contracts (FNV-1a
                    // collisions), and any one of them needing bytes is enough
                    // to ask — but the hash goes on the request list at most
                    // once, so the reply cannot be inflated by collisions.
                    let mut needs_bytes = false;
                    for contract in op_manager.interest_manager.lookup_by_hash(entry.hash) {
                        if !op_manager.interest_manager.has_local_interest(&contract) {
                            continue;
                        }

                        // Our ACTUAL summary, from the same gated helper the
                        // `Summaries` arm uses (#4473). Never the cached
                        // `PeerInterest.summary`: that is our belief about the
                        // peer, and repairing a wrong belief is the entire job
                        // of this exchange.
                        //
                        // Memoized per MESSAGE (see `local_summaries`): the
                        // value cannot change while this handler runs, and
                        // re-fetching per pair is the amplification the pair
                        // dedup would otherwise open.
                        //
                        // #5338: skipped entirely when the peer advertised no
                        // digest. `classify_summary_digest` settles `(_, None)`
                        // as `PeerHasNoState` whatever our summary is, so the
                        // round trip could not change the verdict — it was pure
                        // cost, and it is what made a free entry expensive for
                        // the RECEIVER even though it was free for the sender.
                        // `emit_confirmed` (SIMULATION ONLY) keeps paying it,
                        // and that exception is load-bearing rather than
                        // decorative. `StateConfirmed` feeds the convergence
                        // checker through `EventKind::stored_state_hash()`,
                        // which `SimNetwork::check_convergence` and
                        // `check_convergence_from_logs` fold into a
                        // per-(peer, contract) latest-state map, and the direct
                        // runner enables this flag for EVERY simulation. Drop
                        // the exception and a peer's recorded hash goes stale
                        // (false divergence, flaky red) or the peer leaves
                        // `contract_states` entirely, taking the contract below
                        // the two-peer threshold the check needs — which skips
                        // it silently and passes VACUOUSLY. That second failure
                        // mode is why this stays: it makes the suite report
                        // success while checking less.
                        //
                        // #5338 removed this exception once, on a search for the
                        // literal `StateConfirmed` at the consumers. The
                        // consumption is through a generic accessor, so the
                        // string does not appear there and the search found
                        // nothing. Trace `stored_state_hash()`, not the variant
                        // name, before concluding this is unused.
                        //
                        // The cost is stated at
                        // `MAX_SUMMARY_COMPARISONS_PER_MESSAGE`: under this flag
                        // the receive leg's round trips are bounded by
                        // `MAX_SUMMARY_ENTRIES_PER_MESSAGE` instead.
                        let needs_our_summary = entry.summary_digest.is_some() || emit_confirmed;
                        let our_summary = if needs_our_summary {
                            if !local_summaries.contains_key(contract.id()) {
                                let fetched =
                                    summary_if_hosted_or_in_use(op_manager, &contract).await;
                                local_summaries
                                    .insert(*contract.id(), fetched.into_local_summary());
                                crate::config::GlobalTestMetrics::note_summary_cache_size(
                                    local_summaries.len(),
                                );
                            }
                            local_summaries
                                .get(contract.id())
                                .expect("just inserted")
                                .clone()
                        } else {
                            None
                        };

                        if emit_confirmed {
                            if let Some(ref summary) = our_summary {
                                confirmed_states.push((contract, hex::encode(summary.as_ref())));
                            }
                        }

                        match classify_summary_digest(
                            our_summary.as_ref(),
                            entry.summary_digest.as_ref(),
                        ) {
                            DigestVerdict::Agree => {
                                // The digest proves their summary bytes are
                                // ours, so hand the staleness machinery those
                                // bytes and let it decide, exactly as the
                                // `Summaries` arm would have.
                                let ours = our_summary
                                    .expect("DigestVerdict::Agree is only reachable with Some");
                                op_manager.outbound_mix.record_summary_comparison(
                                    contract.id(),
                                    ours.as_ref(),
                                    ours.as_ref(),
                                    // DIGEST leg, deliberately a separate bucket
                                    // from the full-bytes one: a notification
                                    // ships full bytes unconditionally today, so
                                    // a single-entry observation arriving here is
                                    // churn-leg or a subscribe check (#6841) by
                                    // construction and is NOT part
                                    // of the population R4b's `p` is about
                                    // (#5153 review F1).
                                    crate::node::network_bridge::outbound_message_mix::
                                        SummaryObservation::digest(single_entry),
                                    &mut compared_contracts,
                                );
                                crate::config::GlobalTestMetrics::record_summary_digest_agreement(
                                    single_entry,
                                );
                                // `None` delta verdict: there is nothing to
                                // probe. `summary_indicates_stale_peer` sees
                                // byte-equal summaries and never reaches the
                                // verdict — the same path a byte-identical
                                // `SummaryEntry` takes today.
                                let is_stale = crate::ring::interest::summary_indicates_stale_peer(
                                    &ours, &ours, None,
                                );
                                // Futile-repair detector (`crate::ring::futile_repair`).
                                // Two-sided by construction: the digest PROVED
                                // the peer's summary bytes are ours, so this
                                // settles an outstanding heal (and lifts any
                                // active quarantine) on the edge exactly as the
                                // `Summaries` arm does. `NeedBytes` deliberately
                                // records nothing: it defers to the full-bytes
                                // `Summaries` reply, which observes there, so
                                // one divergence is never counted twice.
                                //
                                // Evidence is `Verdict` by construction and NOT
                                // a shortcut: `summary_indicates_stale_peer` is
                                // called on byte-identical operands here, which
                                // short-circuits before any delta probe, so no
                                // probe budget is consulted and no default can
                                // be taken.
                                op_manager.interest_manager.record_repair_outcome(
                                    &contract,
                                    &pk,
                                    !is_stale,
                                    crate::ring::futile_repair::OutcomeEvidence::Verdict,
                                );
                                // #4952: seed the peer-summary cache so an
                                // advertised co-host does not stay a
                                // full-state broadcast target. Fact, not
                                // belief: the digest established that these
                                // bytes are what the peer holds.
                                op_manager.interest_manager.upsert_peer_summary_from(
                                    &contract,
                                    &pk,
                                    ours,
                                    crate::ring::interest::SummaryPopulationSource::DigestAgreement,
                                );
                                if is_stale && !stale_contracts.contains(&contract) {
                                    stale_contracts.push(contract);
                                }
                            }
                            DigestVerdict::PeerHasNoState => {
                                // Same handling a `SummaryEntry` with
                                // `summary_bytes: None` gets: clear-only, no
                                // entry created just to hold `None`, no heal.
                                op_manager.interest_manager.clear_peer_summary(
                                    &contract,
                                    &pk,
                                    crate::ring::interest::SummaryMissingReason::ClearedByNoneReport,
                                );
                            }
                            // Defer to the full-bytes path: the digest cannot
                            // settle this contract, so ask for the summary and
                            // let the untouched `Summaries` handler decide.
                            DigestVerdict::NeedBytes => {
                                crate::config::GlobalTestMetrics::record_summary_digest_mismatch(
                                    single_entry,
                                );
                                // R4b instrument (#5153): a genuine digest
                                // disagreement deliberately does NOT record a
                                // `summary_entries_differing` here, on either the
                                // total or the single-entry bucket. It defers to
                                // the full-bytes `Summaries` reply that the
                                // `SummaryRequest` below provokes, which observes
                                // it in the other arm — recording here as well
                                // would count one divergence twice and inflate
                                // exactly the denominator `p` is computed
                                // against. Continuity across R4b is preserved
                                // rather than lost: the reply carries one entry
                                // per requested hash, so a single-entry digest
                                // mismatch produces a single-entry reply and
                                // classifies the same way on arrival.
                                //
                                // ACCEPTED BIAS: if the `SummaryRequest` or its
                                // reply is DROPPED, this divergence is never
                                // recorded anywhere, so it pushes `p` UP by the
                                // loss rate on one round trip. Double-counting
                                // would be plain wrong arithmetic, so the
                                // deferral stays.
                                //
                                // This is NOT the only bias and `p` is NOT a
                                // ceiling — an earlier revision of this comment
                                // said it was. The contamination term runs the
                                // other way and is larger: a single-entry
                                // `SummaryRequestReply` is differing by
                                // construction, so it inflates the denominator.
                                // See `OutboundMix::record_summary_comparison`
                                // and `notification_share_bounds` for both terms
                                // and why `p` must be quoted as an interval.
                                //
                                // Also not shape-preserving under hash collision:
                                // if two locally-known contracts share one 32-bit
                                // FNV-1a hash, the reply carries TWO entries and
                                // classifies as `MultiEntry`, so the deferred
                                // observation reaches no single-entry bucket at
                                // all. Rare, and it removes rather than
                                // fabricates, but it is a third small downward
                                // path on the single-entry counters.
                                // #5153 review F2 — the one-sided recording that
                                // used to live here is REMOVED, not moved.
                                //
                                // It fired when `our_summary.is_none()` and then
                                // set `needs_bytes`, so the bytes were requested
                                // and the full-bytes `Summaries` arm observed the
                                // SAME contract again on its `(None, Some(_))`
                                // branch. Two different messages with two
                                // different per-message dedup sets, so nothing
                                // suppressed the repeat: one divergence, counted
                                // twice. That directly contradicted the
                                // no-double-count property this arm's `differing`
                                // deferral is built on, and it inflated
                                // `summary_entries_one_sided_single`, which is
                                // presented as an R4b cost input.
                                //
                                // The full-bytes arm still records it, so nothing
                                // is lost: `our_summary` is None there too, so
                                // the reply takes `(None, Some(_))` and counts
                                // exactly once. One-sided now defers exactly as
                                // `differing` already did — consistently, rather
                                // than one of the two.
                                needs_bytes = true;
                            }
                        }
                    }
                    if needs_bytes && requested_hashes.insert(entry.hash) {
                        request_hashes.push(entry.hash);
                    }
                }
            }

            // A digest-match verdict of "stale" is not expected (the predicate
            // short-circuits on equal bytes) but is honoured rather than
            // assumed away — same bounded, targeted emission as `Summaries`.
            //
            // ACCEPTED COST, stated plainly: because agreement provably never
            // heals, every heal that DOES happen on this leg now costs one
            // extra round trip — the divergence is discovered from a digest,
            // the bytes are requested, and only then does the `Summaries` arm
            // run its staleness probe and emit. Against a ~300 s heartbeat a
            // sub-second RTT is not a convergence risk, but it is a real
            // regression in heal LATENCY on the legs that ship digests, and it
            // is the price of not shipping the summary every cycle.
            emit_stale_peer_syncs(op_manager, source, peer_key.as_ref(), stale_contracts).await;

            // A contract on the mismatch path is confirmed TWICE: once here,
            // once again when the requested bytes arrive at the `Summaries`
            // arm. That is idempotent for the convergence checker by
            // construction rather than by assumption — all three consumers
            // (`testing_impl.rs:3712`, `:6535`, `simulation_integration.rs:4682`)
            // fold into `BTreeMap<contract, BTreeMap<peer, hash>>` via
            // `.insert(peer_addr, hash)`, so a repeat for the same
            // (contract, peer) overwrites with the same value — or, if our
            // state moved in between, with the newer and more correct one.
            for (key, state_hash) in confirmed_states {
                if let Some(event) =
                    crate::tracing::NetEventLog::state_confirmed(&op_manager.ring, key, state_hash)
                {
                    op_manager
                        .ring
                        .register_events(either::Either::Left(event))
                        .await;
                }
            }

            if request_hashes.is_empty() {
                // The 98.1% case: both sides already agree on every shared
                // contract and not one summary byte crossed the wire.
                None
            } else {
                // This is the ONE hash-first send with no version check, and
                // it is safe by inference rather than by gate: a
                // `SummaryRequest` is only ever emitted in reply to a
                // `SummaryDigests` we just decoded, and we only receive one
                // from a peer that chose the digest encoding — which it can
                // only do if it read OUR version as at-or-above the floor and
                // carries the variants itself. So the sender is necessarily
                // capable of decoding the reply. Gating here would be
                // redundant; NOT recording the inference would leave the next
                // reader to wonder whether it was an oversight.
                crate::config::GlobalTestMetrics::record_summary_byte_request();
                Some(InterestMessage::SummaryRequest {
                    hashes: request_hashes,
                })
            }
        }

        InterestMessage::SummaryRequest { hashes } => {
            tracing::debug!(
                from = %source,
                hash_count = hashes.len(),
                "Received SummaryRequest message"
            );

            // The peer's digest comparison could not settle these contracts,
            // so it needs the actual bytes. Answer with a plain `Summaries` —
            // ALWAYS the full-bytes form, NEVER the version-gated encoding
            // chooser the other reply sites use. (The chooser is not named
            // here on purpose: the pin test below asserts its identifier is
            // absent from this arm, and a mention in a comment would satisfy
            // that search and disarm the pin.)
            //
            // Two reasons, both load-bearing: replying with digests to a
            // request FOR bytes would loop (request → digests → request …),
            // and the requester has already established that a digest cannot
            // settle these entries. `summary_request_reply_is_always_full_bytes`
            // pins this.
            //
            // Disclosure and cost are identical to the `Interests` arm: the
            // same `get_matching_contracts` filter (so only contracts we
            // already track can be named) and the same
            // `summary_if_hosted_or_in_use` gate. Unlike the `Interests` arm
            // this registers no interest and removes none — a request is not
            // an interest advertisement. `MAX_SUMMARY_HASHES_PER_MESSAGE`
            // bounds the input so a peer cannot name an arbitrarily long hash
            // list.
            //
            // #5238: this arm now ALSO bounds the summarize loop itself, and
            // the reason is a consequence of that change rather than a new
            // policy. The previous justification for leaving it unbounded was
            // that "a peer could already force the same work by spamming
            // `Interests`, which runs the same loop" — true while the
            // `Interests` arm gave a digest-capable peer an unwindowed loop.
            // Now that BOTH forms of `Interests` are windowed, that arm is
            // strictly cheaper than this one, so leaving this one unbounded
            // would leave behind an amplification path easier than the one
            // being closed. Bounding it costs nothing in practice: a requester
            // running this release compares at most
            // `MAX_SUMMARY_COMPARISONS_PER_MESSAGE` entries, so it can never
            // ask for more hashes than this cap allows, and anything a
            // pre-upgrade peer asks for beyond it is re-requested from its next
            // heartbeat's digest comparison. Random offset, not a prefix, for
            // the tail-starvation reason the sibling arms document.
            let bounded = &hashes[..hashes.len().min(MAX_SUMMARY_HASHES_PER_MESSAGE)];
            let mut matching = op_manager.interest_manager.get_matching_contracts(bounded);
            if matching.len() > MAX_SUMMARY_COMPARISONS_PER_MESSAGE {
                let start = crate::config::GlobalRng::random_range(0..matching.len());
                matching.rotate_left(start);
                matching.truncate(MAX_SUMMARY_COMPARISONS_PER_MESSAGE);
            }
            let mut entries = Vec::with_capacity(matching.len());
            for contract in matching {
                let hash = contract_hash(&contract);
                match summary_if_hosted_or_in_use(op_manager, &contract).await {
                    SummaryProbeOutcome::NotHeld => {
                        entries.push(SummaryEntry::from_summary(hash, None));
                    }
                    SummaryProbeOutcome::Available(summary) => {
                        entries.push(SummaryEntry::from_summary(hash, Some(&summary)));
                    }
                    SummaryProbeOutcome::ShedOrFailed => {
                        // #5212: omit rather than shipping a false `None` that
                        // would clear the peer's good cached summary.
                    }
                }
            }

            if entries.is_empty() {
                None
            } else {
                // #5052/#4965: the one full-bytes send hash-first ADDS rather
                // than replaces, so it gets its own emitter arm — folded into
                // the heartbeat reply it would look like the heartbeat failing
                // to shrink, when it is the mismatch tail doing its job.
                Some(full_summaries_message(
                    entries,
                    SummariesEmitter::SummaryRequestReply,
                ))
            }
        }

        InterestMessage::ChangeInterests { added, removed } => {
            tracing::debug!(
                from = %source,
                added_count = added.len(),
                removed_count = removed.len(),
                "Received ChangeInterests message"
            );

            let peer_key = get_peer_key_from_addr(op_manager, source);

            if let Some(ref pk) = peer_key {
                op_manager
                    .interest_manager
                    .apply_peer_interest_changes(pk, &added, &removed);
                if op_manager
                    .ring
                    .connection_manager
                    .get_peer_by_pub_key(&pk.0)
                    .is_none()
                {
                    op_manager
                        .interest_manager
                        .evict_peer_interest_hash_cache(pk);
                }
            }

            // Handle removals
            if let Some(ref pk) = peer_key {
                for hash in removed {
                    // Handle hash collisions - remove interest from all matching contracts
                    for contract in op_manager.interest_manager.lookup_by_hash(hash) {
                        op_manager.interest_manager.remove_peer_interest_for(
                            &contract,
                            pk,
                            crate::ring::interest::InterestRemovalCause::ChangeInterests,
                        );
                    }
                }
            }

            // Handle additions - respond with summaries for newly shared contracts
            let mut entries = Vec::new();
            if let Some(ref pk) = peer_key {
                // #5238: deduplicate the peer-supplied hash list before doing
                // any work.
                //
                // This arm is deliberately NOT windowed — it is driven by
                // interest churn rather than by a clock, so there is no
                // guaranteed next round to rotate into and a window could defer
                // a newly-added interest indefinitely rather than by a bounded
                // number of heartbeats. That argument is recorded at the arm
                // below and it still stands.
                //
                // It is an argument against ROTATION, not against DEDUP, and
                // the two are not the same trade. A rotation window can drop a
                // new interest; a dedup set cannot, because the second and
                // later copies of a hash carry no information the first did not
                // already deliver. So dedup is free here in exactly the way a
                // window is not.
                //
                // It is worth doing because `added` is peer-supplied and long.
                // The costly part of an entry, a `summary_if_hosted_or_in_use`
                // round trip that re-enters WASM on a memo miss, is limited per
                // peer by `take_change_summary_token` below, which leaves out
                // summaries, never interests. Without dedup, copies of one hash
                // would use up that allowance, and the other contracts in the
                // message would go without their summaries.
                let mut seen_added: HashSet<u32> = HashSet::new();
                for hash in added {
                    if !seen_added.insert(hash) {
                        continue;
                    }
                    // Handle hash collisions - process all matching contracts
                    for contract in op_manager.interest_manager.lookup_by_hash(hash) {
                        // Only process if we have local interest in this contract
                        if !op_manager.interest_manager.has_local_interest(&contract) {
                            continue;
                        }

                        // Register their interest — but preserve an existing
                        // entry's `is_upstream` flag (and cached summary). A
                        // ChangeInterests "added" gossip from a peer that is
                        // ALREADY our upstream host (is_upstream = true, set when
                        // we subscribed through it — subscribe.rs / operations.rs)
                        // must NOT be downgraded to a plain downstream interest.
                        // A bare re-registration with is_upstream=false overwrites
                        // the whole PeerInterest, flipping is_upstream true -> false
                        // and wiping the delta-sync summary to None. The is_upstream
                        // clobber defeats event-driven collapse:
                        // `send_unsubscribe_upstream` locates the upstream via
                        // `is_upstream`, so after such a gossip the Unsubscribe is
                        // never sent upstream and the chain only lapses on lease
                        // expiry (~6 min stale window). This path is EVENT-DRIVEN,
                        // not periodic: `ChangeInterests` is emitted only on a 0->1
                        // interest transition (`broadcast_change_interests`); the
                        // ~5-min interest-sync heartbeat sends `Interests` (the
                        // guarded full-replace arm above), NOT `ChangeInterests`.
                        // Hitting a real upstream edge needs the upstream's own
                        // interest to lapse-and-revive so it re-emits an "added" for
                        // a contract we already hold it as upstream for — uncommon on
                        // current main (hosts renew leases unconditionally, so
                        // upstream interest does not lapse) but load-bearing under
                        // piece-D interest-gated renewal (#4642). Mirror the
                        // refresh-guard the `Interests` full-replace arm above uses.
                        // (Guarded wiring pinned by
                        // change_interests_arm_guards_register_with_refresh_pin.)
                        // One acquisition via the refresh's own bool — see
                        // `InterestManager::refresh_peer_interest` for why the
                        // `get_peer_interest(..).is_some()` form it replaces was
                        // both expensive (it clones the cached summary) and racy.
                        let is_new = if op_manager
                            .interest_manager
                            .refresh_peer_interest(&contract, pk)
                        {
                            false
                        } else {
                            op_manager.interest_manager.register_peer_interest_from(
                                &contract,
                                pk.clone(),
                                None,
                                false,
                                crate::ring::interest::InterestRegistrationSource::ChangeInterests,
                            )
                        };
                        if is_new {
                            // #4359 (MUST-FIX 1): a ChangeInterests addition
                            // makes this peer a viable broadcast target. Flush
                            // any deferred fresh-contract broadcast so a cold-id
                            // PUT that gave up with no targets reaches it.
                            op_manager
                                .flush_pending_broadcast_on_interest(&contract)
                                .await;
                        }

                        // Get our summary to send back — only for contracts we
                        // host or actively serve (see `summary_if_hosted_or_in_use`,
                        // #4473).
                        //
                        // The interest above is always recorded; only this
                        // summary is limited. This arm is driven by interest
                        // CHURN, not by a clock, so a window like the periodic
                        // arms use (#5238) has no next round to rotate into.
                        // Leaving the summary out is safe because the periodic
                        // exchange covers every shared contract, including this
                        // one now that it is registered. Omitted, not `None`:
                        // `None` says we hold no state. A contract we turn out
                        // not to hold uses a token too, since finding that out
                        // reads the state store.
                        if !op_manager.interest_manager.take_change_summary_token(pk) {
                            continue;
                        }
                        match summary_if_hosted_or_in_use(op_manager, &contract).await {
                            SummaryProbeOutcome::NotHeld => {
                                entries.push(SummaryEntry::from_summary(hash, None));
                            }
                            SummaryProbeOutcome::Available(summary) => {
                                entries.push(SummaryEntry::from_summary(hash, Some(&summary)));
                            }
                            SummaryProbeOutcome::ShedOrFailed => {
                                // #5212: omit rather than shipping a false `None`.
                            }
                        }
                    }
                }
            }

            if entries.is_empty() {
                None
            } else {
                // #5052: also built by `summary_if_hosted_or_in_use`, but driven
                // by interest CHURN rather than the heartbeat clock — a peer
                // joining or dropping interest, not a periodic tick. A different
                // thing to fix if it is the large one.
                //
                // SINGLE-entry, unlike the `InterestsReply` above — corrected
                // 2026-08-12 (#5153 review F1), where this said "also
                // multi-entry". `broadcast_change_interests` gossips one contract
                // per message, so the `entries` built above carries exactly one:
                // measured mean 1.000, `max_entries` 1, over 418,476 messages on
                // 1,284 peers. Load-bearing rather than trivia — the R4b
                // agreement-rate instrument cannot read the emitter tag and uses
                // message LENGTH as its proxy for "this was a notification", so
                // this arm is that proxy's largest contaminant.
                Some(summaries_reply_for_peer(
                    op_manager,
                    source,
                    entries,
                    SummariesEmitter::ChangeInterestsReply,
                ))
            }
        }

        InterestMessage::ResyncRequest { key } => {
            tracing::info!(
                from = %source,
                contract = %key,
                event = "resync_request_received",
                "Received ResyncRequest - peer needs full state"
            );

            // Track this for testing - high counts indicate incorrect summary caching (PR #2763)
            op_manager.interest_manager.record_resync_request_received();
            crate::config::GlobalTestMetrics::record_resync_request();

            // Delta-incompatibility signal (HQk7 resync loop): a ResyncRequest
            // arriving shortly after WE delivered a delta to this peer for
            // this contract means our delta failed to apply there. Count it
            // toward the sender-side "this contract can't take deltas" memo so
            // the broadcast path falls back to full-state sends instead of
            // recomputing doomed deltas. Runs BEFORE the rate limiters: the
            // signal is valid even when the full-state response is then
            // suppressed. See `crate::ring::delta_incompat`.
            op_manager
                .ring
                .delta_incompat
                .note_resync_request(*key.id(), source);

            // CHEAP existence check BEFORE the rate limiters (#4864 round-4 P1).
            // Both limiter buckets allocate a slot (vacant-at-capacity) BEFORE any
            // existence check, so a peer spraying bogus contract keys could
            // exhaust the strictly-capped limiter maps and then DENY new legit
            // (peer, contract) keys (fail-closed → no response). A cheap
            // state-presence probe rejects unknown contracts before they can touch
            // a limiter slot. The ASYNC variant (#4864 round-5) keeps the redb
            // synchronous point-lookup fast-path AND adds a real SQLite EXISTS
            // probe, so the gate is backend-agnostic (the sync probe was a no-op
            // on sqlite builds, reopening the hole there). (A known contract whose
            // state we can no longer fetch a moment later still bails at
            // get_contract_state below, but only after passing this gate plus the
            // rate limits.)
            if !op_manager.ring.contract_state_present_async(&key).await {
                tracing::debug!(
                    from = %source,
                    contract = %key,
                    event = "resync_response_no_state",
                    "ResyncRequest for a contract we have no state for — not responding (pre-limiter existence check)"
                );
                return None;
            }

            // Rate-limit the full-state response per (peer, contract) (#4861).
            // This is the mixed-version-rollout guard: a not-yet-upgraded peer
            // that still emits unlimited ResyncRequests must not be able to make
            // this (upgraded) node full-state-reply in a loop. When suppressed,
            // simply don't respond — the requester will retry later.
            if !op_manager
                .ring
                .resync_response_limiter
                .check_and_record((source, *key.id()))
            {
                crate::config::GlobalTestMetrics::record_resync_response_suppressed_per_peer();
                tracing::debug!(
                    from = %source,
                    contract = %key,
                    event = "resync_response_suppressed",
                    "ResyncResponse suppressed by per-(peer, contract) rate limit"
                );
                return None;
            }

            // GLOBAL per-contract cap, checked AFTER the per-peer limit (#4861).
            // Per-(peer, contract) alone is insufficient: production saw ~45
            // distinct requester IPs drive ~9,733 full-state responses/day for
            // one forked contract. This bounds a single contract's total
            // resync-response cost (~12/min) regardless of requester count.
            if !op_manager
                .ring
                .resync_response_global_limiter
                .check_and_record(*key.id())
            {
                crate::config::GlobalTestMetrics::record_resync_response_suppressed_global();
                tracing::debug!(
                    from = %source,
                    contract = %key,
                    event = "resync_response_suppressed_global",
                    "ResyncResponse suppressed by global per-contract rate limit"
                );
                return None;
            }

            // Clear cached summary for this peer
            let peer_key = get_peer_key_from_addr(op_manager, source);
            if let Some(ref pk) = peer_key {
                op_manager.interest_manager.clear_peer_summary(
                    &key,
                    pk,
                    crate::ring::interest::SummaryMissingReason::ClearedByResync,
                );
            }

            // Get PeerKeyLocation for telemetry
            let from_peer = op_manager.ring.connection_manager.get_peer_by_addr(source);

            // Emit telemetry for ResyncRequest received
            if let Some(ref from_pkl) = from_peer {
                if let Some(event) = crate::tracing::NetEventLog::resync_request_received(
                    &op_manager.ring,
                    key,
                    from_pkl.clone(),
                ) {
                    op_manager
                        .ring
                        .register_events(either::Either::Left(event))
                        .await;
                }
            } else {
                tracing::debug!(
                    contract = %key,
                    source = %source,
                    "ResyncRequest telemetry skipped: peer lookup failed"
                );
            }

            // Fetch current state from store
            let state = get_contract_state(op_manager, &key).await;
            let Some(state) = state else {
                tracing::warn!(
                    contract = %key,
                    "ResyncRequest for contract we don't have state for"
                );
                return None;
            };

            // Fetch our summary (serving a peer's ResyncRequest — relay-tier).
            let summary =
                get_contract_summary(op_manager, &key, crate::contract::Priority::NetworkRelay)
                    .await;
            let Some(summary) = summary else {
                tracing::warn!(
                    contract = %key,
                    "ResyncRequest for contract we can't compute summary for"
                );
                return None;
            };

            tracing::info!(
                to = %source,
                contract = %key,
                state_size = state.as_ref().len(),
                summary_size = summary.as_ref().len(),
                event = "resync_response_sent",
                "Sending ResyncResponse with full state"
            );

            // Emit telemetry for ResyncResponse sent
            if let Some(ref to_pkl) = from_peer {
                if let Some(event) = crate::tracing::NetEventLog::resync_response_sent(
                    &op_manager.ring,
                    key,
                    to_pkl.clone(),
                    state.as_ref().len(),
                ) {
                    op_manager
                        .ring
                        .register_events(either::Either::Left(event))
                        .await;
                }
            }

            Some(InterestMessage::ResyncResponse {
                key,
                state_bytes: state.as_ref().to_vec(),
                summary_bytes: summary.as_ref().to_vec(),
            })
        }

        InterestMessage::ResyncResponse {
            key,
            state_bytes,
            summary_bytes,
        } => {
            tracing::info!(
                from = %source,
                contract = %key,
                state_size = state_bytes.len(),
                event = "resync_response_received",
                "Received ResyncResponse with full state"
            );

            // #4864 round-8 (Codex P1): CORRELATE with an outstanding ResyncRequest
            // WE sent to this peer for this contract, BEFORE touching the contract
            // handler. The apply below runs a full-state WASM merge that is
            // deliberately NOT backoff-gated, so an unsolicited or replayed
            // ResyncResponse would burn up to a full WASM budget per message,
            // bypassing every emitter-side gate (those only bound OUR requests).
            // `consume` require-and-consumes a matching (contract, source) entry;
            // consume-on-first-match makes replay dead, and a stale (TTL-expired)
            // or absent entry drops the response without running WASM. Mixed-version
            // safe: an old peer only ever answers OUR request, so a legit response
            // always has an entry unless it arrived past its deadline (60s plus
            // its own transfer time at the transport's slowest stream rate,
            // #6582; anti-entropy heals that corner).
            if !op_manager.ring.outstanding_resync_requests.consume(
                *key.id(),
                source,
                (state_bytes.len() + summary_bytes.len()) as u64,
            ) {
                crate::config::GlobalTestMetrics::record_resync_response_unsolicited();
                tracing::debug!(
                    from = %source,
                    contract = %key,
                    event = "resync_response_unsolicited",
                    "ResyncResponse with no matching outstanding request — dropping \
                     without applying (unsolicited, replayed, or TTL-expired)"
                );
                return None;
            }

            // Guard against concurrent eviction between `ResyncRequest` emit (or
            // `consume`) and `UpdateQuery`: applying state to an already-evicted
            // contract would either bump its state_generation (blocking disk
            // reclamation in `RuntimePool::remove_contract`) or fail with
            // missing parameters and upsert a stale peer summary.
            if !op_manager.ring.may_merge_relayed_update(&key) {
                tracing::debug!(
                    from = %source,
                    contract = %key,
                    event = "resync_dropped_unhosted",
                    "ResyncResponse dropped: contract is no longer hosted or in use"
                );
                return None;
            }

            // Deliberately NOT gated by the applied-payload record
            // (`crate::ring::applied_payloads`) either. This node requested
            // this response because its state differs from the sender's, and a
            // quiet sender re-sends the same bytes every round: skipping them
            // because an earlier merge of the same bytes was recorded could
            // leave the divergence in place. Pinned behaviourally by
            // `resync_response_applies_even_when_its_bytes_are_recorded`.
            //
            // Apply the full state using an update.
            //
            // This full-state WASM merge is deliberately NOT gated by the
            // merge-failure backoff (#4861): unlike the broadcast drivers, the
            // resync path is already double-bounded — the emitter-side per- and
            // per-(peer,contract) + global rate limits throttle how often
            // ResyncRequests (and thus these responses) are produced at all, and
            // epoch preemption caps the cost of each individual merge. Gating it
            // here would also risk suppressing a genuine heal.
            let state = freenet_stdlib::prelude::State::from(state_bytes.clone());
            let update_data = freenet_stdlib::prelude::UpdateData::State(state);

            // Send to contract handler
            use crate::contract::ContractHandlerEvent;
            let coverage = op_manager.register_local_write(&key);
            match op_manager
                .notify_contract_handler(ContractHandlerEvent::UpdateQuery {
                    key,
                    data: update_data.into(),
                    related_contracts: Default::default(),
                })
                .await
            {
                Ok(ContractHandlerEvent::UpdateResponse {
                    new_value: Ok(_),
                    state_changed: true,
                    ..
                }) => {
                    coverage.keep();
                    // NOTE (#4861): deliberately do NOT reset the merge-failure
                    // backoff here. A full-state resync apply "succeeds" (even
                    // with changed=true) merely by REPLACING the local state — it
                    // proves nothing about convergence. In the observed semantic
                    // fork-oscillation poison class, two stable divergent states
                    // reject each other's deltas and every resync apply just
                    // flips the node to the other fork (~1 cycle/min forever); if
                    // that reset the backoff, the backoff would never trip and the
                    // storm would continue. The backoff is reset ONLY by a
                    // genuine successful DELTA merge in the broadcast driver —
                    // full-state merges (streaming broadcast included) never
                    // reset, since they carry the same fork-flip ambiguity. See
                    // the source-scrape pin
                    // `resync_apply_does_not_reset_merge_backoff`.
                    //
                    // BUT this CHANGED apply advances the state, which
                    // invalidates the failed-payload MEMO's premise (a delta that
                    // failed against the old state may be valid against the new
                    // one) — clear ONLY the memo (#4864 round-4 P2). Gated on
                    // `state_changed: true` (#4864 round-5 item 8): the executor
                    // returns `UpdateResponse { state_changed: false }` for a
                    // redundant no-op apply (CurrentWon / NoChange-with-fetch),
                    // and invalidating on THOSE would needlessly re-admit
                    // known-bad payloads without a real state advance. This is NOT
                    // a backoff reset: no cooldown channel is touched, so the
                    // strictly-delta-only no-reset doctrine and the
                    // `resync_apply_does_not_reset_merge_backoff` pin (which
                    // forbids a backoff reset from any node.rs site) both still
                    // hold — `invalidate_payload_memo` is a distinct method that
                    // clears only the memo, never a cooldown.
                    op_manager
                        .ring
                        .merge_backoff
                        .invalidate_payload_memo(key.id());
                    tracing::info!(
                        from = %source,
                        contract = %key,
                        event = "resync_applied",
                        changed = true,
                        "ResyncResponse state applied successfully"
                    );
                }
                Ok(ContractHandlerEvent::UpdateResponse {
                    new_value: Ok(_),
                    state_changed: false,
                    ..
                })
                | Ok(ContractHandlerEvent::UpdateNoChange { .. }) => {
                    // A no-op resync apply (CurrentWon / NoChange — the executor
                    // returns either `UpdateResponse { state_changed: false }` or
                    // `UpdateNoChange`) did NOT advance the state. As above
                    // (#4861) it is not a convergence signal, so it must not reset
                    // the backoff — AND it is not a memo-invalidation either
                    // (#4864 round-5 item 8): the failed-payload memo's premise
                    // still holds when the state did not change, so
                    // `invalidate_payload_memo` is deliberately NOT called here,
                    // and the log field is honestly `changed = false`.
                    tracing::info!(
                        from = %source,
                        contract = %key,
                        event = "resync_applied",
                        changed = false,
                        "ResyncResponse state unchanged (already had this state)"
                    );
                }
                Ok(ContractHandlerEvent::UpdateResponse {
                    new_value: Err(err),
                    ..
                }) if err.is_missing_contract_parameters() => {
                    tracing::warn!(
                        from = %source,
                        contract = %key,
                        event = "resync_missing_params",
                        error = %err,
                        "ResyncResponse failed due to missing contract parameters; triggering auto-fetch if in use"
                    );
                    if op_manager.ring.contract_in_use(&key) {
                        op_manager.try_auto_fetch_contract(
                            &key,
                            source,
                            crate::operations::update::AutoFetchReason::InboundRelay,
                        );
                    }
                    // Do not upsert the sender's summary when apply failed.
                    return None;
                }
                Ok(ContractHandlerEvent::UpdateResponse {
                    new_value: Err(err),
                    ..
                }) => {
                    if err.is_contract_exec_rejection()
                        && !err.is_contract_queue_full()
                        && !err.is_scheduler_timeout()
                    {
                        let class = if err.is_wasm_timeout() {
                            crate::ring::merge_backoff::MergeFailureClass::Timeout
                        } else {
                            crate::ring::merge_backoff::MergeFailureClass::Invalid
                        };
                        let payload_hash =
                            crate::ring::merge_backoff::merge_payload_hash(false, &state_bytes);
                        op_manager.ring.merge_backoff.record_failure(
                            key.id(),
                            source,
                            class,
                            payload_hash,
                        );
                    }
                    tracing::debug!(
                        from = %source,
                        contract = %key,
                        event = "resync_failed",
                        error = %err,
                        "ResyncResponse update failed"
                    );
                    // Do not upsert the sender's summary when apply failed.
                    return None;
                }
                Ok(other) => {
                    // Display, not Debug, for `other` so nested anyhow chains
                    // stay single-line under saturation (issue #4251).
                    tracing::debug!(
                        from = %source,
                        contract = %key,
                        event = "resync_failed",
                        response = %other,
                        "Unexpected response to resync update"
                    );
                    return None;
                }
                Err(e) => {
                    tracing::error!(
                        from = %source,
                        contract = %key,
                        event = "resync_failed",
                        error = %e,
                        "Failed to apply resync state"
                    );
                    return None;
                }
            }

            // Update the peer's summary in our interest tracker
            let peer_key = get_peer_key_from_addr(op_manager, source);
            if let Some(pk) = peer_key {
                let summary = freenet_stdlib::prelude::StateSummary::from(summary_bytes);
                // #4952: upsert — a ResyncResponse sender self-reported the
                // summary of the full state it just shipped us; seed it even
                // when we don't interest-track that co-host.
                op_manager.interest_manager.upsert_peer_summary_from(
                    &key,
                    &pk,
                    summary,
                    crate::ring::interest::SummaryPopulationSource::ResyncResponse,
                );
            }

            // No response needed
            None
        }

        InterestMessage::InterestsDigest { digest, count } => {
            tracing::debug!(
                from = %source,
                count,
                digest = format_args!("{digest:#018x}"),
                "Received InterestsDigest message"
            );
            let peer_key = get_peer_key_from_addr(op_manager, source);
            let Some(ref pk) = peer_key else {
                tracing::debug!(
                    from = %source,
                    "InterestsDigest from unknown peer; ignoring"
                );
                return None;
            };
            if !op_manager
                .interest_manager
                .try_allow_interests_digest_reply(pk)
            {
                tracing::debug!(
                    from = %source,
                    "InterestsDigest throttled by per-peer rate limit"
                );
                return None;
            }
            if op_manager
                .ring
                .connection_manager
                .get_peer_by_pub_key(&pk.0)
                .is_none()
            {
                op_manager
                    .interest_manager
                    .evict_peer_interest_hash_cache(pk);
                return None;
            }
            if let Some(cached_view) = op_manager
                .interest_manager
                .matching_peer_interest_hashes(pk, digest, count)
            {
                return handle_peer_interests_hashes(
                    op_manager,
                    source,
                    peer_key,
                    PeerHashesInput::Cached(&cached_view),
                )
                .await;
            }
            tracing::debug!(
                from = %source,
                count,
                "InterestsDigest missed or mismatched cached view; requesting full Interests"
            );
            Some(InterestMessage::InterestsRequest)
        }

        InterestMessage::InterestsRequest => {
            let peer_key = get_peer_key_from_addr(op_manager, source);
            let Some(ref pk) = peer_key else {
                tracing::debug!(
                    from = %source,
                    "InterestsRequest from unknown peer; ignoring"
                );
                return None;
            };
            if !op_manager
                .interest_manager
                .try_allow_interests_request_reply(pk)
            {
                tracing::debug!(
                    from = %source,
                    "InterestsRequest throttled by per-peer rate limit"
                );
                return None;
            }
            if op_manager
                .ring
                .connection_manager
                .get_peer_by_pub_key(&pk.0)
                .is_none()
            {
                op_manager
                    .interest_manager
                    .evict_peer_interest_hash_cache(pk);
                return None;
            }
            let hashes = op_manager.interest_manager.get_all_interest_hashes();
            tracing::debug!(
                from = %source,
                hash_count = hashes.len(),
                "Responding to InterestsRequest with full Interests"
            );
            Some(InterestMessage::Interests { hashes })
        }
    }
}

/// Borrowed peer interest-hash set passed into [`handle_peer_interests_hashes`].
/// `Cached` avoids allocating a temporary `HashSet<u32>` on the `InterestsDigest`
/// hit path by using binary search over the sorted cached slice (#5157).
enum PeerHashesInput<'a> {
    Raw(&'a [u32]),
    Cached(&'a crate::ring::interest::PeerInterestHashView),
}

/// Shared handler body for `InterestMessage::Interests` and a matched
/// `InterestMessage::InterestsDigest` (#5157): performs full-replace stale
/// removal, refreshes TTLs for every shared contract, and builds the bounded
/// rotating summary reply.
async fn handle_peer_interests_hashes(
    op_manager: &Arc<OpManager>,
    source: SocketAddr,
    peer_key: Option<crate::ring::interest::PeerKey>,
    hashes: PeerHashesInput<'_>,
) -> Option<crate::message::InterestMessage> {
    use crate::message::{SummariesEmitter, SummaryEntry};
    use crate::ring::interest::contract_hash;

    // Full-replace semantics: the incoming hashes represent the peer's
    // complete interest set. Remove entries for contracts whose hash is
    // NOT in the incoming set, then register/refresh the rest.
    if let Some(ref pk) = peer_key {
        let current_contracts = op_manager.interest_manager.get_contracts_for_peer(pk);

        // Hash collisions (FNV-1a u32) can cause a stale entry to survive if
        // its hash collides with a live one. This is the safe direction (false
        // negatives on removal, not false positives) and rare in practice.
        let mut removed = 0usize;
        match hashes {
            PeerHashesInput::Cached(view) => {
                for contract in &current_contracts {
                    let h = contract_hash(contract);
                    if !view.contains(h) {
                        op_manager.interest_manager.remove_peer_interest_for(
                            contract,
                            pk,
                            crate::ring::interest::InterestRemovalCause::InterestsReplace,
                        );
                        removed += 1;
                    }
                }
            }
            PeerHashesInput::Raw(raw) => {
                let incoming_hashes: std::collections::HashSet<u32> = raw.iter().copied().collect();
                for contract in &current_contracts {
                    let h = contract_hash(contract);
                    if !incoming_hashes.contains(&h) {
                        op_manager.interest_manager.remove_peer_interest_for(
                            contract,
                            pk,
                            crate::ring::interest::InterestRemovalCause::InterestsReplace,
                        );
                        removed += 1;
                    }
                }
            }
        }
        if removed > 0 {
            tracing::debug!(
                from = %source,
                removed,
                "Full-replace: removed stale interest entries"
            );
        }
    }

    // Find contracts we share interest in
    let matching = match hashes {
        PeerHashesInput::Cached(view) => op_manager
            .interest_manager
            .get_matching_contracts_sorted(view.hashes()),
        PeerHashesInput::Raw(raw) => op_manager.interest_manager.get_matching_contracts(raw),
    };

    // #5155: resolve the wire form BEFORE building anything, and take exactly
    // one reading of the version gate (see `summary_reply_form`). The form
    // decides the encoding and whether a byte budget applies; since #5238 both
    // forms are windowed.
    let form = summary_reply_form(op_manager, source);

    // Positions in `matching` whose summaries this reply carries, in the order
    // they are charged against the caps.
    //
    // A bounded window that rotates from where the last reply to this peer
    // stopped, so successive rounds cover the whole set instead of re-sending
    // the same prefix forever. The resume point is derived from the last
    // contract id covered rather than a stored index, which survives contract
    // churn between rounds (see `first_index_after`).
    //
    // #5238: the digest path is windowed too because every entry of either
    // form costs one `summary_if_hosted_or_in_use` call to produce.
    //
    // #5338: the cap counts entries that COST a summarize call, and the window
    // is walked up to `MAX_SUMMARY_ENTRIES_PER_MESSAGE` candidate positions to
    // fill it (unhosted tracked contracts return `SummaryProbeOutcome::NotHeld`
    // through the in-memory gate at zero CPU cost).
    let summarize_cap = match form {
        SummaryReplyForm::Digests => MAX_DIGEST_SUMMARIES_PER_REPLY,
        SummaryReplyForm::FullBytes => MAX_FALLBACK_SUMMARIES_PER_REPLY,
    };
    // #5338: keyed by the peer's stable transport key, not by its ephemeral
    // address. Without a resolvable key, fall back to a fresh random offset.
    let window = {
        let start = peer_key.as_ref().map_or_else(
            || {
                if matching.is_empty() {
                    0
                } else {
                    crate::config::GlobalRng::random_range(0..matching.len())
                }
            },
            |pk| {
                op_manager
                    .interest_manager
                    .begin_summary_window(pk, &matching)
            },
        );
        crate::ring::interest::rotation_window_indices(
            matching.len(),
            start,
            MAX_SUMMARY_ENTRIES_PER_MESSAGE,
        )
    };

    // Register/refresh peer interest for EVERY shared contract, not just the
    // ones this round summarizes. The rotation bounds what we advertise;
    // interest bookkeeping decides who is a viable broadcast target, and
    // rotating it would drop this peer out of the broadcast set for whatever
    // fell outside the window.
    if let Some(ref pk) = peer_key {
        for contract in &matching {
            // Refresh TTL for existing entries (preserves cached summary).
            // Only register new interest if this is a genuinely new entry;
            // otherwise register_peer_interest would overwrite the cached
            // summary with None, defeating delta optimization. Uses a single
            // acquisition via `refresh_peer_interest` to avoid cloning the
            // cached summary per heartbeat.
            if !op_manager
                .interest_manager
                .refresh_peer_interest(contract, pk)
            {
                let is_new = op_manager.interest_manager.register_peer_interest_from(
                    contract,
                    pk.clone(),
                    None, // New entry; summary arrives in their Summaries response
                    false,
                    crate::ring::interest::InterestRegistrationSource::Interests,
                );
                if is_new {
                    // #4359 (MUST-FIX 1): an Interests-sync registration makes
                    // this peer a viable broadcast target. Flush any deferred
                    // fresh-contract broadcast so a cold-id PUT reaches it.
                    op_manager
                        .flush_pending_broadcast_on_interest(contract)
                        .await;
                }
            }
        }
    }

    // Build the summaries this reply carries, in rotation order. Sized to the
    // window, not `summarize_cap`, because free entries also go into `entries`
    // (#5338 review D).
    let mut entries = Vec::with_capacity(window.len());
    let mut summary_bytes_used = 0usize;
    let mut last_covered: Option<ContractInstanceId> = None;
    // Positions visited in this window (including entries omitted on
    // `ShedOrFailed`), passed to `record_summary_cursor` so a shed contract
    // advances the rotation cursor instead of stalling it (#5181, #5212).
    let mut covered = 0usize;
    // Entries that cost a `summary_if_hosted_or_in_use` round trip (#5338).
    let mut summarized = 0usize;
    for &index in &window {
        // Checked BEFORE the entry so we stop on the round trip that would
        // breach the budget instead of making it first.
        if summarized >= summarize_cap {
            break;
        }
        let contract = matching[index];
        // #5155 byte budget: retrospective check so the first entry always goes
        // out and a single large summary cannot stall the rotation behind it.
        // `entries.is_empty()` is load-bearing belt-and-braces so a future edit
        // charging skipped entries cannot produce an empty reply.
        if form == SummaryReplyForm::FullBytes
            && !entries.is_empty()
            && summary_bytes_used >= MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY
        {
            break;
        }
        let hash = contract_hash(&contract);
        // Only summarize contracts we host or actively serve (#4473).
        let probe = summary_if_hosted_or_in_use(op_manager, &contract).await;
        // Charged from the probe's own report of what it did, never re-derived
        // from whether a summary came back: a shed/failed round trip still cost
        // a contract-handler trip and MUST be charged (#5338), while its entry
        // is omitted rather than shipping a false `None` (#5212).
        match probe {
            SummaryProbeOutcome::NotHeld => {
                entries.push(SummaryEntry::from_summary(hash, None));
            }
            SummaryProbeOutcome::Available(summary) => {
                summarized += 1;
                summary_bytes_used += summary.as_ref().len();
                entries.push(SummaryEntry::from_summary(hash, Some(&summary)));
            }
            SummaryProbeOutcome::ShedOrFailed => {
                summarized += 1;
            }
        }
        covered += 1;
        last_covered = Some(*contract.id());
    }

    // Advance the rotation to what was actually covered, recording the covered
    // count alongside the last id (#5181, #5238, #5313, #5338) keyed by peer
    // pubkey so NAT port changes preserve rotation progress. Accepted
    // imprecisions (send-attempt advance, concurrent duplicate rounds,
    // byte-budget cut differences, churn, peer-chosen set size) can end a
    // cycle early but never permanently skip a contract because the window
    // wraps.
    if let (Some(pk), Some(last)) = (peer_key.as_ref(), last_covered) {
        op_manager
            .interest_manager
            .record_summary_cursor(pk, last, covered, &matching);
    }

    if entries.is_empty() {
        None
    } else {
        Some(summaries_reply_in_form(
            form,
            entries,
            SummariesEmitter::InterestsReply,
        ))
    }
}

/// Get the contract state from the state store.
async fn get_contract_state(
    op_manager: &Arc<OpManager>,
    key: &freenet_stdlib::prelude::ContractKey,
) -> Option<freenet_stdlib::prelude::WrappedState> {
    get_contract_state_by_id(op_manager, key.id())
        .await
        .map(|(_, state)| state)
}

/// Get the contract state by instance ID, returning both the full `ContractKey` and state.
///
/// Used for proactive state sync when proximity cache discovers overlapping contracts,
/// where we only have a `ContractInstanceId` (not a full `ContractKey`).
async fn get_contract_state_by_id(
    op_manager: &Arc<OpManager>,
    instance_id: &freenet_stdlib::prelude::ContractInstanceId,
) -> Option<(
    freenet_stdlib::prelude::ContractKey,
    freenet_stdlib::prelude::WrappedState,
)> {
    use crate::contract::ContractHandlerEvent;

    match op_manager
        .notify_contract_handler(ContractHandlerEvent::GetQuery {
            instance_id: *instance_id,
            return_contract_code: false,
        })
        .await
    {
        Ok(ContractHandlerEvent::GetResponse {
            key: Some(key),
            response: Ok(store_response),
        }) => store_response.state.map(|state| (key, state)),
        Ok(ContractHandlerEvent::GetResponse {
            response: Err(e), ..
        }) => {
            tracing::warn!(
                contract = %instance_id,
                error = %e,
                "Failed to get contract state by instance id"
            );
            None
        }
        _ => None,
    }
}

/// Get the contract state summary using the contract's summarize_state method.
///
/// `priority` lets the periodic interest-sync path issue the summarize at
/// [`Priority::Background`](crate::contract::Priority::Background) so the
/// post-#4473 residual summarize load never starves client work (#4534), while
/// relay/resync callers keep the default `NetworkRelay` precedence.
async fn get_contract_summary(
    op_manager: &OpManager,
    key: &freenet_stdlib::prelude::ContractKey,
    priority: crate::contract::Priority,
) -> Option<freenet_stdlib::prelude::StateSummary<'static>> {
    use crate::contract::ContractHandlerEvent;

    match op_manager
        .notify_contract_handler_prioritized(
            ContractHandlerEvent::GetSummaryQuery { key: *key },
            priority,
        )
        .await
    {
        Ok(ContractHandlerEvent::GetSummaryResponse {
            summary: Ok(summary),
            ..
        }) => Some(summary),
        Ok(ContractHandlerEvent::GetSummaryResponse {
            summary: Err(e), ..
        }) => {
            // Fires repeatedly when the executor queue is saturated for a hot
            // contract (issue #4251). Demoted to debug because the actionable
            // signal is the queue saturation itself, not the per-summary
            // failure.
            tracing::debug!(
                contract = %key,
                error = %e,
                "Failed to get contract summary"
            );
            None
        }
        _ => None,
    }
}

/// Compute our summary for `key` for interest-sync, but ONLY if we host it or
/// are actively serving it (a live local-client or downstream subscriber);
/// otherwise return [`SummaryProbeOutcome::NotHeld`] without touching the
/// contract-handling loop (or [`SummaryProbeOutcome::ShedOrFailed`] when the
/// background summarize ran and was shed or failed, #5212).
///
/// A node can carry *interest* in a contract it neither hosts nor serves —
/// phantom interest advertised by peers in the InterestSync heartbeat, e.g. the
/// after-effect of the placement migration (#4404). It has no local state to
/// advertise for such a contract, yet the old code issued a `GetSummaryQuery`
/// for it on every heartbeat from every connected peer. Each query is a
/// round-trip on the single-threaded `contract_handling` loop that returns
/// "state not found" (uncached) every time. Measured on `technic`: ~40
/// summarize/sec across ~69 such phantom contracts while taking <10 real
/// UPDATEs/hour — a ~4,000× amplification that saturated the loop (starving
/// real GET/PUT/UPDATE on relays; feeding the #4145 notification-channel
/// saturation on gateways). #4473.
///
/// Gating on `(is_hosting_contract || contract_in_use)` alone proved
/// insufficient (#4610): the inbound relay-SUBSCRIBE / placement-migration path
/// marks a contract `is_hosting`/`contract_in_use` (a downstream subscriber
/// renewal) WITHOUT its state ever being fetched and stored, so ~655 "phantom"
/// (interested-but-stateless) contracts still passed the gate and drove the
/// `summarize_contract_state` storm back to ~70-80/sec (#4440 root cause). The
/// gate therefore ALSO requires `contract_state_present` — actual state in the
/// on-disk store — which is the only signal that distinguishes a phantom from a
/// contract we can really summarize:
/// - Phantom contracts (the storm) have no stored state, so they are skipped.
/// - A subscribed contract we hold keeps its state ON DISK: under normal
///   `AtCapacity` pressure `evict_over_budget` orders it LAST (shed only as a
///   last resort when nothing with fewer subscribers is eligible), so while any
///   fewer-subscriber contract exists it is retained and `contract_state_present`
///   stays true, and it KEEPS summarizing — which is why the gate reads the
///   state store, not the in-memory hosting cache. In the all-subscribed
///   last-resort extreme where it IS shed, `teardown_evicted_in_use_contract`
///   clears its subscription state so `contract_in_use` is false and
///   `reclaim_evicted_contract` deletes the disk state — at which point it is no
///   longer held and correctly stops summarizing.
/// - The moment a contract's state is fetched/stored it summarizes again — no
///   loss of proactive repair for any contract we genuinely hold.
async fn summary_if_hosted_or_in_use(
    op_manager: &OpManager,
    key: &freenet_stdlib::prelude::ContractKey,
) -> SummaryProbeOutcome {
    if op_manager.ring.should_summarize_or_broadcast(key) {
        // Periodic interest-sync summarize: best-effort background work, so it
        // yields the contract loop to client/relay traffic (#4534 / #4473).
        match get_contract_summary(op_manager, key, crate::contract::Priority::Background).await {
            Some(summary) => SummaryProbeOutcome::Available(summary),
            None => SummaryProbeOutcome::ShedOrFailed,
        }
    } else {
        SummaryProbeOutcome::NotHeld
    }
}

/// Three-way outcome of one [`summary_if_hosted_or_in_use`] call (#5338, #5212).
///
/// The outcome and whether a round trip ran are encoded together on purpose
/// (#5338). The rotation window exists to bound the number of contract-handler
/// round trips a reply makes, so its budget must be charged from this enum
/// rather than re-derived by the caller from `Option::is_none()`, which
/// conflated "the gate declined, nothing was spent" (`NotHeld`) with "the round
/// trip ran and came back empty" (`ShedOrFailed`). See the "metric describing a
/// filtering decision" entry in `.claude/rules/bug-prevention-patterns.md` for
/// the general shape and the three wrong counts it produced last time.
///
/// Separately (#5212), reply producers (`Interests`, `InterestsDigest`,
/// `SummaryRequest`, `ChangeInterests`) MUST omit `ShedOrFailed` entries rather
/// than shipping `None`, which on the wire means "I have no state" and clears
/// good cached summaries at every neighbor (`ClearedByNoneReport`).
///
/// For the population this matters for (a contract we track only because a peer
/// registered interest in it), the gate really is pure in-memory work:
/// `should_summarize_or_broadcast` is
/// `(is_hosting_contract || contract_in_use) && contract_state_present`, and
/// `&&` short-circuits, so a contract that is neither hosted nor in use never
/// reaches the state-store lookup at all. It costs two map reads.
///
/// The one declining class that DOES pay a state-store lookup (in memory on redb) is the
/// hosted-or-in-use contract with no stored state (the #4610 phantom), which is
/// a small population by construction and still makes no contract-handler round
/// trip and runs no WASM, which is the cost the budget is sized against.
///
/// This paragraph is load-bearing for anyone retuning
/// [`MAX_SUMMARY_ENTRIES_PER_MESSAGE`], which is why it is stated precisely
/// rather than hedged. An earlier version of it claimed the gate was "not
/// literally free" because of that state-store lookup, without noting the
/// short-circuit, and a comment that overstates what walking past a free entry
/// costs is an invitation to tighten the ceiling in order to buy back a cost
/// that is not there. The costs that ceiling really rations are on the RECEIVE
/// side and on the wire; see the constant.
#[must_use]
enum SummaryProbeOutcome {
    /// Gate declined (`!should_summarize_or_broadcast`): no contract-handler
    /// round trip ran; we hold no state for this contract.
    NotHeld,
    /// Gate passed and the contract-handler round trip returned our summary.
    Available(freenet_stdlib::prelude::StateSummary<'static>),
    /// Gate passed and the contract-handler round trip ran, but summarize was
    /// shed under load or failed. Reply producers MUST omit the entry rather
    /// than shipping a false `None` (#5212).
    ShedOrFailed,
}

impl SummaryProbeOutcome {
    /// Extract our local summary for RECEIVE/comparison callers (`Summaries`,
    /// `SummaryDigests`), where `NotHeld` and `ShedOrFailed` both mean "no
    /// local summary available to compare against".
    ///
    /// NEVER call this in a reply producer (`Interests`, `InterestsDigest`,
    /// `SummaryRequest`, `ChangeInterests`): collapsing `ShedOrFailed` into
    /// `None` would reintroduce #5212.
    fn into_local_summary(self) -> Option<freenet_stdlib::prelude::StateSummary<'static>> {
        match self {
            Self::Available(summary) => Some(summary),
            Self::NotHeld | Self::ShedOrFailed => None,
        }
    }
}

/// Get the PeerKey for a socket address.
fn get_peer_key_from_addr(
    op_manager: &Arc<OpManager>,
    addr: std::net::SocketAddr,
) -> Option<crate::ring::interest::PeerKey> {
    op_manager
        .ring
        .connection_manager
        .get_peer_by_addr(addr)
        .map(|pkl| crate::ring::interest::PeerKey::from(pkl.pub_key.clone()))
}

/// Attempts to subscribe to a contract. Thin wrapper around
/// [`subscribe_with_id`] that allocates a fresh transaction.
#[allow(dead_code)]
pub async fn subscribe(
    op_manager: Arc<OpManager>,
    instance_id: ContractInstanceId,
    client_id: Option<ClientId>,
) -> Result<Transaction, OpError> {
    subscribe_with_id(op_manager, instance_id, client_id, None, None).await
}

/// Subscribe to a contract with a specific transaction ID (for
/// deduplication).
///
/// Entry point for **client-initiated** SUBSCRIBE only. Other callers
/// (executor auto-subscribe, ring renewals, PUT/GET sub-op fallback)
/// invoke their own drivers directly — `run_executor_subscribe`,
/// `run_renewal_subscribe`, `run_client_subscribe`. `is_renewal` is
/// accepted only by `run_renewal_subscribe`, so renewal misrouting is
/// a compile error.
///
/// # Parameters
///
/// - `client_id`: If set, registers a subscription-result waiter via
///   `ch_outbound.waiting_for_subscription_result`. Both WS call sites
///   in `client_events.rs` leave this `None` because they pre-register
///   a transaction-result waiter via `waiting_for_transaction_result`.
/// - `transaction_id`: Client-visible tx id. If `None`, a fresh one is
///   allocated — currently only the dead-code wrapper `subscribe()`
///   does this.
/// - `subscribe_attempt`: The client's claim on the listener it registered,
///   settled with the outcome. If the subscribe cannot be started it is
///   dropped, which removes the registration.
pub(crate) async fn subscribe_with_id(
    op_manager: Arc<OpManager>,
    instance_id: ContractInstanceId,
    client_id: Option<ClientId>,
    transaction_id: Option<Transaction>,
    subscribe_attempt: Option<crate::client_events::subscribe_attempt::ClientSubscribeAttempt>,
) -> Result<Transaction, OpError> {
    let client_tx = match transaction_id {
        Some(id) => id,
        None => Transaction::new::<subscribe::SubscribeMsg>(),
    };

    if let Some(client_id) = client_id {
        use crate::client_events::RequestId;
        // Generate a default RequestId for internal subscription operations.
        // Legacy behaviour preserved: callers that pass a `client_id` expect
        // the subscription-result waiter to be registered here. The WS path
        // does not hit this branch (it pre-registers its own waiter).
        let request_id = RequestId::new();
        if let Err(e) = op_manager
            .ch_outbound
            .waiting_for_subscription_result(client_tx, instance_id, client_id, request_id)
            .await
        {
            tracing::warn!(tx = %client_tx, error = %e, "failed to register subscription result waiter");
        }
    }

    // Spawn the driver and return the client-visible tx immediately.
    // The driver owns retries, peer selection, local completion, and
    // result delivery via `result_router_tx`.
    subscribe::start_client_subscribe(op_manager, instance_id, client_tx, subscribe_attempt).await
}

/// The identifier of a peer in the network: a known public key and socket address.
///
/// This is a type alias for [`ring::KnownPeerKeyLocation`], which bundles a peer's
/// cryptographic identity (public key) with its guaranteed-known network address.
///
/// Use `KnownPeerKeyLocation` directly when you need the full type name for clarity.
/// Use `PeerKeyLocation` when the address may be unknown (e.g., during NAT traversal).
pub type PeerId = crate::ring::KnownPeerKeyLocation;

pub async fn run_local_node(executor: Executor, socket: WebsocketApiConfig) -> anyhow::Result<()> {
    run_local_node_impl(executor, socket, None).await
}

/// [`run_local_node`] on a client-API listener the caller has already bound,
/// so nothing else can take the port between choosing it and serving on it.
/// The listener must be bound to `socket.address:socket.port`.
pub async fn run_local_node_with_listener(
    executor: Executor,
    socket: WebsocketApiConfig,
    listener: std::net::TcpListener,
) -> anyhow::Result<()> {
    run_local_node_impl(executor, socket, Some(listener)).await
}

async fn run_local_node_impl(
    mut executor: Executor,
    socket: WebsocketApiConfig,
    listener: Option<std::net::TcpListener>,
) -> anyhow::Result<()> {
    if !crate::server::is_private_ip(&socket.address) {
        anyhow::bail!(
            "invalid ip: {}, only loopback and private network addresses are allowed",
            socket.address
        )
    }

    // Seed the dashboard so it renders immediately (not "Starting up…"
    // forever). Local mode never joins the ring, so there are no peers,
    // no contracts, and no transport stats. Port 0: it has no UDP port either,
    // and the API port must not appear in the dashboard's firewall advice.
    crate::node::network_status::init(
        0,
        std::collections::HashSet::new(),
        crate::config::PCK_VERSION.to_string(),
    );

    let hosted_mode = socket.hosted_mode;
    let (mut gw, mut ws_proxy) = match listener {
        Some(listener) => {
            crate::server::serve_client_api_in_with_listener(socket, listener).await?
        }
        None => crate::server::serve_client_api_in(socket).await?,
    };

    // Native app grants (#5264). A network node reaches its grant store
    // through the `OpManager` (`set_op_manager`), which local mode never has,
    // so give the grant routes a store over this node's own database. Not on a
    // hosted node, which serves no grants.
    if !hosted_mode {
        #[cfg(feature = "redb")]
        let storage: Arc<dyn crate::contract::delegate_capabilities::CapabilityStorage> =
            Arc::new(executor.state_store.inner().clone());
        #[cfg(not(feature = "redb"))]
        let storage: Arc<dyn crate::contract::delegate_capabilities::CapabilityStorage> =
            Arc::new(crate::contract::delegate_capabilities::MemoryCapabilityStorage::default());
        gw.app_grants().set_local_capabilities(
            crate::contract::delegate_capabilities::DelegateCapabilities::new(storage),
        );
    }

    serve_local_clients(&mut executor, &mut gw, &mut ws_proxy).await
}

/// Local mode's request loop: hands each client request to `executor` and the
/// answer back to the proxy it came from, until a proxy fails. Separate from
/// [`run_local_node_impl`] so a test can drive it without a client-API server.
pub(crate) async fn serve_local_clients(
    executor: &mut Executor,
    gw: &mut (impl ClientEventsProxy + Send),
    ws_proxy: &mut (impl ClientEventsProxy + Send),
) -> anyhow::Result<()> {
    use crate::contract::ContractExecutor as _;

    // TODO: use combinator instead
    // let mut all_clients =
    //    ClientEventsCombinator::new([Box::new(ws_handle), Box::new(http_handle)]);
    enum Receiver {
        Ws,
        Gw,
    }
    let mut receiver;
    loop {
        let req = crate::deterministic_select! {
            req = ws_proxy.recv() => {
                receiver = Receiver::Ws;
                req?
            },
            req = gw.recv() => {
                receiver = Receiver::Gw;
                req?
            },
        };
        let OpenRequest {
            client_id: id,
            request,
            notification_channel,
            token,
            origin_contract,
            connection_scope,
            user_context,
            ..
        } = req;
        tracing::debug!(
            client_id = %id,
            ?token,
            request = %crate::util::bounded_debug::ClientRequestSummary(&request),
            "Received OpenRequest"
        );

        let res = match *request {
            ClientRequest::ContractOp(op) => {
                executor
                    .contract_requests(
                        op,
                        id,
                        notification_channel,
                        user_context.as_ref().map(|u| *u.user_id()),
                    )
                    .await
            }
            ClientRequest::DelegateOp(op) => {
                // Use the origin_contract already resolved by the WebSocket/HTTP client API
                // instead of re-looking up from gw.origin_contracts (which could fail
                // if the token expired between WebSocket connect and this request)
                let op_name = match op {
                    DelegateRequest::RegisterDelegate { .. } => "RegisterDelegate",
                    DelegateRequest::ApplicationMessages { .. } => "ApplicationMessages",
                    DelegateRequest::UnregisterDelegate(_) => "UnregisterDelegate",
                    _ => "Unknown",
                };
                tracing::debug!(
                    op_name = ?op_name,
                    ?origin_contract,
                    "Handling ClientRequest::DelegateOp"
                );
                // `user_context` is `Some` only in hosted mode with a user token;
                // `None` keeps secrets on the single-user `SecretScope::Local`.
                // `connection_scope` decides whether this request may receive an
                // ATTESTED application identity (GHSA-824h-7x5x-wfmf). It comes
                // from the connection layer on the same forge-proof channel as
                // `origin_contract` and `user_context`.
                //
                // `client_delegate_request` refuses node-only inbound messages
                // (`contract::node_only_inbound`), as the network node does.
                // Local mode has no contract-handling loop, so a delegate's
                // `GetContractRequest` or `RequestUserInput` comes back to the
                // client unanswered, and the client cannot answer it: the
                // `GetContractResponse`/`UserResponse` it would send is exactly
                // what the check refuses. Such a delegate does not continue in
                // local mode.
                executor.client_delegate_request(
                    op,
                    origin_contract.as_ref(),
                    connection_scope,
                    user_context.as_ref(),
                )
            }
            ClientRequest::Disconnect { cause } => {
                if let Some(cause) = cause {
                    tracing::info!(
                        cause = %crate::util::bounded_debug::StrPreview(&cause),
                        "disconnecting"
                    );
                }
                // What the contract loop does for a network node's
                // `ClientDisconnect`. The rest of that node's cleanup is for
                // ring and operation state, which local mode does not have.
                executor.remove_client(id);
                crate::contract::delegate_app_registry::remove_client(id);
                continue;
            }
            ClientRequest::Authenticate { .. }
            | ClientRequest::NodeQueries(_)
            | ClientRequest::Close
            | _ => Err(ExecutorError::other(anyhow::anyhow!("not supported"))),
        };

        match res {
            Ok(res) => {
                match receiver {
                    Receiver::Ws => ws_proxy.send(id, Ok(res)).await?,
                    Receiver::Gw => gw.send(id, Ok(res)).await?,
                };
            }
            Err(err) if err.is_request() => {
                let err = ErrorKind::RequestError(err.unwrap_request());
                match receiver {
                    Receiver::Ws => {
                        ws_proxy.send(id, Err(err.into())).await?;
                    }
                    Receiver::Gw => {
                        gw.send(id, Err(err.into())).await?;
                    }
                };
            }
            Err(err) => {
                tracing::error!("{err}");
                let err = Err(ErrorKind::Unhandled {
                    cause: format!("{err}").into(),
                }
                .into());
                match receiver {
                    Receiver::Ws => {
                        ws_proxy.send(id, err).await?;
                    }
                    Receiver::Gw => {
                        gw.send(id, err).await?;
                    }
                };
            }
        }
    }
}

pub async fn run_network_node(mut node: Node) -> anyhow::Result<()> {
    tracing::info!("Starting node");

    let is_gateway = node.inner.is_gateway;
    let location = if let Some(loc) = node.inner.location {
        Some(loc)
    } else {
        is_gateway
            .then(|| {
                node.inner
                    .peer_id
                    .as_ref()
                    .map(|id| Location::from_address(&id.socket_addr()))
            })
            .flatten()
    };

    if let Some(location) = location {
        tracing::info!("Setting initial location: {location}");
        node.update_location(location);
    }

    match node.run().await {
        Ok(_) => {
            if is_gateway {
                tracing::info!("Gateway finished");
            } else {
                tracing::info!("Node finished");
            }

            Ok(())
        }
        Err(e) => {
            tracing::error!("{e}");
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;
    use rstest::rstest;

    #[rstest]
    // The #5798 shape: P2P socket on `::1`, gateways on the public internet.
    #[case::v6_loopback_public_gateway("::1", &["5.9.111.215:31337"], true)]
    #[case::v4_loopback_public_gateway("127.0.0.1", &["5.9.111.215:31337"], true)]
    #[case::v4_mapped_loopback("::ffff:127.0.0.1", &["5.9.111.215:31337"], true)]
    // One remote gateway is enough: it can never be reached.
    #[case::mixed_gateways("::1", &["127.0.0.1:31337", "5.9.111.215:31337"], true)]
    // Loopback-only test networks are deliberate.
    #[case::all_loopback_gateways("127.0.0.1", &["127.0.0.2:31337", "[::1]:31338"], false)]
    #[case::v4_mapped_loopback_gateway("::1", &["[::ffff:127.0.0.1]:31337"], false)]
    #[case::no_gateways("::1", &[], false)]
    #[case::wildcard_listener("::", &["5.9.111.215:31337"], false)]
    #[case::v4_wildcard_listener("0.0.0.0", &["5.9.111.215:31337"], false)]
    #[case::lan_listener("192.168.1.19", &["5.9.111.215:31337"], false)]
    fn loopback_listener_with_remote_gateways_5798(
        #[case] listener: &str,
        #[case] gateways: &[&str],
        #[case] expected: bool,
    ) {
        let listener: IpAddr = listener.parse().unwrap();
        let gateways: Vec<SocketAddr> = gateways.iter().map(|g| g.parse().unwrap()).collect();
        assert_eq!(
            loopback_listener_with_remote_gateways(listener, &gateways),
            expected
        );
    }

    /// Strip `//` comment lines from a source window before asserting on it.
    ///
    /// Load-bearing, not tidiness. Source-scrape pins assert that an arm CALLS
    /// something; the identifiers they search for also appear in that arm's own
    /// explanatory comments, so an unstripped window is satisfied by PROSE.
    ///
    /// Two pins in this file were vacuous for exactly this reason:
    /// `digest_arm_shares_the_single_heal_path` (its window's comments name
    /// `summary_indicates_stale_peer` and `record_summary_comparison`), and
    /// `summaries_arm_uses_semantic_staleness_probe_pin` (whose CORRECT window
    /// still carries comment mentions of `plan_staleness_probe` at node.rs:3032
    /// and `summary_indicates_stale_peer` at :3074/:3135, alongside the real
    /// calls at :3095/:3115/:3123/:3140).
    ///
    /// Note this is only ONE of the two guards a scrape pin needs. The sibling
    /// guard is on the NEEDLE — `concat!("record_summary", "_comparison")` — so
    /// the assertion's own source cannot satisfy its own scrape. Needle guard
    /// and window guard defend against different self-matches; a pin wants
    /// both. See #5076.
    fn code_only(window: &str) -> String {
        window
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Source-level pins for the three log sites in this file that were
    /// demoted / format-fixed in PR #4252 for issue #4251.
    ///
    /// Anchors on the closest preceding `tracing::` macro (via `rfind`)
    /// and parses the macro name out of the source, rather than scanning
    /// a fixed byte window. Adopted from the #4272 pin tests (see
    /// `operations/update.rs::no_targets_propagation_logs_at_debug_pin_test`):
    /// the old byte-window scan false-broke when added structured fields
    /// shifted bytes, and could false-pass off a neighboring macro. A
    /// line-prefix guard rejects a `tracing::` match that lands inside a
    /// string literal or comment instead of a real macro invocation.
    ///
    /// `expected_macro` pins the macro family (e.g. "debug"); the equality
    /// check rejects every other level implicitly. The optional
    /// `must_contain` / `must_not_contain` substrings are matched within
    /// the macro invocation body (between the macro and the anchor
    /// message) and guard format-specifier regressions such as Display
    /// (`%field`) vs Debug (`?field`) expansion of a structured field.
    fn assert_log_site_pin(
        needle: &str,
        expected_macro: &str,
        must_contain: &[&str],
        must_not_contain: &[&str],
    ) {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/node.rs");
        let source = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("must read own source at {}: {e}", path.display()));
        let idx = source
            .find(needle)
            .unwrap_or_else(|| panic!("log message `{needle}` must still exist in source"));
        let preceding = &source[..idx];
        let macro_idx = preceding
            .rfind("tracing::")
            .unwrap_or_else(|| panic!("a tracing macro must precede the `{needle}` log site"));
        let line_start = preceding[..macro_idx].rfind('\n').map_or(0, |n| n + 1);
        let line_prefix = &preceding[line_start..macro_idx];
        assert!(
            line_prefix.chars().all(char::is_whitespace),
            "rfind matched `tracing::` inside a string literal or comment, \
             not a macro invocation. Prefix on its line: {line_prefix:?}"
        );
        let after_macro = &preceding[macro_idx + "tracing::".len()..];
        let macro_name = after_macro.split('!').next().unwrap_or("");
        // Char-boundary-safe last-200-bytes window: a raw byte slice could
        // start mid-UTF-8-char and panic while building the failure message.
        let tail_start = preceding
            .char_indices()
            .map(|(i, _)| i)
            .find(|&i| preceding.len() - i <= 200)
            .unwrap_or(0);
        let context = &preceding[tail_start..];
        assert_eq!(
            macro_name, expected_macro,
            "log site for `{needle}` must be at `tracing::{expected_macro}!` \
             (closest preceding macro is `tracing::{macro_name}!`). \
             A level change here restores an issue #4251 regression.\n\
             Preceding source (last 200 bytes):\n{context}"
        );
        // Scan only the macro invocation body (macro start -> anchor
        // message) so the format-specifier checks can't match a
        // neighboring macro or an explanatory comment above the call.
        let macro_body = &source[macro_idx..idx];
        for substr in must_contain {
            assert!(
                macro_body.contains(substr),
                "log site for `{needle}` must contain `{substr}` in its macro invocation:\n{macro_body}"
            );
        }
        for forbidden in must_not_contain {
            assert!(
                !macro_body.contains(forbidden),
                "log site for `{needle}` must NOT contain `{forbidden}` \
                 (would restore an issue #4251 regression):\n{macro_body}"
            );
        }
    }

    #[test]
    fn summary_mismatch_in_interest_sync_logs_at_debug_pin_test() {
        // Demoted from INFO to DEBUG to stop dominating peer logs on
        // hot contracts. Per #4251 review (testing reviewer #1).
        assert_log_site_pin(
            "Summary mismatch in interest sync \u{2014} syncing state to stale peer",
            "debug",
            &[],
            &[],
        );
    }

    #[test]
    fn unexpected_resync_response_uses_display_not_debug_pin_test() {
        // Switched from `response = ?other` (Debug-expanded UpdateResponse
        // → anyhow chain → ~15-line backtrace per call) to `response =
        // %other` (single-line Display via ContractHandlerEvent's
        // hand-written impl). Per #4251 review (code-first + Codex).
        assert_log_site_pin(
            "Unexpected response to resync update",
            "debug",
            &["response = %other"],
            &["response = ?other"],
        );
    }

    #[test]
    fn failed_to_get_contract_summary_logs_at_debug_pin_test() {
        // Demoted from WARN to DEBUG: this site fires repeatedly when
        // the executor queue is saturated for a hot contract (#4251).
        // The actionable signal is the queue saturation itself, not
        // the per-summary failure. Caught by rule-review on PR #4252.
        assert_log_site_pin("Failed to get contract summary", "debug", &[], &[]);
    }

    /// Regression pin for the #4473 / #4145 interest-sync summarize storm.
    ///
    /// The three PERIODIC interest-sync arms (`Interests`, `Summaries`,
    /// `ChangeInterests`) each handle a message from every connected peer on its
    /// 5-min heartbeat and summarize every shared-interest contract. Before #4473
    /// they called `get_contract_summary` directly even for contracts we neither
    /// host nor serve, flooding the serial `contract_handling` loop with pointless
    /// "state not found" round-trips (~40/sec measured on a relay; decoupled from
    /// the <10/hour real update rate). They MUST route through
    /// `summary_if_hosted_or_in_use`, which skips the round-trip for contracts we
    /// neither host nor actively serve.
    ///
    /// Fails (finding a bare `get_contract_summary`) on the pre-fix code. The one
    /// legitimate bare call left in `handle_interest_sync_message` is the
    /// `ResyncRequest` arm, which is already state-gated (returns early when
    /// `get_contract_state` is `None`) and is not heartbeat-driven, so it is
    /// excluded by slicing up to that arm.
    /// #4952 pin: the `Summaries` handler must UPSERT a reported summary so
    /// the ~5-min anti-entropy exchange can seed one for an advertised
    /// co-host we don't interest-track (`update_peer_summary` no-ops for
    /// untracked peers — the full-state fixed point). A `None` report keeps
    /// the clear-only `update_` semantics: no entry is created just to hold
    /// `None`. Matches whitespace-stripped source (rustfmt-proof).
    #[test]
    fn summaries_arm_upserts_reported_summary_pin() {
        let src = include_str!("node.rs");
        let handler_start = src
            .find("async fn handle_interest_sync_message")
            .expect("handle_interest_sync_message not found");
        let handler_end = handler_start
            + src[handler_start..]
                .find("\nmod tests {")
                .or_else(|| src[handler_start..].find("\n#[cfg(test)]"))
                .expect("end of handler region not found");
        let body: String = src[handler_start..handler_end].split_whitespace().collect();
        assert!(
            body.contains("upsert_peer_summary_bounded(&contract,&pk,theirs,"),
            "Summaries arm must upsert a Some(summary) report (seeds untracked \
             co-hosts, #4952)"
        );
        assert!(
            body.contains("ifletSome(ours)=our_summary.as_ref(){op_manager.interest_manager.note_own_summary(&contract,ours);}"),
            "a Summaries entry without the peer's summary must still record our own \
             summary when we computed it (#5781)"
        );
        assert!(
            !body.contains("update_peer_summary(&contract,&pk,Some"),
            "a Some(summary) report must go through the upsert, not the \
             untracked-no-op update path (#4952)"
        );
        assert!(
            body.contains("clear_peer_summary(&contract,&pk,")
                && body.contains("SummaryMissingReason::ClearedByNoneReport"),
            "Summaries arm must keep clear-only semantics for a None report \
             (creating an entry just to hold None would relabel untracked \
             traffic as tracked without enabling deltas), and must tag the \
             clear ClearedByNoneReport so #4961 can attribute the \
             full_no_their_summary_tracked arm to this path"
        );
    }

    #[test]
    fn interest_sync_periodic_arms_summarize_only_hosted_or_in_use_pin() {
        let src = include_str!("node.rs");
        // Restrict every scrape to production source so no needle can ever
        // self-match this test's own literals (`bug-prevention-patterns.md`).
        let (production, _) = src
            .split_once("\n#[cfg(test)]\nmod tests {")
            .expect("test module must be locatable");
        let strip_comments = |s: &str| -> String {
            s.lines()
                .map(|l| l.split("//").next().unwrap_or(""))
                .collect::<Vec<_>>()
                .join("\n")
        };

        // The helper must gate the expensive call on the SINGLE composed
        // predicate `Ring::should_summarize_or_broadcast`, which is
        // `(is_hosting_contract || contract_in_use) && contract_state_present`.
        let helper_start = production
            .find("async fn summary_if_hosted_or_in_use(")
            .expect("summary_if_hosted_or_in_use helper not found in production code");
        // Bound the slice to the helper body (its closing `}` at column 0) so the
        // gate-condition assertions below can't false-pass on a neighboring fn.
        let helper_end = helper_start
            + production[helper_start..]
                .find("\n}\n")
                .expect("summary_if_hosted_or_in_use body end not found");
        let helper_src = strip_comments(&production[helper_start..helper_end]);
        assert!(
            helper_src.contains("should_summarize_or_broadcast"),
            "summary_if_hosted_or_in_use must gate on the composed \
             should_summarize_or_broadcast predicate (single source of truth, \
             #4610), not re-inline a partial (is_hosting || in_use) gate that \
             would re-admit phantom stateless contracts"
        );

        let handler_start = production
            .find("async fn handle_interest_sync_message(")
            .expect("handle_interest_sync_message not found in production code");
        let handler_end = handler_start
            + production[handler_start..]
                .find("\n}\n")
                .expect("handle_interest_sync_message body end not found");
        let handler_body = &production[handler_start..handler_end];

        let resync_off = handler_body
            .find("InterestMessage::ResyncRequest")
            .expect("ResyncRequest arm not found");
        let digest_off = handler_body
            .find("InterestMessage::InterestsDigest")
            .expect("InterestsDigest arm not found");
        // Periodic arms = everything before ResyncRequest PLUS the appended
        // InterestsDigest / InterestsRequest arms after ResyncResponse.
        let periodic_pre_resync = strip_comments(&handler_body[..resync_off]);
        let periodic_post_resync = strip_comments(&handler_body[digest_off..]);

        let interests_helper_start = production
            .find("async fn handle_peer_interests_hashes(")
            .expect("handle_peer_interests_hashes helper not found in production code");
        let interests_helper_end = interests_helper_start
            + production[interests_helper_start..]
                .find("\n}\n")
                .expect("handle_peer_interests_hashes body end not found");
        let interests_helper =
            strip_comments(&production[interests_helper_start..interests_helper_end]);

        assert!(
            !periodic_pre_resync.contains("get_contract_summary(")
                && !periodic_post_resync.contains("get_contract_summary(")
                && !interests_helper.contains("get_contract_summary("),
            "the periodic interest-sync arms (Interests/InterestsDigest/InterestsRequest/Summaries/ChangeInterests) \
             must call summary_if_hosted_or_in_use, not get_contract_summary \
             directly (#4473) - a bare call here reintroduces the summarize storm"
        );
        // Pin that BOTH `Interests` (pre-Resync) and `InterestsDigest`
        // (post-Resync) actually delegate to `handle_peer_interests_hashes(`.
        assert!(
            periodic_pre_resync.contains("handle_peer_interests_hashes(")
                && periodic_post_resync.contains("handle_peer_interests_hashes("),
            "both Interests and InterestsDigest arms must delegate to handle_peer_interests_hashes("
        );
        let helper_gated_calls = interests_helper
            .matches("summary_if_hosted_or_in_use(")
            .count();
        assert!(
            helper_gated_calls >= 1,
            "handle_peer_interests_hashes must call summary_if_hosted_or_in_use, found {helper_gated_calls}"
        );
        let gated_calls = periodic_pre_resync
            .matches("summary_if_hosted_or_in_use(")
            .count()
            + helper_gated_calls;
        assert!(
            gated_calls >= 5,
            "expected the 5 periodic interest-sync arms (Interests/InterestsDigest, Summaries, \
             SummaryDigests, SummaryRequest, ChangeInterests) to call \
             summary_if_hosted_or_in_use, found {gated_calls}. The hash-first \
             arms (#4965) summarize on the same schedule as the ones they \
             replace, so an ungated call there re-opens the #4473 storm on the \
             hottest path in the protocol."
        );
    }

    /// Pin: the `Summaries` interest-sync arm must decide staleness
    /// SEMANTICALLY — routing through `peer_summary_has_pending_state` (the
    /// contract `get_state_delta` probe) and `summary_indicates_stale_peer`
    /// (the decision policy), under the per-message probe cap via
    /// `plan_staleness_probe` — NOT a bare summary byte comparison (#4857
    /// secondary finding / the summarize storm).
    ///
    /// The data-layer unit tests in `ring/interest.rs` exercise those helpers
    /// directly, so they stay green even if this handler hunk is reverted to a
    /// bare `ours != theirs` byte compare (re-opening the storm). This
    /// source-scrape is the only guard on the handler WIRING — mirrors the
    /// sibling `interest_sync_periodic_arms_summarize_only_hosted_or_in_use_pin`
    /// and the #3791 targeted-heal source-scrape pins.
    #[test]
    fn summaries_arm_uses_semantic_staleness_probe_pin() {
        let src = include_str!("node.rs");

        let handler_start = src
            .find("async fn handle_interest_sync_message(")
            .expect("handle_interest_sync_message not found");
        // Scope to the `Summaries` arm = its match start .. the next arm
        // (`ChangeInterests`), so the assertions can't false-pass on unrelated
        // code elsewhere in the handler.
        // `{ entries, .. }` since #5052 added the non-wire emitter tag to the
        // variant — the RECEIVE arm ignores it (an inbound tag is always the
        // `Default`; see `SummariesEmitter`), so it destructures with `..`.
        let summaries_off = src[handler_start..]
            .find("InterestMessage::Summaries { entries, .. }")
            .expect("Summaries arm not found");
        // End at the arm that IMMEDIATELY follows, not at a later one. When
        // the hash-first arms (#4965) were inserted between `Summaries` and
        // `ChangeInterests`, an end marker of `ChangeInterests` silently
        // widened this window to cover them — and because the digest arm also
        // calls `record_summary_comparison` and `summary_indicates_stale_peer`,
        // the positive assertions below would have kept passing with those
        // calls deleted from `Summaries` itself.
        let next_off = src[handler_start..]
            // `{ entries, .. }` — the destructuring the REAL arm uses. An
            // earlier revision searched for the bare `{ entries }` form, which
            // appears NOWHERE in this file except the needle line itself, so
            // `include_str!` made it match ITS OWN SOURCE: the window widened
            // roughly eightfold, swallowing the digest arm's own calls and this
            // pin's rustdoc, either of which satisfies all four assertions with
            // the true `Summaries` arm's calls deleted. A needle must resolve
            // to the INTENDED place, not merely resolve somewhere (#5076).
            .find("InterestMessage::SummaryDigests { entries, .. } => {")
            .expect("SummaryDigests arm not found");
        let window_end = handler_start + next_off;

        // Hard guard against that failure recurring. If the real arm's shape
        // ever drifts again, `find` falls through to this pin's own literal
        // above and the window silently widens to span the test module — which
        // is exactly how this pin was vacuous twice on this branch. Asserting
        // the end lands in PRODUCTION code turns the recurrence into a loud
        // failure instead of a quiet pass.
        //
        // Anchored on the outer `mod tests`, not the first `#[cfg(test)]`:
        // node.rs has a `#[cfg(test)]` near the top, so that marker would put
        // the boundary BEFORE the handler and make this assertion fire on
        // correct code. (#5076: a scrape's own scope needs checking too.)
        let test_mod_start = src
            .find("\n#[cfg(test)]\nmod tests {")
            .expect("node.rs outer test module not found");
        assert!(
            window_end < test_mod_start,
            "the Summaries-arm window ends at byte {window_end}, inside the \
             test module (starts at {test_mod_start}). The end needle has \
             fallen through to this pin's own source again — the #5076 \
             self-match — and the window has silently widened. Re-anchor it on \
             the arm that immediately follows `Summaries` in production code."
        );

        let summaries_arm = &code_only(&src[handler_start + summaries_off..window_end]);

        // #4965: the measurement call must stay wired into this arm. It is
        // pure observation, so deleting it breaks no test and no behavior —
        // the rollup would simply report zero comparisons forever, which reads
        // as "nothing to save here" and would retire the hash-first redesign
        // for the wrong reason. Needle split so this assertion's own source
        // cannot satisfy the scrape.
        assert!(
            summaries_arm.contains(concat!("record_summary", "_comparison")),
            "the Summaries arm must record the #4965 summary-comparison \
             measurement; without it the identical/differing rollup is \
             silently always zero"
        );
        // The per-message dedup needs no pin: `record_summary_comparison` takes
        // the seen-set as an argument, so there is no way to call it without
        // deduping. That replaced a call-site `if` guard which no source pin
        // could protect — a structural pin for it was written and deleted after
        // mutation testing showed it green when the call was moved out from
        // behind the guard. Making the bypass unrepresentable beat testing for
        // it; the repeated-call behavior is covered directly in
        // `outbound_message_mix::tests`.

        assert!(
            summaries_arm.contains("peer_summary_has_pending_state"),
            "the Summaries arm must consult the contract delta probe \
             (peer_summary_has_pending_state) to decide staleness — a bare \
             summary byte comparison re-opens the #4857 summarize storm"
        );
        assert!(
            summaries_arm.contains("summary_indicates_stale_peer"),
            "the Summaries arm must decide staleness via \
             summary_indicates_stale_peer (semantic policy), not inline byte \
             inequality"
        );
        assert!(
            summaries_arm.contains("plan_staleness_probe"),
            "the Summaries arm must ration WASM probes through \
             plan_staleness_probe (MAX_STALENESS_PROBES_PER_SUMMARIES cap) — \
             an uncapped probe per contract is a DoS amplification surface"
        );
    }

    /// Source-scrape pin (#3046 / #3093): the `Summaries` arm's summary write
    /// must stay OUTSIDE the staleness branch, because that write is what
    /// refreshes the peer's interest TTL on this path.
    ///
    /// There is no explicit `refresh_peer_interest` here. `upsert_peer_summary`
    /// and `clear_peer_summary` both end in `PeerInterest::refresh`, so the TTL
    /// refresh is a CONSEQUENCE of writing the summary, and it currently reaches
    /// converged and stale peers alike only because the write sits after the
    /// verdict rather than inside it.
    ///
    /// That makes the obvious "optimisation" — skip the rewrite when we just
    /// proved the summary unchanged — a silent subscriber-expiry bug: every
    /// converged peer stops being refreshed and ages out at `INTEREST_TTL`,
    /// with no test failing. This is the third site of a class that already
    /// appeared twice in the fan-out logic (the production and sim-only
    /// converged skips, both fixed in #5055), which is why it is pinned before
    /// anyone tries it rather than after.
    #[test]
    fn summaries_arm_writes_summary_outside_staleness_branch_pin() {
        let src = include_str!("node.rs");
        let handler_start = src
            .find("async fn handle_interest_sync_message(")
            .expect("handle_interest_sync_message not found");
        let summaries_off = src[handler_start..]
            .find("InterestMessage::Summaries { entries, .. }")
            .expect("Summaries arm not found");
        let change_off = src[handler_start..]
            .find("InterestMessage::ChangeInterests")
            .expect("ChangeInterests arm not found");
        let summaries_arm = &src[handler_start + summaries_off..handler_start + change_off];

        // Both writes must be present — they are the only thing refreshing the
        // TTL on this path.
        let upsert_at = summaries_arm.find("upsert_peer_summary_bounded(").expect(
            "the Summaries arm must cache the peer's reported summary via \
             upsert_peer_summary — that write is also what refreshes the peer's \
             interest TTL here (#4952, #3046)",
        );
        assert!(
            summaries_arm.contains("clear_peer_summary("),
            "the None-report branch must clear via clear_peer_summary — it too \
             refreshes the TTL, so replacing it with a bare no-op stops \
             refreshing peers that report no summary"
        );

        // The load-bearing structural fact: the write is NOT nested inside the
        // staleness decision. `is_stale` is consumed AFTER the write; if a
        // refactor moves the write inside an `if is_stale` block, the write
        // (and with it the refresh) stops running for converged peers.
        let is_stale_use = summaries_arm.find("if is_stale").expect(
            "the Summaries arm must still branch on is_stale for the heal \
             decision — if this moved, re-check where the summary write sits",
        );
        assert!(
            upsert_at < is_stale_use,
            "the summary write MUST precede (and sit outside) the `if is_stale` \
             heal branch. Moving it inside skips the write — and therefore the \
             interest-TTL refresh, which on this path is only a side effect of \
             the write — for every CONVERGED peer, so they age out at \
             INTEREST_TTL and silently stop receiving broadcasts (#3046/#3093). \
             upsert at {upsert_at}, `if is_stale` at {is_stale_use}"
        );

        // And it must not be conditioned on staleness some other way.
        let stripped: String = summaries_arm
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            !stripped
                .contains("ifis_stale{op_manager.interest_manager.upsert_peer_summary_bounded("),
            "the summary write must not be gated on is_stale — see above"
        );
    }

    /// Source-scrape pin (HQk7 resync loop): the `ResyncRequest` arm must feed
    /// the sender-side delta-incompatibility memo (`note_resync_request`)
    /// BEFORE the response rate limiters run. A ResyncRequest arriving shortly
    /// after we delivered a delta to that peer is the wire-visible form of the
    /// peer's `delta_apply_failed`; it is a valid incompatibility signal even
    /// when the full-state response itself is suppressed by the #4861
    /// limiters, so gating it behind them would starve the memo exactly during
    /// the storm it exists to stop. See `crate::ring::delta_incompat`.
    #[test]
    fn resync_request_arm_feeds_delta_incompat_memo_before_limiters() {
        let src = include_str!("node.rs");

        let handler_start = src
            .find("async fn handle_interest_sync_message(")
            .expect("handle_interest_sync_message not found");
        // Scope to the `ResyncRequest` arm = its match start .. the
        // `ResyncResponse` arm, so the assertions can't false-pass on
        // unrelated code elsewhere in the handler.
        let req_off = src[handler_start..]
            .find("InterestMessage::ResyncRequest { key }")
            .expect("ResyncRequest arm not found");
        let resp_off = src[handler_start..]
            .find("InterestMessage::ResyncResponse {")
            .expect("ResyncResponse arm not found");
        let req_arm = &src[handler_start + req_off..handler_start + resp_off];

        let memo_pos = req_arm
            .find(".note_resync_request(")
            .expect("the ResyncRequest arm must feed the delta-incompat memo");
        let limiter_pos = req_arm
            .find("resync_response_limiter")
            .expect("per-(peer, contract) response limiter not found in ResyncRequest arm");
        assert!(
            memo_pos < limiter_pos,
            "note_resync_request must run BEFORE the response rate limiters \
             (memo {memo_pos} < limiter {limiter_pos}) — a suppressed response \
             is still a valid delta-incompatibility signal"
        );
    }

    /// Source-scrape pin (HQk7 fork investigation): the `ResyncResponse` arm
    /// must apply the received full state through the contract handler's
    /// `UpdateQuery` merge path — i.e. through the contract's own
    /// `validate_state`/`update_state` — and never via a direct store. The
    /// executor-side pins (`full_state_version_gate_pins` in
    /// `executor_impl.rs`) guard the upsert body; this pin guards the
    /// likelier regression site, the resync arm itself, where a future
    /// "optimization" could bypass the merge with a blind state write and
    /// silently disable a well-behaved contract's version gate (the
    /// lower-version-overwrites-higher failure class).
    #[test]
    fn resync_response_arm_applies_via_update_query_not_blind_store() {
        let src = include_str!("node.rs");

        let handler_start = src
            .find("async fn handle_interest_sync_message(")
            .expect("handle_interest_sync_message not found");
        // Scope to the apply segment of the ResyncResponse arm: from the
        // received-log marker (unique to the arm) to the applied-log marker.
        // The correlation gate, UpdateData construction, and contract-handler
        // dispatch all live between the two.
        let recv_off = src[handler_start..]
            .find("event = \"resync_response_received\"")
            .expect("resync_response_received marker not found");
        let applied_off = src[handler_start..]
            .find("event = \"resync_applied\"")
            .expect("resync_applied marker not found");
        let apply_segment = &src[handler_start + recv_off..handler_start + applied_off];

        assert!(
            apply_segment.contains("UpdateData::State("),
            "the resync full state must be wrapped as UpdateData::State"
        );
        assert!(
            apply_segment.contains("ContractHandlerEvent::UpdateQuery"),
            "the resync apply must route through notify_contract_handler \
             (ContractHandlerEvent::UpdateQuery) so the contract's own \
             validate_state/update_state judge the incoming state"
        );
        assert!(
            !apply_segment.contains("PutQuery") && !apply_segment.contains(".store("),
            "the resync arm must NOT install state via PutQuery or a direct \
             store — that would bypass the contract's version acceptance for \
             already-held contracts"
        );
    }

    /// Regression pin for the D2 `is_upstream` clobber in the `ChangeInterests`
    /// interest-sync arm.
    ///
    /// A peer that is already our UPSTREAM host (`is_upstream = true`, set when
    /// we subscribed through it) can re-advertise interest via a
    /// `ChangeInterests { added }` gossip. That path is EVENT-DRIVEN, not
    /// periodic: `ChangeInterests` is emitted only on a 0->1 interest transition
    /// (`broadcast_change_interests`), whereas the ~5-min interest-sync
    /// *heartbeat* sends `InterestMessage::Interests` (the already-guarded
    /// full-replace arm), NOT `ChangeInterests`. A bare
    /// `register_peer_interest(.., is_upstream = false)` overwrites the whole
    /// `PeerInterest`, flipping `is_upstream` true -> false and wiping the cached
    /// delta-sync summary. The is_upstream clobber defeats event-driven chain
    /// collapse: `send_unsubscribe_upstream` finds the upstream via `is_upstream`,
    /// so once clobbered the Unsubscribe is never sent upstream and the chain
    /// only lapses on lease expiry (~6-min stale window). Hitting a real upstream
    /// edge needs the upstream's own interest to lapse-and-revive (uncommon on
    /// current main, where leases renew unconditionally; load-bearing under
    /// piece-D interest-gated renewal, #4642). The arm therefore MUST guard
    /// re-registration of an existing entry on `refresh_peer_interest()`'s own
    /// return value (`true` = an entry existed and was refreshed), exactly like
    /// the `Interests` full-replace arm.
    ///
    /// This is the regression signal for the handler WIRING: it FAILS on the
    /// pre-fix code (whose arm had a single unguarded bare
    /// `register_peer_interest(.., false)` — NEITHER guard call) and passes only
    /// on the guarded shape. Driving the async handler end-to-end needs a full
    /// OpManager + connection fixture (none exists in this test module), so —
    /// following the codebase convention for interest-sync wiring (see
    /// `op_state_manager.rs` #4359 pins) — the wiring is pinned by structural
    /// source-scrape here. The PRIMITIVE behaviour the guard relies on (refresh
    /// preserves, bare register clobbers) is separately pinned in
    /// `ring/interest.rs` by
    /// `upstream_interest_survives_refresh_but_bare_register_clobbers_it`.
    #[test]
    fn change_interests_arm_guards_register_with_refresh_pin() {
        // Strip `//` line comments so the structural assertions below match only
        // real code, not a comment that mentions a guard token. Without this a
        // future comment naming `refresh_peer_interest(` could let a reverted,
        // bare `register_peer_interest(.., false)` arm false-PASS this pin (L1).
        // Crude but sufficient: the arm has no `//` inside a string literal.
        fn strip_line_comments(src: &str) -> String {
            src.lines()
                .map(|line| line.split_once("//").map(|(code, _)| code).unwrap_or(line))
                .collect::<Vec<_>>()
                .join("\n")
        }

        // Match the guard SHAPE regardless of how rustfmt wraps the builder
        // chain across lines (see `feedback_source_pins_survive_rustfmt`).
        fn strip_whitespace(src: &str) -> String {
            src.chars().filter(|c| !c.is_whitespace()).collect()
        }

        let src = include_str!("node.rs");

        let handler_start = src
            .find("async fn handle_interest_sync_message(")
            .expect("handle_interest_sync_message not found");
        let handler_src = &src[handler_start..];

        // Bound the slice to the ChangeInterests arm: from its match pattern up
        // to the next arm (ResyncRequest), so the assertions below can't
        // false-pass on a neighbouring arm's guard.
        let arm_start = handler_src
            .find("InterestMessage::ChangeInterests { added, removed } =>")
            .expect("ChangeInterests arm not found");
        let arm_len = handler_src[arm_start..]
            .find("InterestMessage::ResyncRequest")
            .expect("ResyncRequest arm (ChangeInterests terminator) not found");
        let arm = strip_line_comments(&handler_src[arm_start..arm_start + arm_len]);

        // Structural pin (NOT mere token presence): the arm must GUARD the
        // re-registration on the refresh's OWN return value, so the register can
        // only be the else-branch fallback for a genuinely new peer, never the
        // primary path. Asserting the whole `refresh(..) { false } else {` shape
        // rather than "refresh appears somewhere before register" is what makes
        // this a wiring pin: a reverted arm that calls refresh for some unrelated
        // reason and then registers unconditionally would satisfy mere ordering.
        // The pre-fix arm had a single unguarded
        // `register_peer_interest(.., false)` and no refresh at all, so the
        // needle below is absent on it.
        let stripped = strip_whitespace(&arm);
        assert!(
            stripped.contains("refresh_peer_interest(&contract,pk){false}else{"),
            "ChangeInterests arm MUST branch on refresh_peer_interest()'s return \
             value — refreshing an existing entry (preserving is_upstream + the \
             cached summary) and registering ONLY in the else branch. Arm:\n{arm}"
        );
        assert!(
            stripped.contains("else{op_manager.interest_manager.register_peer_interest_from("),
            "the register MUST be the else-branch fallback of that guard, not a \
             separate statement that runs regardless (D2). Arm:\n{arm}"
        );

        // Exactly ONE of each in the arm. A second register would mean an
        // unguarded bare register slipped back in alongside the guard; a second
        // refresh would mean the guard needle above matched a different call
        // than the one gating the register.
        assert_eq!(
            arm.matches("register_peer_interest_from(").count(),
            1,
            "ChangeInterests arm must contain exactly one (guarded, else-branch) \
             register_peer_interest call; a second would be an unguarded clobber (D2)"
        );
        assert_eq!(
            arm.matches("refresh_peer_interest(").count(),
            1,
            "ChangeInterests arm must contain exactly one refresh_peer_interest \
             call — the one gating the register (D2)"
        );

        // The two-lookup `get_peer_interest(..).is_some()` form this replaced
        // clones the cached summary (state-sized on the contracts that matter)
        // purely to test presence, and loses the registration entirely if the
        // entry is removed between the lookups. Reverting to it is a silent
        // regression, so forbid it here.
        assert!(
            !stripped.contains("get_peer_interest(&contract,pk).is_some()"),
            "ChangeInterests arm must not re-introduce the two-lookup \
             get_peer_interest(..).is_some() guard: it deep-copies the cached \
             summary just to test presence, and is not atomic with the refresh"
        );
    }

    /// Regression pin for the #4473 residual `fetch_contract` churn (the
    /// fetch-path sibling of the summarize gate pinned above).
    ///
    /// The NeighborHosting overlap-sync loop fetched `get_contract_state_by_id`
    /// for EVERY overlapping contract on EVERY inbound announce, only to discard
    /// the result at the `is_receiving_updates || has_downstream_subscribers`
    /// gate for contracts we don't actively serve — a `fetch_contract` span
    /// burst on the serial `contract_handling` loop driven by phantom interest.
    /// The activity gate (plus a `pending_broadcasts` clause that preserves the
    /// #4359 fresh-PUT flush) MUST precede the `get_contract_state_by_id` fetch
    /// so the span is never opened for a skipped contract. If a refactor moves
    /// the gate after the fetch, the churn regresses silently, so pin the
    /// ordering at the source level.
    #[test]
    fn neighbor_hosting_overlap_sync_gates_before_state_fetch_pin() {
        let src = include_str!("node.rs");

        // Bound the slice to the NeighborHosting overlap-sync loop so the
        // ordering check can't false-pass on a neighbouring handler. The loop
        // is the only site that iterates `result.overlapping_contracts`.
        let loop_start = src
            .find("NetMessageV1::NeighborHosting { ref message } => {")
            .expect("NeighborHosting dispatch arm not found");
        let loop_src = &src[loop_start..];

        let gate_pos = loop_src
            .find("op_manager.pending_broadcasts.contains(&instance_id)")
            .expect(
                "overlap-sync loop MUST gate on the activity predicate + \
                 pending_broadcasts.contains before fetching state (#4473)",
            );
        let recv_pos = loop_src
            .find("is_receiving_updates(&probe_key)")
            .expect("overlap-sync gate MUST check is_receiving_updates on the probe key");
        let downstream_pos = loop_src
            .find("has_downstream_subscribers(&probe_key)")
            .expect("overlap-sync gate MUST check has_downstream_subscribers on the probe key");
        let fetch_pos = loop_src
            .find("get_contract_state_by_id(&op_manager, &instance_id)")
            .expect("overlap-sync loop must still fetch state on the served path");

        assert!(
            recv_pos < fetch_pos && downstream_pos < fetch_pos && gate_pos < fetch_pos,
            "the activity gate (is_receiving_updates || has_downstream_subscribers \
             || pending_broadcasts.contains) MUST precede get_contract_state_by_id, \
             or the #4473 fetch_contract churn regresses for phantom contracts"
        );
    }

    /// Production source of the NeighborHosting dispatch arm (up to the next
    /// arm), whitespace-stripped (rustfmt-proof). Bounded to production code so
    /// an anchor that moves fails here instead of matching this module's own
    /// string literals.
    fn neighbor_hosting_arm() -> String {
        let src = include_str!("node.rs");
        let (production, _) = src
            .split_once("\n#[cfg(test)]\nmod tests {")
            .expect("test module must be locatable");
        let arm_start = production
            .find("NetMessageV1::NeighborHosting { ref message } => {")
            .expect("NeighborHosting dispatch arm not found in production code");
        let arm_len = production[arm_start..]
            .find("NetMessageV1::InterestSync { message } => {")
            .expect("InterestSync arm not found after the NeighborHosting arm");
        production[arm_start..arm_start + arm_len]
            .split_whitespace()
            .collect()
    }

    /// ANT-2026-VLEFNWN1 pin: the dispatch arm runs on a per-message task,
    /// concurrently with the disconnect clean-up, so it MUST apply the message
    /// through `handle_message_unless_disconnected` with a live ring-membership
    /// lookup by the sender's key. The primitive itself is covered by
    /// `message_applied_after_disconnect_leaves_no_entry` in
    /// `node/neighbor_hosting.rs`.
    #[test]
    fn neighbor_hosting_dispatch_rechecks_sender_after_apply_pin() {
        let arm = neighbor_hosting_arm();
        let apply = arm
            .find(".handle_message_unless_disconnected(")
            .expect("dispatch must apply the message via handle_message_unless_disconnected");
        // The span of the apply call's argument list, by paren matching.
        let open = apply + ".handle_message_unless_disconnected".len();
        let mut depth = 0usize;
        let mut close = None;
        for (i, c) in arm[open..].char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(open + i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let args = &arm[open..close.expect("apply call's parentheses must balance")];
        assert!(
            args.contains("||{") && args.contains(".get_peer_by_pub_key("),
            "the ring-membership lookup by the sender's key must be INSIDE the \
             liveness closure passed to handle_message_unless_disconnected"
        );
        assert!(
            !arm.contains(".handle_message(") && !arm.contains(".handle_message_at("),
            "NeighborHosting dispatch must not call an unguarded handle_message / handle_message_at"
        );
    }

    /// ANT-2026-27GZI7ZB pin: the overlap-sync loop takes its per-message budget
    /// from `stale_sync_emit_budget` and reports exhaustion, and still emits
    /// through the targeted builder. The counting itself is covered
    /// behaviourally by `neighbor_hosting_overlap_fetches_are_capped_per_message`.
    #[test]
    fn neighbor_hosting_overlap_sync_is_capped_per_message_pin() {
        let arm = neighbor_hosting_arm();
        let budget = arm
            .find("stale_sync_emit_budget(")
            .expect("the overlap-sync loop must take its budget from stale_sync_emit_budget");
        let hit = arm
            .find(".note_sync_budget_hit(")
            .expect("budget exhaustion must be reported (release-visible counter)");
        let emit = arm
            .find("try_notify_node_event(stale_peer_sync_event(")
            .expect("the loop must still emit the targeted sync");
        assert!(budget < hit && hit < emit);
    }

    /// ANT-2026-27GZI7ZB, behavioural: an announce naming many served contracts
    /// makes at most `MAX_STALE_SYNCS_PER_SUMMARIES` state fetches, including
    /// fetches that return no state (which emit nothing, so an emit-counting
    /// budget would not bound them), and duplicate ids cost one fetch.
    #[tokio::test]
    async fn neighbor_hosting_overlap_fetches_are_capped_per_message() {
        use crate::contract::ContractHandlerEvent;
        use crate::message::NeighborHostingMessage;
        use crate::operations::test_utils::MockNetworkBridge;
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

        let config_args = crate::config::ConfigArgs {
            id: Some("neighbor-hosting-fetch-cap".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut handler_side, _wait) = crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14300".parse().unwrap());

        // A ring neighbour the dispatch arm can resolve by address and key.
        let peer_addr: SocketAddr = "127.0.0.1:15300".parse().unwrap();
        let peer_key = TransportKeypair::new().public().clone();
        op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.3),
            peer_addr,
            peer_key,
            false,
        );

        // Many served contracts: hosted (so they overlap) and receiving
        // updates (so they pass the pre-fetch gate and reach the fetch).
        let total = MAX_STALE_SYNCS_PER_SUMMARIES * 3;
        let mut ids = Vec::new();
        for n in 0..total {
            let mut id_bytes = [0u8; 32];
            id_bytes[..8].copy_from_slice(&(n as u64 + 1).to_le_bytes());
            let id = ContractInstanceId::new(id_bytes);
            let key = ContractKey::from_id_and_code(id, CodeHash::new([9u8; 32]));
            op_manager.neighbor_hosting.on_contract_hosted(&key);
            op_manager
                .ring
                .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
            ids.push(id);
        }

        // Stand-in contract handler: counts GetQuery and answers "no state".
        let fetches = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = fetches.clone();
        let responder = tokio::spawn(async move {
            while let Ok((id, ev, _prio)) = handler_side.recv_from_sender().await {
                if matches!(ev, ContractHandlerEvent::GetQuery { .. }) {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let sent = handler_side
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::GetResponse {
                                key: None,
                                response: Ok(crate::contract::StoreResponse {
                                    state: None,
                                    contract: None,
                                }),
                            },
                        )
                        .await;
                    if sent.is_err() {
                        break;
                    }
                }
            }
        });

        // Every id is named three times; only distinct ids may cost work.
        let mut added = ids.clone();
        added.extend(ids.iter().copied());
        added.extend(ids.iter().copied());
        let bridge = MockNetworkBridge::new();
        let mut listener: Box<dyn NetEventRegister> =
            Box::new(crate::tracing::DynamicRegister::new(vec![]));
        handle_pure_network_message_v1(
            NetMessageV1::NeighborHosting {
                message: NeighborHostingMessage::HostingAnnounce {
                    added,
                    removed: vec![],
                    is_response: false,
                },
            },
            Some(peer_addr),
            op_manager.clone(),
            bridge,
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error");

        let n = fetches.load(std::sync::atomic::Ordering::SeqCst);
        responder.abort();
        assert_eq!(
            n, MAX_STALE_SYNCS_PER_SUMMARIES,
            "fetches per message must equal the budget: {total} distinct served ids, \
             each named three times, none of the fetches emitting a sync"
        );
        assert_eq!(
            op_manager.neighbor_hosting.sync_budget_hits_total(),
            1,
            "budget exhaustion must be counted"
        );
    }

    /// A gateway whose hostname no longer resolves (a retired gateway still in
    /// a cache or in the compiled-in fallback list) is skipped, so the node
    /// still starts with the gateways that do resolve. Only when NONE resolve
    /// is it an error. Before, the first unresolvable entry aborted startup.
    #[tokio::test]
    async fn unresolvable_gateway_is_skipped_not_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("gw.pub");
        std::fs::write(
            &key_path,
            hex::encode(TransportKeypair::new().public().as_bytes()),
        )
        .unwrap();
        // RFC 6761: `.invalid` never resolves.
        let unresolvable = GatewayConfig {
            address: Address::Hostname("retired-gateway.invalid:31337".to_string()),
            public_key_path: key_path.clone(),
            location: None,
            native: false,
            ipv6: None,
        };
        let resolvable_addr: SocketAddr = "127.0.0.1:31337".parse().unwrap();
        let resolvable = GatewayConfig {
            address: Address::HostAddress(resolvable_addr),
            public_key_path: key_path,
            location: None,
            native: false,
            ipv6: None,
        };
        let build = |gateways: Vec<GatewayConfig>, id: &str, is_gateway: bool| {
            let id = id.to_string();
            async move {
                let mut config = crate::config::ConfigArgs {
                    id: Some(id),
                    mode: Some(crate::contract::OperationMode::Local),
                    ..Default::default()
                }
                .build()
                .await
                .expect("build Config");
                config.gateways = gateways;
                config.is_gateway = is_gateway;
                NodeConfig::new(config).await
            }
        };

        let node_config = build(
            vec![unresolvable.clone(), resolvable],
            "unresolvable-gw-skipped",
            false,
        )
        .await
        .expect("one unresolvable gateway must not stop the node");
        assert_eq!(
            node_config
                .gateways
                .iter()
                .map(|gw| gw.peer_key_location.socket_addr())
                .collect::<Vec<_>>(),
            vec![Some(resolvable_addr)]
        );

        let Err(err) = build(vec![unresolvable.clone()], "unresolvable-gw-only", false).await
        else {
            panic!("with no gateway resolvable, startup must still fail");
        };
        assert!(
            format!("{err:#}").contains("no configured gateway address could be resolved"),
            "got: {err:#}"
        );

        // A gateway may run with no bootstrap peers, so it still starts.
        let gateway = build(vec![unresolvable], "unresolvable-gw-gateway", true)
            .await
            .expect("a gateway with no resolvable bootstrap peer must still start");
        assert!(gateway.gateways.is_empty());
    }

    /// An `InitPeerNode` written before the `native` mark existed reads as
    /// unmarked, and a marked one keeps its mark through a round trip.
    #[test]
    fn an_init_peer_node_without_a_native_key_reads_as_unmarked() {
        let keypair = TransportKeypair::new();
        let addr: SocketAddr = "192.0.2.1:31337".parse().unwrap();
        let peer = PeerKeyLocation::new(keypair.public().clone(), addr);
        let location = Location::from_address(&addr);
        let marked = InitPeerNode::new(peer, location).with_native(true);

        let mut older = serde_json::to_value(&marked).unwrap();
        assert!(
            older.as_object_mut().unwrap().remove("native").is_some(),
            "premise: the mark is a key of its own"
        );
        let older: InitPeerNode = serde_json::from_value(older).unwrap();
        assert_eq!(
            older.native_addrs(),
            Vec::new(),
            "a record without the key is unmarked"
        );

        let again: InitPeerNode =
            serde_json::from_value(serde_json::to_value(&marked).unwrap()).unwrap();
        assert_eq!(again.native_addrs(), vec![addr]);
    }

    /// A gateway whose public key is unusable (wrong length, not hex, or the
    /// file is missing or unreadable) is skipped with the other gateways still
    /// used; before, the first such entry aborted startup. When NO gateway key
    /// is usable a non-gateway still fails clearly, and a gateway still starts.
    #[tokio::test]
    async fn gateway_with_unusable_key_is_skipped_not_fatal() {
        let dir = tempfile::tempdir().unwrap();
        let write_key = |name: &str, content: String| {
            let path = dir.path().join(name);
            std::fs::write(&path, content).unwrap();
            path
        };
        let good_key = write_key(
            "good.pub",
            hex::encode(TransportKeypair::new().public().as_bytes()),
        );
        let short_key = write_key("short.pub", hex::encode([7u8; 31]));
        let long_key = write_key("long.pub", hex::encode([7u8; 33]));
        let not_hex_key = write_key("not_hex.pub", "zz-not-hex".to_string());
        let missing_key = dir.path().join("missing.pub");
        // A directory where a key file should be: opens, but cannot be read.
        let unreadable_key = dir.path().join("unreadable.pub");
        std::fs::create_dir(&unreadable_key).unwrap();

        let gw = |addr: &str, key: &std::path::PathBuf| GatewayConfig {
            address: Address::HostAddress(addr.parse().unwrap()),
            public_key_path: key.clone(),
            location: None,
            native: false,
            ipv6: None,
        };
        let good_addr: SocketAddr = "127.0.0.1:31337".parse().unwrap();
        let bad = vec![
            gw("127.0.0.2:31337", &short_key),
            gw("127.0.0.3:31337", &long_key),
            gw("127.0.0.4:31337", &not_hex_key),
            gw("127.0.0.5:31337", &missing_key),
            gw("127.0.0.6:31337", &unreadable_key),
        ];
        let build = |gateways: Vec<GatewayConfig>, id: &str, is_gateway: bool| {
            let id = id.to_string();
            async move {
                let mut config = crate::config::ConfigArgs {
                    id: Some(id),
                    mode: Some(crate::contract::OperationMode::Local),
                    ..Default::default()
                }
                .build()
                .await
                .expect("build Config");
                config.gateways = gateways;
                config.is_gateway = is_gateway;
                NodeConfig::new(config).await
            }
        };

        // Bad entries on both sides of the good one.
        let mut mixed = bad.clone();
        mixed.insert(2, gw("127.0.0.1:31337", &good_key));
        let node_config = build(mixed, "unusable-key-skipped", false)
            .await
            .expect("bad gateway keys must not stop the node");
        assert_eq!(
            node_config
                .gateways
                .iter()
                .map(|gw| gw.peer_key_location.socket_addr())
                .collect::<Vec<_>>(),
            vec![Some(good_addr)]
        );

        let Err(err) = build(bad.clone(), "unusable-key-only", false).await else {
            panic!("with no usable gateway key, a non-gateway must still fail");
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains("no configured gateway could be used (5 skipped)"),
            "got: {msg}"
        );
        // Every distinct reason is reported, not just the last.
        for reason in [
            "invalid gateway pubkey length 31",
            "invalid gateway pubkey length 33",
            "failed to decode gateway pubkey from",
            "failed loading gateway pubkey",
        ] {
            assert!(msg.contains(reason), "missing {reason:?} in: {msg}");
        }

        let gateway = build(bad, "unusable-key-gateway", true)
            .await
            .expect("a gateway with no usable bootstrap peer must still start");
        assert!(gateway.gateways.is_empty());
    }

    /// A gateway key file in base58 is used just like a hex one, and a hex
    /// file as older releases wrote it (here uppercase with a trailing
    /// newline) still loads, so a new node reads every existing key file.
    #[tokio::test]
    async fn gateway_key_file_in_base58_or_legacy_hex_is_used() {
        let dir = tempfile::tempdir().unwrap();
        let b58_key = TransportKeypair::new().public().clone();
        let hex_key = TransportKeypair::new().public().clone();
        let b58_path = dir.path().join("b58.pub");
        std::fs::write(&b58_path, bs58::encode(b58_key.as_bytes()).into_string()).unwrap();
        let hex_path = dir.path().join("hex.pub");
        std::fs::write(
            &hex_path,
            format!("{}\n", hex::encode_upper(hex_key.as_bytes())),
        )
        .unwrap();

        let gw = |addr: &str, key: &std::path::PathBuf| GatewayConfig {
            address: Address::HostAddress(addr.parse().unwrap()),
            public_key_path: key.clone(),
            location: None,
            native: false,
            ipv6: None,
        };
        let mut config = crate::config::ConfigArgs {
            id: Some("base58-or-hex-gateway-key".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        }
        .build()
        .await
        .expect("build Config");
        config.gateways = vec![
            gw("127.0.0.1:31337", &b58_path),
            gw("127.0.0.2:31337", &hex_path),
        ];
        config.is_gateway = false;
        let node_config = NodeConfig::new(config)
            .await
            .expect("both gateway keys are usable");

        let loaded = node_config
            .gateways
            .iter()
            .map(|gw| {
                (
                    gw.peer_key_location.socket_addr(),
                    gw.peer_key_location.pub_key().clone(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            loaded,
            vec![
                (Some("127.0.0.1:31337".parse().unwrap()), b58_key),
                (Some("127.0.0.2:31337".parse().unwrap()), hex_key),
            ]
        );
    }

    /// A gateway key that stays in the legacy RSA PEM format is skipped like
    /// any other unusable key, and a non-gateway whose only gateway is such an
    /// entry gets the clear error rather than a silently empty bootstrap list.
    #[tokio::test]
    async fn gateway_with_only_pem_key_fails_clearly_for_a_non_gateway() {
        let dir = tempfile::tempdir().unwrap();
        let pem_key = dir.path().join("pem.pub");
        std::fs::write(
            &pem_key,
            "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n",
        )
        .unwrap();
        let build = |is_gateway: bool, id: &'static str| {
            let pem_key = pem_key.clone();
            async move {
                let mut config = crate::config::ConfigArgs {
                    id: Some(id.to_string()),
                    mode: Some(crate::contract::OperationMode::Local),
                    ..Default::default()
                }
                .build()
                .await
                .expect("build Config");
                config.gateways = vec![GatewayConfig {
                    address: Address::HostAddress("127.0.0.2:31337".parse().unwrap()),
                    public_key_path: pem_key,
                    location: None,
                    native: false,
                    ipv6: None,
                }];
                config.is_gateway = is_gateway;
                NodeConfig::new(config).await
            }
        };
        let Err(err) = build(false, "pem-only-peer").await else {
            panic!("a non-gateway whose only gateway key is PEM must fail");
        };
        let msg = format!("{err:#}");
        assert!(
            msg.contains("no configured gateway could be used") && msg.contains("RSA PEM"),
            "got: {msg}"
        );
        assert!(
            build(true, "pem-only-gateway")
                .await
                .expect("a gateway still starts")
                .gateways
                .is_empty()
        );
    }

    /// #3666: every resolved address is kept, once each, the families taking
    /// turns so that a node whose IPv6 (or IPv4) is broken soon gets to the
    /// other one, and a long DNS answer is cut without losing a family.
    #[test]
    fn gateway_addresses_alternate_between_families() {
        let v4 = |n: u8| SocketAddr::from(([192, 0, 2, n], 31337));
        let v6 = |n: u16| SocketAddr::from(([0x2001, 0xdb8, 0, 0, 0, 0, 0, n], 31337));
        for (resolved, expected) in [
            (vec![], vec![]),
            (vec![v4(1)], vec![v4(1)]),
            (vec![v6(1), v4(1)], vec![v6(1), v4(1)]),
            (vec![v4(1), v6(1)], vec![v4(1), v6(1)]),
            (vec![v6(1), v6(2), v6(1), v4(1)], vec![v6(1), v4(1), v6(2)]),
        ] {
            assert_eq!(
                order_gateway_addrs(resolved.clone()),
                expected,
                "{resolved:?}"
            );
        }
        let long = order_gateway_addrs((0..100).map(v6).chain([v4(1)]));
        assert_eq!(long.len(), MAX_GATEWAY_ADDRS);
        assert_eq!(long[1], v4(1));
    }

    /// #3666: a gateway with several addresses is one gateway, under one key,
    /// and its native mark covers each address.
    #[test]
    fn a_gateway_with_two_addresses_is_one_node_with_two_entries() {
        let v6: SocketAddr = "[2001:db8::1]:31337".parse().unwrap();
        let v4: SocketAddr = "192.0.2.1:31337".parse().unwrap();
        let key = TransportKeypair::new().public().clone();
        let node = InitPeerNode::new(
            PeerKeyLocation::new(key.clone(), v6),
            Location::from_address(&v6),
        )
        .with_other_addresses(vec![v4]);
        let entries: Vec<_> = node.peers().collect();
        assert_eq!(
            entries,
            vec![
                PeerKeyLocation::new(key.clone(), v6),
                PeerKeyLocation::new(key, v4)
            ]
        );
        assert!(node.native_addrs().is_empty());
        assert_eq!(node.with_native(true).native_addrs(), vec![v6, v4]);
    }

    /// #3666: the node keeps every address its gateway's hostname resolves to,
    /// under the gateway's one key. It used to keep only the first. IPv4 comes
    /// first (#7074), whatever the order given.
    #[tokio::test]
    async fn node_config_keeps_every_address_of_a_gateway() {
        let v4: SocketAddr = "192.0.2.1:31337".parse().unwrap();
        let v6: SocketAddr = "[2001:db8::1]:31337".parse().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let public_key_path = dir.path().join("gw.pub");
        let key = TransportKeypair::new().public().clone();
        std::fs::write(&public_key_path, hex::encode(key.as_bytes())).unwrap();
        let std::net::IpAddr::V6(ipv6) = v6.ip() else {
            unreachable!()
        };
        for (id, resolved, ipv6) in [
            ("gw-addrs-v6", vec![v6, v4], None),
            ("gw-addrs-v4", vec![v4, v6], None),
            // #7074: from the entry's own field, whether or not DNS has it too.
            ("gw-addrs-field", vec![v4], Some(ipv6)),
            ("gw-addrs-both", vec![v4, v6], Some(ipv6)),
        ] {
            let mut config = crate::config::ConfigArgs {
                id: Some(id.to_string()),
                mode: Some(crate::contract::OperationMode::Local),
                ..Default::default()
            }
            .build()
            .await
            .expect("build Config");
            config.gateways = vec![GatewayConfig {
                address: Address::Host {
                    host: "gateway.invalid".to_string(),
                    port: 31337,
                },
                public_key_path: public_key_path.clone(),
                location: None,
                native: true,
                ipv6,
            }];
            let node_config = NodeConfig::new_resolving(config, |_| {
                let resolved = resolved.clone();
                async move { Ok(resolved) }
            })
            .await
            .expect("build NodeConfig");
            assert_eq!(node_config.gateways.len(), 1, "one gateway");
            assert_eq!(node_config.gateways[0].native_addrs(), [v4, v6]);
            let expected = [v4, v6].map(|addr| PeerKeyLocation::new(key.clone(), addr));
            assert_eq!(node_config.get_gateways().unwrap(), expected);
        }
    }

    /// #3666: a hostname gives all its addresses, not only the first.
    /// `localhost` has two on most hosts; on one where it has one, this still
    /// checks that nothing is lost.
    #[tokio::test]
    async fn a_gateway_hostname_keeps_every_resolved_address() {
        let expected: HashSet<SocketAddr> = "localhost:31337".to_socket_addrs().unwrap().collect();
        for address in [
            Address::Hostname("localhost".to_string()),
            Address::Hostname("localhost:31337".to_string()),
            Address::Host {
                host: "localhost".to_string(),
                port: 31337,
            },
        ] {
            let resolved = NodeConfig::resolve_gateway_addrs(&address).await.unwrap();
            assert_eq!(
                resolved.iter().copied().collect::<HashSet<_>>(),
                expected,
                "{address:?}"
            );
        }
    }

    // Hostname resolution tests
    #[tokio::test]
    async fn test_hostname_resolution_localhost() {
        // A port-less host must resolve to the fixed gateway port (31337), NOT a
        // random local port. Regression for issue #1388: the old code fell back
        // to `default_network_api_port()` (a random free port), which made the
        // gateway unreachable.
        let addr = Address::Hostname("localhost".to_string());
        let socket_addr = NodeConfig::resolve_gateway_addrs(&addr).await.unwrap()[0];
        assert!(
            socket_addr.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST)
                || socket_addr.ip() == IpAddr::V6(Ipv6Addr::LOCALHOST)
        );
        assert_eq!(
            socket_addr.port(),
            crate::config::DEFAULT_GATEWAY_PORT,
            "port-less gateway host must default to 31337, not a random port"
        );
    }

    #[tokio::test]
    async fn test_hostname_resolution_with_port() {
        let addr = Address::Hostname("google.com:8080".to_string());
        let socket_addr = NodeConfig::resolve_gateway_addrs(&addr).await.unwrap()[0];
        assert_eq!(socket_addr.port(), 8080);
    }

    #[tokio::test]
    async fn test_host_variant_defaults_to_gateway_port() {
        // New `{ host, port }` form with the default port resolves to 31337.
        let addr = Address::Host {
            host: "localhost".to_string(),
            port: crate::config::DEFAULT_GATEWAY_PORT,
        };
        let socket_addr = NodeConfig::resolve_gateway_addrs(&addr).await.unwrap()[0];
        assert!(
            socket_addr.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST)
                || socket_addr.ip() == IpAddr::V6(Ipv6Addr::LOCALHOST)
        );
        assert_eq!(socket_addr.port(), crate::config::DEFAULT_GATEWAY_PORT);
    }

    #[tokio::test]
    async fn test_host_variant_explicit_port() {
        // New `{ host, port }` form honors an explicit non-default port.
        let addr = Address::Host {
            host: "localhost".to_string(),
            port: 12345,
        };
        let socket_addr = NodeConfig::resolve_gateway_addrs(&addr).await.unwrap()[0];
        assert_eq!(socket_addr.port(), 12345);
    }

    #[tokio::test]
    async fn test_hostname_resolution_with_trailing_dot() {
        // DNS names with trailing dot should be handled
        let addr = Address::Hostname("localhost.".to_string());
        let result = NodeConfig::resolve_gateway_addrs(&addr).await;
        // This should either succeed or fail gracefully
        if let Ok(socket_addrs) = result {
            let socket_addr = socket_addrs[0];
            assert!(
                socket_addr.ip() == IpAddr::V4(Ipv4Addr::LOCALHOST)
                    || socket_addr.ip() == IpAddr::V6(Ipv6Addr::LOCALHOST)
            );
        }
    }

    #[tokio::test]
    async fn test_hostname_resolution_direct_socket_addr() {
        let socket = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), 8080);
        let addr = Address::HostAddress(socket);
        let resolved = NodeConfig::resolve_gateway_addrs(&addr).await.unwrap();
        assert_eq!(resolved, vec![socket]);
    }

    #[tokio::test]
    async fn test_hostname_resolution_invalid_port() {
        let addr = Address::Hostname("localhost:not_a_port".to_string());
        let result = NodeConfig::resolve_gateway_addrs(&addr).await;
        assert!(result.is_err());
    }

    // TODO(#4869): sqlite bogus-key flood test — blocked by the crate
    // having NO compilable SQLite-only feature combination. The round-5 fix
    // added an async SQLite EXISTS probe (`contract_state_present_async` →
    // `get_state_size`) so bogus ResyncRequests are rejected before consuming a
    // limiter slot on a SQLite build too, but that path cannot be exercised in a
    // test: `cargo build/test -p freenet --no-default-features --features
    // sqlite,...` fails to compile (~52 lib errors / ~99 lib-test errors). The
    // SQLite `Pool` backend (crates/core/src/contract/storages/sqlite.rs) has
    // drifted behind `ReDb` and is missing ~15 methods the rest of the crate
    // calls (get_state_sync / store_state_sync,
    // contract_blob_lock, {load_all,store,remove}_{contract,delegate,secrets,
    // user_secrets}_index). A SQLite mirror of the redb test below can only be
    // added once the SQLite backend is repaired (out of scope here: this change
    // was restricted to node.rs and may not touch sqlite.rs). The redb test
    // below covers the redb backend's synchronous fast-path.

    /// #4864 round-4 P1: a peer spraying `ResyncRequest`s for contracts we do
    /// NOT hold must not be able to exhaust the strictly-capped resync-response
    /// limiter maps. Both limiters allocate a bucket slot (vacant-at-capacity)
    /// the moment `check_and_record` runs, so if the existence check did not
    /// precede them, N distinct bogus keys would occupy N slots and then start
    /// DENYING new legit `(peer, contract)` keys (fail-closed → no response for
    /// contracts we actually host).
    ///
    /// The `ResyncRequest` arm now does a cheap synchronous state-presence
    /// lookup BEFORE either limiter and bails on absence, so bogus keys
    /// never touch a limiter slot. This test fires 50 distinct bogus keys and
    /// asserts (a) every response is `None`, and (b) both limiter maps stay
    /// EMPTY — proving the pre-limiter existence gate holds.
    ///
    /// Requires a real (empty) redb hosting store: with NO storage handle,
    /// `contract_state_present` conservatively returns `true` for every key
    /// (see `hosting.rs::contract_state_present`), which would let the requests
    /// through and populate the limiters, making the test vacuous. Gated on the
    /// `redb` feature (a default feature; runs under `--features testing`) for
    /// the same reason the #4612 store test is: only the redb backend has the
    /// cheap synchronous existence check.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn resync_request_for_bogus_keys_does_not_consume_limiter_slots() {
        // Build a real OpManager (mirrors `build_broadcast_test_node` in
        // operations/update/op_ctx_task.rs; no contract-handler spawn needed
        // because the existence check returns before any handler interaction).
        let config_args = crate::config::ConfigArgs {
            id: Some("resync-bogus-4864".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14000".parse().unwrap());

        // Attach an EMPTY redb hosting store so `contract_state_present`
        // returns false for unknown keys (a fresh store creates the STATE
        // table but holds no state). Keep `dir` alive for the whole test so
        // the temp directory is not removed while the store is open.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("storage");
        op_manager.ring.set_hosting_storage(storage);

        let source: SocketAddr = "127.0.0.1:15000".parse().unwrap();
        for i in 0u8..50 {
            // Distinct bogus key per iteration; none of these are stored.
            let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
                freenet_stdlib::prelude::ContractInstanceId::new([i; 32]),
                freenet_stdlib::prelude::CodeHash::new([i; 32]),
            );
            let response = handle_interest_sync_message(
                &op_manager,
                source,
                crate::message::InterestMessage::ResyncRequest { key },
            )
            .await;
            assert!(
                response.is_none(),
                "ResyncRequest for a contract with no stored state (bogus key {i}) \
                 must produce no response"
            );
        }

        assert_eq!(
            op_manager.ring.resync_response_limiter.len(),
            0,
            "#4864: bogus keys must NOT occupy per-(peer, contract) limiter slots \
             (the pre-limiter existence check must reject them first)"
        );
        assert_eq!(
            op_manager.ring.resync_response_global_limiter.len(),
            0,
            "#4864: bogus keys must NOT occupy global per-contract limiter slots \
             (the pre-limiter existence check must reject them first)"
        );
    }

    /// #4864 round-5 item 5 — POSITIVE CONTROL twin of
    /// `resync_request_for_bogus_keys_does_not_consume_limiter_slots`.
    ///
    /// The bogus-keys test proves the existence gate REJECTS absent contracts
    /// (both limiter maps stay EMPTY). On its own that stays green even if
    /// `contract_state_present_async` regressed to ALWAYS-false — a gate that
    /// rejects *everything* would also leave the maps empty. This twin removes
    /// that blind spot: a `ResyncRequest` for a contract we DO hold must PASS
    /// the gate, so a limiter slot IS consumed (`len() >= 1`), and — because
    /// the stand-in handler answers the post-gate state/summary fetches — a
    /// full `ResyncResponse` comes back.
    ///
    /// Together the pair proves the gate DISCRIMINATES (bogus → `len() == 0`,
    /// held → `len() >= 1`), not merely that it always-rejects or always-accepts.
    ///
    /// redb-gated for the same reason as the twin: only the redb backend has
    /// the cheap synchronous existence check, and an empty/unset store would
    /// make the precondition unrepresentable.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn resync_request_for_held_contract_passes_gate_and_responds() {
        use crate::contract::{ContractHandlerEvent, StoreResponse};
        use freenet_stdlib::prelude::{StateSummary, WrappedState};

        // Build a real OpManager (identical harness to the bogus-keys twin),
        // but this time WITH a stand-in contract handler: the held path reaches
        // `get_contract_state` / `get_contract_summary` after the gate, which
        // round-trip through the contract-handling channel, so an unanswered
        // channel would hang the test.
        let config_args = crate::config::ConfigArgs {
            id: Some("resync-held-4864".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14100".parse().unwrap());

        // The one contract we DO hold.
        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([200u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([201u8; 32]),
        );

        // Store its state into the hosting store BEFORE handing the store to
        // the ring, so `contract_state_present_async(&key)` (the sync
        // lookup in redb's index of the STATE table, which `store_state_sync`
        // updates and `get_state_size` reads) returns true.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("storage");
        storage
            .store_state_sync(&key, WrappedState::new(vec![9u8, 9, 9]))
            .expect("store held state");
        op_manager.ring.set_hosting_storage(storage);

        // Precondition: the sync redb probe (what the async gate delegates to
        // under redb) sees the state we just stored.
        assert!(
            op_manager.ring.contract_state_present(&key),
            "precondition: the held contract's state must be present in the store"
        );

        // Stand-in contract handler: answers the post-gate GET (full state) and
        // GET-summary so the responder can build a ResyncResponse. Owns the
        // receiver for the whole test.
        let handler_key = key;
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "a stand-in executor loop: it only serves the two \
                              queries this test issues, and ContractHandlerEvent \
                              has 20+ variants — any other event reaching it is \
                              an unexpected-input panic, not a silent fallthrough"
                )]
                let response = match ev {
                    ContractHandlerEvent::GetQuery { .. } => ContractHandlerEvent::GetResponse {
                        key: Some(handler_key),
                        response: Ok(StoreResponse {
                            state: Some(WrappedState::new(vec![9u8, 9, 9])),
                            contract: None,
                        }),
                    },
                    ContractHandlerEvent::GetSummaryQuery { key } => {
                        ContractHandlerEvent::GetSummaryResponse {
                            key,
                            summary: Ok(StateSummary::from(vec![7u8, 7, 7])),
                        }
                    }
                    other => {
                        panic!("unexpected handler event in held-contract stand-in: {other:?}")
                    }
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        let source: SocketAddr = "127.0.0.1:15100".parse().unwrap();
        let response = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncRequest { key },
        )
        .await;

        // PRIMARY assertion (the exact regression this guards): the gate PASSED,
        // so a limiter slot WAS consumed — impossible if the existence check had
        // regressed to always-reject.
        assert!(
            op_manager.ring.resync_response_limiter.len() >= 1,
            "#4864: a ResyncRequest for a HELD contract must PASS the existence \
             gate and consume a per-(peer, contract) limiter slot (contrast the \
             bogus-keys twin, which asserts len() == 0)"
        );
        assert!(
            op_manager.ring.resync_response_global_limiter.len() >= 1,
            "#4864: a ResyncRequest for a HELD contract must PASS the existence \
             gate and consume a global per-contract limiter slot"
        );

        // Stronger check: with the state + summary answered, a full ResyncResponse
        // for the held key is produced (the whole happy path, not just the gate).
        match response {
            Some(crate::message::InterestMessage::ResyncResponse { key: got, .. }) => {
                assert_eq!(got, key, "ResyncResponse must be for the held contract");
            }
            other => panic!("expected Some(ResyncResponse) for a held contract, got {other:?}"),
        }
    }

    /// #5510 behavioral reproduction: an inbound `BroadcastTo` REFUSED by the
    /// UPDATE dispatch rate limiter MUST emit exactly one throttled
    /// `ResyncRequest` back to the sender, and a refused `RequestUpdate` MUST
    /// NOT.
    ///
    /// Why the asymmetry is the whole point of the test. The sender of a
    /// broadcast has already cached its own summary as ours
    /// (`broadcast_queue.rs::record_delivery_to_interest` refreshes on a local
    /// enqueue, not on a receiver ack), and since #5464 every later broadcast
    /// is a true difference against that belief — so the entries in the refused
    /// message are excluded from every subsequent delta and the two peers stay
    /// diverged permanently. Nothing else heals it: the delta-apply-failure
    /// `ResyncRequest` needs an apply that FAILED, and nothing was applied.
    /// A refused `RequestUpdate` is a routed request whose originator observes
    /// the failure and caches no summary of us, so a resync for it would be
    /// pure amplification onto a node already refusing this sender.
    ///
    /// Verified against the unfixed code by deleting the repair arm from the
    /// dispatch path: the first assertion fails with `left: []`, `right:
    /// [127.0.0.1:15100]`. On `origin/main` the arm logs at `debug!` (compiled
    /// out of release builds) and `return Ok(())`, so nothing is emitted.
    ///
    /// DETERMINISM: the limiter's verdict is decided by a frozen
    /// `SharedMockTimeSource` injected through
    /// `NodeConfig::update_rate_limit_time_source_override`, NOT by racing the
    /// 100 ms `MIN_UPDATE_INTERVAL` against wall time. Priming a pair and then
    /// dispatching would otherwise be a wall-clock race: a stall past 100 ms
    /// would make the message ALLOWED, so it would reach a relay driver instead
    /// of the arm under test, and the assertions below would be measuring
    /// something else entirely. No contract handler services the channel here,
    /// because on this path nothing should ever reach one.
    ///
    /// The `#[tokio::test]` is deliberately NOT `start_paused`: the emit spawns
    /// a trailing retry task (#4862) whose first re-dispatch is ~1.6-2.4 s out
    /// on the throttle's clock, far beyond this synchronous test's window, so
    /// the counts below are unaffected. Auto-advancing time would let that
    /// retry fire and pollute them.
    // Gated like its siblings above: the harness seeds state with
    // `store_state_sync`, which exists only on the redb backend.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn rate_limited_broadcast_emits_throttled_resync_request() {
        use crate::message::{DeltaOrFullState, NetMessageV1};
        use crate::operations::test_utils::MockNetworkBridge;
        use crate::operations::update::UpdateMsg;
        use crate::util::time_source::SharedMockTimeSource;

        // Frozen clock for the limiter only (see DETERMINISM above).
        let clock = SharedMockTimeSource::new();
        let config_args = crate::config::ConfigArgs {
            id: Some("rate-limited-broadcast-resync-5510".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        node_config.update_rate_limit_time_source_override =
            Some(std::sync::Arc::new(clock.clone()));

        let (mut notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14200".parse().unwrap());

        // #5510 gate B: the repair only fires for a contract we actually HOLD.
        // Satisfy `should_summarize_or_broadcast` = `(is_hosting_contract ||
        // contract_in_use) && contract_state_present` for the broadcast key:
        // a local client subscription supplies `contract_in_use`, and stored
        // state supplies `contract_state_present`. Without BOTH this test would
        // pass vacuously against the gate rather than the repair.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("storage");

        let bridge = MockNetworkBridge::new();
        let mut listener: Box<dyn NetEventRegister> =
            Box::new(crate::tracing::DynamicRegister::new(vec![]));

        let broadcast_key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([31u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([32u8; 32]),
        );
        let request_key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([33u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([34u8; 32]),
        );
        let sender_addr: SocketAddr = "127.0.0.1:15100".parse().unwrap();

        storage
            .store_state_sync(
                &broadcast_key,
                freenet_stdlib::prelude::WrappedState::new(vec![1u8, 2, 3]),
            )
            .expect("store broadcast-key state");
        storage
            .store_state_sync(
                &request_key,
                freenet_stdlib::prelude::WrappedState::new(vec![4u8, 5, 6]),
            )
            .expect("store request-key state");
        op_manager.ring.set_hosting_storage(storage);
        for key in [broadcast_key, request_key] {
            op_manager
                .ring
                .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
            assert!(
                op_manager.ring.should_summarize_or_broadcast(&key),
                "precondition: the node must HOLD {key} — otherwise gate B would \
                 suppress the repair and this test would pass for the wrong reason"
            );
        }

        // Drain the notification channel and return the targets of every
        // ResyncRequest emitted for `key` since the last drain.
        fn drain_resync_targets(
            rx: &mut crate::node::EventLoopNotificationsReceiver,
            key: freenet_stdlib::prelude::ContractKey,
        ) -> Vec<SocketAddr> {
            let mut targets = Vec::new();
            while let Ok(ev) = rx.notifications_receiver.try_recv() {
                if let either::Either::Right(NodeEvent::SendInterestMessage {
                    target,
                    message: crate::message::InterestMessage::ResyncRequest { key: k },
                }) = ev
                {
                    if k == key {
                        targets.push(target);
                    }
                }
            }
            targets
        }

        // Prime each pair so the limiter is TRACKING it, in the SAME class the
        // dispatch will later charge. Since #5510 the two classes hold separate
        // stamps in one entry, so priming the wrong class would leave the other
        // at `None` and the message under test would be ALLOWED. On the frozen
        // clock every subsequent check of a primed class is `Rejected` forever.
        for (key, class) in [
            (
                broadcast_key,
                crate::ring::update_rate_limit::UpdateClass::Broadcast,
            ),
            (
                request_key,
                crate::ring::update_rate_limit::UpdateClass::Request,
            ),
        ] {
            assert!(
                op_manager
                    .ring
                    .update_rate_limiter
                    .check_and_record(sender_addr, *key.id(), class)
                    .is_allowed(),
                "precondition: the first UPDATE of a class for a fresh pair must be allowed"
            );
        }

        let broadcast = |tx: Transaction, payload: Vec<u8>| {
            NetMessageV1::Update(UpdateMsg::BroadcastTo {
                id: tx,
                key: broadcast_key,
                payload: DeltaOrFullState::Delta(payload),
                sender_summary_bytes: Vec::new(),
            })
        };

        // 1. A refused BROADCAST emits exactly one ResyncRequest to the sender.
        handle_pure_network_message_v1(
            broadcast(Transaction::new::<UpdateMsg>(), vec![1, 2, 3]),
            Some(sender_addr),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a rate-limited drop");

        assert_eq!(
            op_manager.ring.update_rate_limiter.rejected_total(),
            1,
            "precondition: the frozen clock must make the second check for a \
             tracked pair a per-pair rejection (not a capacity or new-pair-budget \
             drop, which are different arms)"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, broadcast_key),
            vec![sender_addr],
            "#5510: a rate-limiter drop of a BroadcastTo MUST emit exactly one \
             ResyncRequest so the sender clears its poisoned summary cache and \
             re-sends — otherwise the lost entries are excluded from every later \
             delta and the peers stay diverged permanently"
        );

        // 2. A second refused broadcast within the throttle window emits none
        //    (bounds the #4251 amplification).
        handle_pure_network_message_v1(
            broadcast(Transaction::new::<UpdateMsg>(), vec![4, 5, 6]),
            Some(sender_addr),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a rate-limited drop");

        assert!(
            drain_resync_targets(&mut notification_rx, broadcast_key).is_empty(),
            "a second rate-limiter drop within the throttle window MUST NOT emit \
             another ResyncRequest (bounds #4251 amplification)"
        );

        // 3. A refused REQUEST emits none. Distinct contract key, so its own
        //    (contract, sender) resync window is untouched by steps 1-2 — a
        //    shared key would make this pass for the wrong reason.
        handle_pure_network_message_v1(
            NetMessageV1::Update(UpdateMsg::RequestUpdate {
                id: Transaction::new::<UpdateMsg>(),
                key: request_key,
                related_contracts: freenet_stdlib::prelude::RelatedContracts::default(),
                value: freenet_stdlib::prelude::WrappedState::new(vec![7, 8, 9]),
            }),
            Some(sender_addr),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a rate-limited drop");

        assert_eq!(
            op_manager.ring.update_rate_limiter.rejected_total(),
            3,
            "precondition: all three dispatches must have been refused by the \
             per-pair rate limit"
        );
        assert!(
            drain_resync_targets(&mut notification_rx, request_key).is_empty(),
            "#5510: a rate-limiter drop of a RequestUpdate MUST NOT emit a \
             ResyncRequest — its originator observes the failure and it caches no \
             summary of us, so a resync here is pure amplification onto a node \
             already refusing this sender"
        );
    }

    /// #6190: the per-contract merge budget on the real UPDATE dispatch path.
    ///
    /// Once a HELD contract's budget is spent (by state-changing merges, which
    /// is what the broadcast drivers charge), a further `BroadcastTo` from a
    /// FRESH sender is dropped before any driver and repaired with exactly one
    /// throttled `ResyncRequest`. The fresh sender passes the per-pair
    /// limiter, so the drop is the budget's alone: the per-pair limiter bounds
    /// each neighbour, the budget bounds the contract across all of them.
    ///
    /// A second over-budget broadcast from the same sender is dropped with no
    /// second repair (the existing throttle). An over-budget broadcast for a
    /// contract this node has merged but does not hold is dropped without a
    /// repair (Gate B). Not dropped, even with the bucket empty: a routed
    /// `RequestUpdate` (a client write whose originator already reported
    /// success), and a broadcast the per-pair limiter already refused (the
    /// budget is checked after it, so a refused message is not counted
    /// twice). And a held contract with tokens left is admitted (positive
    /// control). All broadcast opcodes share the
    /// broadcast class (pinned by
    /// `every_broadcast_opcode_is_charged_to_the_broadcast_class`), which is
    /// what the budget's gate keys on.
    ///
    /// Frozen clock via `update_rate_limit_time_source_override`, which the
    /// budget shares, so no refill happens mid-test.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn merge_budget_drops_over_budget_broadcasts_and_repairs_them() {
        use crate::message::{DeltaOrFullState, NetMessageV1};
        use crate::operations::test_utils::MockNetworkBridge;
        use crate::operations::update::UpdateMsg;
        use crate::ring::contract_merge_budget::{MERGE_BUDGET_BURST, MergeBudgetDecision};
        use crate::util::time_source::SharedMockTimeSource;

        let clock = SharedMockTimeSource::new();
        let config_args = crate::config::ConfigArgs {
            id: Some("merge-budget-dispatch-6190".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        node_config.update_rate_limit_time_source_override =
            Some(std::sync::Arc::new(clock.clone()));

        let (mut notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14300".parse().unwrap());

        let dir = tempfile::tempdir().expect("tempdir");
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("storage");
        let bridge = MockNetworkBridge::new();
        let mut listener: Box<dyn NetEventRegister> =
            Box::new(crate::tracing::DynamicRegister::new(vec![]));

        let key_of = |b: u8| {
            freenet_stdlib::prelude::ContractKey::from_id_and_code(
                freenet_stdlib::prelude::ContractInstanceId::new([b; 32]),
                freenet_stdlib::prelude::CodeHash::new([b.wrapping_add(1); 32]),
            )
        };
        let broadcast_key = key_of(61);
        let request_key = key_of(63);
        let unheld_key = key_of(65);
        let control_key = key_of(69);
        for key in [broadcast_key, request_key, control_key] {
            storage
                .store_state_sync(
                    &key,
                    freenet_stdlib::prelude::WrappedState::new(vec![1u8, 2, 3]),
                )
                .expect("store state");
        }
        op_manager.ring.set_hosting_storage(storage);
        for key in [broadcast_key, request_key, control_key] {
            op_manager
                .ring
                .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
            assert!(op_manager.ring.should_summarize_or_broadcast(&key));
        }
        assert!(!op_manager.ring.should_summarize_or_broadcast(&unheld_key));

        // Spend the whole budget of every key, including the unheld one, so a
        // message that WERE checked against it would be dropped.
        let budget = &op_manager.ring.contract_merge_budget;
        for key in [broadcast_key, request_key, unheld_key] {
            for _ in 0..(MERGE_BUDGET_BURST as usize) {
                budget.charge_changed(*key.id());
            }
            assert_eq!(budget.admit(*key.id()), MergeBudgetDecision::OverBudget);
        }
        // Those three premise checks are themselves drops; the assertions
        // below give the running total.
        assert_eq!(budget.dropped_total(), 3);
        for key in [broadcast_key, request_key, unheld_key] {
            assert!(!op_manager.ring.contract_ban_list.is_banned(key.id()));
        }

        fn drain_resync_targets(
            rx: &mut crate::node::EventLoopNotificationsReceiver,
            key: freenet_stdlib::prelude::ContractKey,
        ) -> Vec<SocketAddr> {
            let mut targets = Vec::new();
            while let Ok(ev) = rx.notifications_receiver.try_recv() {
                if let either::Either::Right(NodeEvent::SendInterestMessage {
                    target,
                    message: crate::message::InterestMessage::ResyncRequest { key: k },
                }) = ev
                {
                    if k == key {
                        targets.push(target);
                    }
                }
            }
            targets
        }
        let broadcast = |key, payload: Vec<u8>| {
            NetMessageV1::Update(UpdateMsg::BroadcastTo {
                id: Transaction::new::<UpdateMsg>(),
                key,
                payload: DeltaOrFullState::Delta(payload),
                sender_summary_bytes: Vec::new(),
            })
        };
        // A message the budget lets through reaches a relay driver, which no
        // contract handler serves in this harness; bound it and assert only on
        // the counters. The gates up to the budget are synchronous, so they
        // have all run by the time the driver first waits.
        let short = std::time::Duration::from_millis(50);

        // 1. Over-budget broadcast from a fresh sender: dropped, one repair.
        let sender_a: SocketAddr = "127.0.0.1:15201".parse().unwrap();
        handle_pure_network_message_v1(
            broadcast(broadcast_key, vec![1, 2, 3]),
            Some(sender_a),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a budget drop");
        assert_eq!(
            op_manager.ring.update_rate_limiter.rejected_total(),
            0,
            "premise: a fresh sender passes the per-pair limiter, so the drop is the budget's"
        );
        assert_eq!(
            budget.dropped_total(),
            4,
            "the over-budget broadcast is dropped"
        );
        assert_eq!(
            drain_resync_targets(&mut notification_rx, broadcast_key),
            vec![sender_a],
            "a budget drop of a BroadcastTo must be repaired with one ResyncRequest"
        );

        // 1b. A second over-budget broadcast from the same sender: dropped, and
        //     the repair throttle allows no second request. 25 ms clears the
        //     per-pair broadcast interval (20 ms) but refills only half a
        //     budget token, and is far inside the 30 s repair throttle.
        clock.advance_time(std::time::Duration::from_millis(25));
        handle_pure_network_message_v1(
            broadcast(broadcast_key, vec![2, 3, 4]),
            Some(sender_a),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a budget drop");
        assert_eq!(budget.dropped_total(), 5);
        assert!(
            drain_resync_targets(&mut notification_rx, broadcast_key).is_empty(),
            "the per-(contract, sender) throttle bounds budget-drop repairs"
        );

        // 2. A routed client write is never checked against the budget.
        let sender_b: SocketAddr = "127.0.0.1:15202".parse().unwrap();
        let _dispatched: Result<_, tokio::time::error::Elapsed> = tokio::time::timeout(
            short,
            handle_pure_network_message_v1(
                NetMessageV1::Update(UpdateMsg::RequestUpdate {
                    id: Transaction::new::<UpdateMsg>(),
                    key: request_key,
                    related_contracts: freenet_stdlib::prelude::RelatedContracts::default(),
                    value: freenet_stdlib::prelude::WrappedState::new(vec![7, 8, 9]),
                }),
                Some(sender_b),
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            ),
        )
        .await;
        assert_eq!(op_manager.ring.update_rate_limiter.rejected_total(), 0);
        assert_eq!(
            budget.dropped_total(),
            5,
            "a RequestUpdate must not be dropped by the budget: UPDATE is \
             fire-and-forget, so its originator has already reported success"
        );
        assert!(drain_resync_targets(&mut notification_rx, request_key).is_empty());

        // 3. A contract this node merged but does not hold: over budget, so the
        //    broadcast is dropped, but with no repair (Gate B).
        let sender_c: SocketAddr = "127.0.0.1:15203".parse().unwrap();
        handle_pure_network_message_v1(
            broadcast(unheld_key, vec![4, 5, 6]),
            Some(sender_c),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a budget drop");
        assert_eq!(op_manager.ring.update_rate_limiter.rejected_total(), 0);
        assert_eq!(
            budget.dropped_total(),
            6,
            "an over-budget contract is dropped whether or not this node holds it"
        );
        assert!(
            drain_resync_targets(&mut notification_rx, unheld_key).is_empty(),
            "no repair for a contract this node does not hold (Gate B)"
        );

        // 4. A broadcast the per-pair limiter refuses never reaches the budget.
        let sender_d: SocketAddr = "127.0.0.1:15204".parse().unwrap();
        assert!(
            op_manager
                .ring
                .update_rate_limiter
                .check_and_record(
                    sender_d,
                    *broadcast_key.id(),
                    crate::ring::update_rate_limit::UpdateClass::Broadcast,
                )
                .is_allowed(),
            "premise: priming a fresh pair is allowed"
        );
        handle_pure_network_message_v1(
            broadcast(broadcast_key, vec![9, 9, 9]),
            Some(sender_d),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a rate-limited drop");
        assert_eq!(
            op_manager.ring.update_rate_limiter.rejected_total(),
            1,
            "premise: the primed pair is refused by the per-pair limiter"
        );
        assert_eq!(
            budget.dropped_total(),
            6,
            "the budget is checked after the per-pair limiter, so a refused \
             broadcast is not also counted as a budget drop"
        );

        // 5. Positive control: a held contract with a TRACKED, partly spent
        //    bucket (tokens left) is admitted. It reaches a driver, so bound it
        //    as above.
        for _ in 0..(MERGE_BUDGET_BURST as usize - 5) {
            budget.charge_changed(*control_key.id());
        }
        assert_eq!(
            budget.admit(*control_key.id()),
            MergeBudgetDecision::Allowed
        );
        let rejected_before = op_manager.ring.update_rate_limiter.rejected_total();
        let sender_e: SocketAddr = "127.0.0.1:15205".parse().unwrap();
        let _dispatched: Result<_, tokio::time::error::Elapsed> = tokio::time::timeout(
            short,
            handle_pure_network_message_v1(
                broadcast(control_key, vec![5, 5, 5]),
                Some(sender_e),
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            ),
        )
        .await;
        assert_eq!(
            budget.dropped_total(),
            6,
            "a contract with tokens left is admitted"
        );
        assert_eq!(
            op_manager.ring.update_rate_limiter.rejected_total(),
            rejected_before,
            "premise: the per-pair limiter admitted it, so the budget decided"
        );
        assert!(drain_resync_targets(&mut notification_rx, control_key).is_empty());
    }

    /// #5510 gate A: a refusal that is NOT `Rejected` must emit NO repair.
    ///
    /// `SenderNewPairBudget` is the dangerous one and the reason this test
    /// exists. That decision means a sender is churning FRESH contract ids past
    /// its #4997 burst, so every downstream gate is vacant BY CONSTRUCTION: a
    /// fresh `(contract, sender)` key means `begin_resync_request` grants, and a
    /// fresh contract means `resync_emit_limiter` grants. An emit hung off this
    /// decision would therefore fire at roughly one ResyncRequest per refused
    /// message, straight back at the flooder, each one inviting a full-state
    /// `ResyncResponse` that the correlation record authorizes into a WASM
    /// merge. The whole point of the #4997 budget is that traffic over it is
    /// FREE to refuse.
    ///
    /// The `rate_limited_broadcast_emits_throttled_resync_request` sibling
    /// primes the pair first, so it only ever exercises `Rejected`; this is the
    /// arm it cannot reach. Verified against the mutation: moving the emit back
    /// out of the `Rejected` arm (where it sat before review) makes this FAIL.
    // Gated like its siblings above: the harness seeds state with
    // `store_state_sync`, which exists only on the redb backend.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn sender_new_pair_budget_refusal_emits_no_repair() {
        use crate::message::{DeltaOrFullState, NetMessageV1};
        use crate::operations::test_utils::MockNetworkBridge;
        use crate::operations::update::UpdateMsg;
        use crate::ring::update_rate_limit::UpdateClass;
        use crate::util::time_source::SharedMockTimeSource;

        let clock = SharedMockTimeSource::new();
        let config_args = crate::config::ConfigArgs {
            id: Some("new-pair-budget-no-repair-5510".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        node_config.update_rate_limit_time_source_override =
            Some(std::sync::Arc::new(clock.clone()));

        let (mut notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14300".parse().unwrap());

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([41u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([42u8; 32]),
        );
        let sender_addr: SocketAddr = "127.0.0.1:15200".parse().unwrap();

        // HOLD the contract, so gate B is satisfied and cannot be what makes
        // this pass — the assertion must be about gate A alone.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("storage");
        storage
            .store_state_sync(&key, freenet_stdlib::prelude::WrappedState::new(vec![7u8]))
            .expect("store state");
        op_manager.ring.set_hosting_storage(storage);
        op_manager
            .ring
            .add_client_subscription(key.id(), crate::client_events::ClientId::FIRST);
        assert!(
            op_manager.ring.should_summarize_or_broadcast(&key),
            "precondition: gate B must PASS, so only gate A can suppress the repair"
        );

        // Drive the NODE's OWN limiter into the state under test rather than a
        // stand-in: spend this sender's whole #4997 fresh-pair burst on distinct
        // contract ids. The clock is frozen, so the bucket cannot refill and the
        // next fresh pair — `key` — is refused with `SenderNewPairBudget`. This
        // is exactly the flooder shape the decision exists for.
        for i in 0..2048u32 {
            let churn = freenet_stdlib::prelude::ContractInstanceId::new({
                let mut id = [0u8; 32];
                id[..4].copy_from_slice(&i.to_le_bytes());
                id[4] = 0xAB;
                id
            });
            op_manager.ring.update_rate_limiter.check_and_record(
                sender_addr,
                churn,
                UpdateClass::Broadcast,
            );
        }
        assert!(
            matches!(
                op_manager.ring.update_rate_limiter.check_and_record(
                    sender_addr,
                    *key.id(),
                    UpdateClass::Broadcast
                ),
                crate::ring::update_rate_limit::RateLimitDecision::SenderNewPairBudget
            ),
            "precondition: after spending the whole fresh-pair burst on a frozen \
             clock, the next fresh pair must be refused with SenderNewPairBudget"
        );
        let budget_refusals_before = op_manager
            .ring
            .update_rate_limiter
            .new_pair_budget_rejected_total();

        let bridge = MockNetworkBridge::new();
        let mut listener: Box<dyn NetEventRegister> =
            Box::new(crate::tracing::DynamicRegister::new(vec![]));

        handle_pure_network_message_v1(
            NetMessageV1::Update(UpdateMsg::BroadcastTo {
                id: Transaction::new::<UpdateMsg>(),
                key,
                payload: DeltaOrFullState::Delta(vec![1, 2, 3]),
                sender_summary_bytes: Vec::new(),
            }),
            Some(sender_addr),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a new-pair-budget drop");

        assert_eq!(
            op_manager
                .ring
                .update_rate_limiter
                .new_pair_budget_rejected_total(),
            budget_refusals_before + 1,
            "precondition: the dispatch must have been refused by the new-pair \
             budget, not by the per-pair interval"
        );

        let mut emitted = Vec::new();
        while let Ok(ev) = notification_rx.notifications_receiver.try_recv() {
            if let either::Either::Right(NodeEvent::SendInterestMessage {
                message: crate::message::InterestMessage::ResyncRequest { key: k },
                ..
            }) = ev
            {
                emitted.push(k);
            }
        }
        assert!(
            emitted.is_empty(),
            "#5510 gate A: a SenderNewPairBudget refusal MUST emit no repair — \
             every gate downstream is vacant for a fresh contract id, so this \
             would be ~1 ResyncRequest per refused message back at a flooder, \
             each inviting a full-state response into a WASM merge. Got {emitted:?}"
        );
        assert_eq!(
            op_manager.interest_manager.outstanding_resync_retries(),
            0,
            "and it must take no node-wide follow-up slot"
        );
    }

    /// #5510 gate B: a `Rejected` broadcast for a contract this node does NOT
    /// hold must emit no repair.
    ///
    /// `key` is attacker-supplied and nothing before this point validates it.
    /// The queue-full call sites in `op_ctx_task` are reached only after
    /// `update_contract` returned `ContractQueueFull`, which proves the executor
    /// holds the contract; the dispatch arm proves nothing. Without the gate an
    /// attacker picks unlimited fresh keys, and because every key is a fresh
    /// throttle entry AND a fresh emit-limiter bucket, none of the per-key
    /// bounds bind.
    ///
    /// Same harness as `rate_limited_broadcast_emits_throttled_resync_request`
    /// with one difference — no stored state and no subscription — so a failure
    /// here is specifically the missing hosting gate.
    // Gated like its siblings above: the harness seeds state with
    // `store_state_sync`, which exists only on the redb backend.
    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn rate_limited_broadcast_for_an_unheld_contract_emits_no_repair() {
        use crate::message::{DeltaOrFullState, NetMessageV1};
        use crate::operations::test_utils::MockNetworkBridge;
        use crate::operations::update::UpdateMsg;
        use crate::ring::update_rate_limit::UpdateClass;
        use crate::util::time_source::SharedMockTimeSource;

        let clock = SharedMockTimeSource::new();
        let config_args = crate::config::ConfigArgs {
            id: Some("unheld-contract-no-repair-5510".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        node_config.update_rate_limit_time_source_override =
            Some(std::sync::Arc::new(clock.clone()));

        let (mut notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14400".parse().unwrap());

        // An EMPTY store: the key below is not held, and with a store attached
        // `contract_state_present` answers honestly rather than conservatively.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("storage");
        op_manager.ring.set_hosting_storage(storage);

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([51u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([52u8; 32]),
        );
        let sender_addr: SocketAddr = "127.0.0.1:15300".parse().unwrap();

        assert!(
            !op_manager.ring.should_summarize_or_broadcast(&key),
            "precondition: this node must NOT hold the contract"
        );

        // Prime the pair so the dispatch below is a `Rejected` refusal — the one
        // decision that DOES carry a repair. Only gate B can suppress it.
        assert!(
            op_manager
                .ring
                .update_rate_limiter
                .check_and_record(sender_addr, *key.id(), UpdateClass::Broadcast)
                .is_allowed(),
            "precondition: the first broadcast for a fresh pair must be allowed"
        );

        let bridge = MockNetworkBridge::new();
        let mut listener: Box<dyn NetEventRegister> =
            Box::new(crate::tracing::DynamicRegister::new(vec![]));

        handle_pure_network_message_v1(
            NetMessageV1::Update(UpdateMsg::BroadcastTo {
                id: Transaction::new::<UpdateMsg>(),
                key,
                payload: DeltaOrFullState::Delta(vec![1, 2, 3]),
                sender_summary_bytes: Vec::new(),
            }),
            Some(sender_addr),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a rate-limited drop");

        assert_eq!(
            op_manager.ring.update_rate_limiter.rejected_total(),
            1,
            "precondition: the dispatch must have been refused as `Rejected`, the \
             decision that carries a repair"
        );

        let mut emitted = Vec::new();
        while let Ok(ev) = notification_rx.notifications_receiver.try_recv() {
            if let either::Either::Right(NodeEvent::SendInterestMessage {
                message: crate::message::InterestMessage::ResyncRequest { key: k },
                ..
            }) = ev
            {
                emitted.push(k);
            }
        }
        assert!(
            emitted.is_empty(),
            "#5510 gate B: a rate-limited broadcast for a contract we do NOT hold \
             MUST emit no repair — `key` is attacker-supplied, and without this \
             gate unlimited fresh keys each get a fresh throttle entry and a fresh \
             emit-limiter bucket, so no per-key bound binds. Got {emitted:?}"
        );
        assert_eq!(
            op_manager.interest_manager.outstanding_resync_retries(),
            0,
            "and it must take no node-wide follow-up slot"
        );
    }

    /// ANT-2026-0ILTPRIJ: a `PutMsg::ProbeReconcile` delivers a delta that is
    /// merged like an UPDATE, so it must be charged to the UPDATE rate limiter.
    /// Before the fix the PUT dispatch went straight to the driver and the
    /// limiter never saw it. The reconcile has its own class, so a
    /// `RequestUpdate` right after it from the same sender is still admitted.
    #[tokio::test]
    async fn probe_reconcile_is_charged_to_the_update_rate_limiter() {
        use crate::message::NetMessageV1;
        use crate::operations::put::PutMsg;
        use crate::operations::test_utils::MockNetworkBridge;
        use crate::ring::update_rate_limit::UpdateClass;
        use crate::util::time_source::SharedMockTimeSource;

        let clock = SharedMockTimeSource::new();
        let config_args = crate::config::ConfigArgs {
            id: Some("probe-reconcile-rate-limit".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let mut node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        node_config.update_rate_limit_time_source_override =
            Some(std::sync::Arc::new(clock.clone()));

        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let crate::node::EventLoopNotificationsReceiver {
            notifications_receiver: _notifications_receiver,
            mut op_execution_receiver,
        } = notification_rx;
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14401".parse().unwrap());

        // One summary-capable neighbour: a reconcile that reaches its driver on
        // this node (which does not hold the contract) is forwarded to it, and
        // the forward is what this test observes.
        let next_hop: SocketAddr = "127.0.0.1:15400".parse().unwrap();
        let next_hop_key = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.5),
            next_hop,
            next_hop_key.public().clone(),
            false,
        ));
        op_manager
            .ring
            .connection_manager
            .record_remote_version(next_hop, Some((0, 2, 200)));

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([61u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([62u8; 32]),
        );
        let sender_addr: SocketAddr = "127.0.0.1:15301".parse().unwrap();
        let bridge = MockNetworkBridge::new();
        let mut listener: Box<dyn NetEventRegister> =
            Box::new(crate::tracing::DynamicRegister::new(vec![]));

        let reconcile = |tx: Transaction| {
            NetMessageV1::Put(PutMsg::ProbeReconcile {
                id: tx,
                key,
                delta: freenet_stdlib::prelude::StateDelta::from(vec![1u8, 2, 3]),
                htl: 3,
                skip_list: Default::default(),
            })
        };

        // 1. The first reconcile from a fresh pair is admitted. On the frozen
        //    clock the pair's reconcile budget then stays spent.
        let allowed_tx = Transaction::new::<PutMsg>();
        handle_pure_network_message_v1(
            reconcile(allowed_tx),
            Some(sender_addr),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch");

        // 2. A second reconcile from the same sender for the same contract
        //    inside the interval is refused before its driver.
        let refused_tx = Transaction::new::<PutMsg>();
        handle_pure_network_message_v1(
            reconcile(refused_tx),
            Some(sender_addr),
            op_manager.clone(),
            bridge.clone(),
            listener.as_mut(),
            None,
        )
        .await
        .expect("dispatch must not error on a rate-limited drop");
        assert_eq!(
            op_manager.ring.update_rate_limiter.rejected_total(),
            1,
            "a second ProbeReconcile inside the interval must be refused by \
             the UPDATE rate limiter"
        );

        // 3. A routed RequestUpdate from the same sender for the same contract,
        //    at the same instant, is still admitted: the reconcile did not
        //    spend the request budget.
        assert!(
            op_manager
                .ring
                .update_rate_limiter
                .check_and_record(sender_addr, *key.id(), UpdateClass::Request)
                .is_allowed(),
            "a client's UPDATE right after its PUT's reconcile must not be refused"
        );

        // What reached the event loop: the admitted reconcile was forwarded,
        // the refused one never was.
        let mut forwarded = Vec::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while !forwarded.contains(&allowed_tx) {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, op_execution_receiver.recv()).await {
                Ok(Some((_reply, msg, _target))) => forwarded.push(*msg.id()),
                Ok(None) | Err(_) => break,
            }
        }
        while let Ok(Some((_reply, msg, _target))) = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            op_execution_receiver.recv(),
        )
        .await
        {
            forwarded.push(*msg.id());
        }
        assert!(
            forwarded.contains(&allowed_tx),
            "control: an admitted ProbeReconcile is forwarded by its driver, \
             or this test observes nothing; forwarded {forwarded:?}"
        );
        assert!(
            !forwarded.contains(&refused_tx),
            "a refused ProbeReconcile must not reach its relay driver"
        );
    }

    /// #4864 round-8 (Codex P1): an UNSOLICITED `ResyncResponse` — one with NO
    /// matching outstanding `ResyncRequest` we recorded for that
    /// `(contract, source)` — MUST be dropped by the correlation gate BEFORE any
    /// state is applied. This is the SECURITY property: the resync apply runs a
    /// full-state WASM merge that is deliberately NOT backoff-gated, so without
    /// the gate a peer could spray unsolicited full-state responses and burn a
    /// full WASM merge budget per message, bypassing every emitter-side rate
    /// limit (those only bound OUR requests). The gate
    /// (`outstanding_resync_requests.consume(..)`) runs before
    /// `notify_contract_handler(ContractHandlerEvent::UpdateQuery { .. })`, so an
    /// unsolicited response never reaches the contract handler at all.
    ///
    /// Asserts: (a) the handler returns `None`; (b) NO `UpdateQuery` ever reached
    /// the (stand-in) contract handler — the WASM-apply path was never entered;
    /// (c) the unsolicited-drop metric incremented exactly once.
    #[tokio::test]
    async fn resync_response_unsolicited_is_dropped_without_applying() {
        use crate::contract::ContractHandlerEvent;
        use std::sync::atomic::{AtomicBool, Ordering};

        // Build a real OpManager (same harness as
        // resync_request_for_held_contract_passes_gate_and_responds).
        let config_args = crate::config::ConfigArgs {
            id: Some("resync-resp-unsolicited-4864".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14200".parse().unwrap());

        // Stand-in contract handler: flips `update_query_seen` to true if it EVER
        // receives an UpdateQuery (proof the WASM-apply path was entered),
        // answering it so nothing hangs. For this test it must NEVER fire — any
        // event reaching the handler is the regression this guards against.
        let update_query_seen = std::sync::Arc::new(AtomicBool::new(false));
        let handler_flag = update_query_seen.clone();
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "a stand-in executor loop: it only serves the one \
                              query this test expects, and ContractHandlerEvent \
                              has 20+ variants — any other event reaching it is \
                              the regression under test, so it panics rather \
                              than falling through silently"
                )]
                let response = match ev {
                    ContractHandlerEvent::UpdateQuery { .. } => {
                        handler_flag.store(true, Ordering::SeqCst);
                        ContractHandlerEvent::UpdateResponse {
                            new_value: Ok(freenet_stdlib::prelude::WrappedState::new(vec![
                                1u8, 2, 3,
                            ])),
                            state_changed: true,
                        }
                    }
                    other => panic!(
                        "an unsolicited ResyncResponse must not reach the contract \
                         handler, got: {other:?}"
                    ),
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([202u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([203u8; 32]),
        );
        let source: SocketAddr = "127.0.0.1:15200".parse().unwrap();

        // NO outstanding entry seeded → the response is unsolicited.
        assert_eq!(
            op_manager.ring.outstanding_resync_requests.len(),
            0,
            "precondition: no outstanding ResyncRequest recorded for this (contract, source)"
        );

        crate::config::GlobalTestMetrics::reset();

        let response = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncResponse {
                key,
                state_bytes: vec![1u8, 2, 3],
                summary_bytes: vec![4u8, 5, 6],
            },
        )
        .await;

        // Give the (should-be-idle) handler task a scheduling window: if the gate
        // had wrongly forwarded an UpdateQuery, it would surface now. (The arm
        // AWAITS the handler round-trip, so a leak would already have set the flag
        // before the call above returned; this is belt-and-suspenders.)
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        assert!(
            response.is_none(),
            "an unsolicited ResyncResponse must produce no reply"
        );
        assert!(
            !update_query_seen.load(Ordering::SeqCst),
            "SECURITY (#4864 round-8): the correlation gate must drop the unsolicited \
             ResyncResponse BEFORE any UpdateQuery / WASM apply — the contract handler \
             must never see it"
        );
        assert_eq!(
            crate::config::GlobalTestMetrics::resync_responses_unsolicited(),
            1,
            "the unsolicited-drop must be counted exactly once (#4864 round-8)"
        );
    }

    /// Applied-payload record: a correlated `ResyncResponse` is applied even when
    /// its exact bytes are recorded as already merged. This node asked for the
    /// response because the states differ, and a quiet sender re-sends the same
    /// bytes every round, so a skip here could leave a divergence in place.
    #[tokio::test]
    async fn resync_response_applies_even_when_its_bytes_are_recorded() {
        use crate::contract::ContractHandlerEvent;
        use std::sync::atomic::{AtomicBool, Ordering};

        let config_args = crate::config::ConfigArgs {
            id: Some("resync-resp-applied-record".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14300".parse().unwrap());

        let update_query_seen = std::sync::Arc::new(AtomicBool::new(false));
        let handler_flag = update_query_seen.clone();
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "a stand-in executor loop serving the one query this \
                              test expects; any other event is unexpected"
                )]
                let response = match ev {
                    ContractHandlerEvent::UpdateQuery { .. } => {
                        handler_flag.store(true, Ordering::SeqCst);
                        ContractHandlerEvent::UpdateResponse {
                            new_value: Ok(freenet_stdlib::prelude::WrappedState::new(vec![
                                7u8, 7, 7,
                            ])),
                            state_changed: true,
                        }
                    }
                    other => panic!("unexpected handler event: {other:?}"),
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([204u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([205u8; 32]),
        );
        let source: SocketAddr = "127.0.0.1:15300".parse().unwrap();
        let state_bytes = vec![7u8, 7, 7];
        let _ = op_manager.ring.host_contract(
            key,
            state_bytes.len() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        let set = &op_manager.ring.applied_payloads;
        set.record_absorbed(&key, set.payload_hash(false, &state_bytes));
        assert!(set.contains(&key, set.payload_hash(false, &state_bytes)));
        let _correlated = op_manager
            .ring
            .outstanding_resync_requests
            .record(*key.id(), source);

        let response = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncResponse {
                key,
                state_bytes,
                summary_bytes: vec![1u8],
            },
        )
        .await;
        assert!(response.is_none());
        assert!(
            update_query_seen.load(Ordering::SeqCst),
            "a correlated ResyncResponse must reach the merge even when its bytes \
             are recorded as applied"
        );
    }

    /// #4864 round-8 (Codex P1): a SOLICITED `ResyncResponse` — one that matches
    /// an outstanding `ResyncRequest` we recorded — passes the correlation gate
    /// and IS applied (reaches the contract handler's `UpdateQuery`). Crucially
    /// the gate `consume`s the entry on first match, so an identical REPLAY of the
    /// same response finds nothing and is dropped WITHOUT a second apply — replay
    /// is dead.
    ///
    /// Asserts (first call): the `UpdateQuery` reached the handler (applied), and
    /// the outstanding entry was consumed (`len() == 0`), and the unsolicited-drop
    /// metric stayed 0. (Replay call): returns `None`, NO second `UpdateQuery`, and
    /// the unsolicited-drop metric incremented to 1.
    #[tokio::test]
    async fn resync_response_solicited_applies_then_replay_is_suppressed() {
        use crate::contract::ContractHandlerEvent;
        use std::sync::atomic::{AtomicBool, Ordering};

        // Build a real OpManager (same harness as
        // resync_request_for_held_contract_passes_gate_and_responds).
        let config_args = crate::config::ConfigArgs {
            id: Some("resync-resp-solicited-4864".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14300".parse().unwrap());

        // Stand-in contract handler: answers UpdateQuery with a SUCCESSFUL,
        // state-changed merge (mirrors the ResyncResponse arm's
        // `UpdateResponse { new_value: Ok(_), state_changed: true, .. }` match)
        // and records that the apply was reached.
        let update_query_seen = std::sync::Arc::new(AtomicBool::new(false));
        let handler_flag = update_query_seen.clone();
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                #[allow(
                    clippy::wildcard_enum_match_arm,
                    reason = "a stand-in executor loop: it only serves the one \
                              query this test expects, and ContractHandlerEvent \
                              has 20+ variants — any other event reaching it is \
                              an unexpected-input panic, not a silent fallthrough"
                )]
                let response = match ev {
                    ContractHandlerEvent::UpdateQuery { .. } => {
                        handler_flag.store(true, Ordering::SeqCst);
                        ContractHandlerEvent::UpdateResponse {
                            new_value: Ok(freenet_stdlib::prelude::WrappedState::new(vec![
                                9u8, 8, 7,
                            ])),
                            state_changed: true,
                        }
                    }
                    other => {
                        panic!("unexpected handler event in solicited-resync stand-in: {other:?}")
                    }
                };
                if ch_channel.send_to_sender(id, response).await.is_err() {
                    break;
                }
            }
        });

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([204u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([205u8; 32]),
        );
        let source: SocketAddr = "127.0.0.1:15300".parse().unwrap();
        let _ = op_manager.ring.host_contract(
            key,
            3,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );

        // Seed the outstanding entry: WE sent a ResyncRequest to `source` for
        // `key`, so the incoming response is solicited.
        assert!(
            op_manager
                .ring
                .outstanding_resync_requests
                .record(*key.id(), source),
            "seeding the outstanding entry must correlate (map is empty here)"
        );
        assert_eq!(
            op_manager.ring.outstanding_resync_requests.len(),
            1,
            "precondition: exactly one outstanding ResyncRequest recorded"
        );

        crate::config::GlobalTestMetrics::reset();

        // FIRST delivery: solicited → passes the gate → applied.
        let coverage = &op_manager.broadcast_coverage;
        let relayed = crate::ring::broadcast_coverage::test_support::relayed_update_in_flight(
            coverage,
            key.id(),
        );
        let resp1 = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncResponse {
                key,
                state_bytes: vec![1u8, 2, 3],
                summary_bytes: vec![4u8, 5, 6],
            },
        )
        .await;
        assert!(
            resp1.is_none(),
            "a ResyncResponse never produces a reply (it applies locally)"
        );
        assert!(
            update_query_seen.load(Ordering::SeqCst),
            "a solicited ResyncResponse must be applied (reach the UpdateQuery apply)"
        );
        crate::ring::broadcast_coverage::test_support::assert_write_reaches_everyone(
            coverage,
            key.id(),
            relayed,
            1,
        );
        assert_eq!(
            op_manager.ring.outstanding_resync_requests.len(),
            0,
            "the correlation gate must CONSUME the outstanding entry on apply (#4864 round-8)"
        );
        assert_eq!(
            crate::config::GlobalTestMetrics::resync_responses_unsolicited(),
            0,
            "a solicited response must NOT be counted as unsolicited"
        );

        // REPLAY: byte-identical response. The entry was already consumed, so the
        // gate finds nothing and drops it — no second apply.
        update_query_seen.store(false, Ordering::SeqCst);
        let resp2 = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncResponse {
                key,
                state_bytes: vec![1u8, 2, 3],
                summary_bytes: vec![4u8, 5, 6],
            },
        )
        .await;

        // Window for a wrongly-forwarded UpdateQuery to surface (belt-and-suspenders;
        // a real leak would have set the flag before the awaited call returned).
        tokio::task::yield_now().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        assert!(
            resp2.is_none(),
            "a replayed ResyncResponse must produce no reply"
        );
        assert!(
            !update_query_seen.load(Ordering::SeqCst),
            "SECURITY (#4864 round-8): a replayed ResyncResponse must NOT reach a second \
             UpdateQuery apply — consume-on-first-match makes replay dead"
        );
        assert_eq!(
            crate::config::GlobalTestMetrics::resync_responses_unsolicited(),
            1,
            "the replayed response must be counted as an unsolicited drop (#4864 round-8)"
        );
    }

    /// Regression test: a solicited `ResyncResponse` whose contract was
    /// concurrently evicted (`!may_merge_relayed_update`) must be dropped before
    /// `UpdateQuery` so it neither bumps `state_generation` (blocking disk
    /// reclamation) nor upserts a stale peer summary.
    #[tokio::test]
    async fn resync_response_dropped_when_contract_unhosted() {
        use crate::contract::ContractHandlerEvent;
        use std::sync::atomic::{AtomicBool, Ordering};

        let config_args = crate::config::ConfigArgs {
            id: Some("resync-resp-unhosted-drop".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14301".parse().unwrap());

        let update_query_seen = std::sync::Arc::new(AtomicBool::new(false));
        let handler_flag = update_query_seen.clone();
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                if let ContractHandlerEvent::UpdateQuery { .. } = ev {
                    handler_flag.store(true, Ordering::SeqCst);
                    if ch_channel
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::UpdateResponse {
                                new_value: Ok(freenet_stdlib::prelude::WrappedState::new(vec![1])),
                                state_changed: true,
                            },
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([206u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([207u8; 32]),
        );
        let source: SocketAddr = "127.0.0.1:15301".parse().unwrap();

        // Seed outstanding entry WITHOUT hosting the contract (simulates eviction race).
        assert!(
            op_manager
                .ring
                .outstanding_resync_requests
                .record(*key.id(), source)
        );
        assert!(!op_manager.ring.may_merge_relayed_update(&key));

        let resp = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncResponse {
                key,
                state_bytes: vec![1u8, 2, 3],
                summary_bytes: vec![4u8, 5, 6],
            },
        )
        .await;
        assert!(resp.is_none());
        assert!(
            !update_query_seen.load(Ordering::SeqCst),
            "ResyncResponse for an evicted/unhosted contract must not invoke UpdateQuery"
        );
        assert_eq!(
            op_manager.ring.outstanding_resync_requests.len(),
            0,
            "consumed correlation entry must not remain"
        );
    }

    /// Regression test: when a solicited `ResyncResponse` fails `UpdateQuery`
    /// with `missing contract parameters`, it triggers `try_auto_fetch_contract`
    /// when the contract is in use, and stays quiet when hosted without active
    /// demand (#4473).
    #[tokio::test]
    async fn resync_response_missing_params_auto_fetches_when_in_use_and_stays_quiet_otherwise() {
        use crate::contract::ContractHandlerEvent;

        let config_args = crate::config::ConfigArgs {
            id: Some("resync-resp-missing-params".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14302".parse().unwrap());

        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                if let ContractHandlerEvent::UpdateQuery { key, .. } = ev {
                    if ch_channel
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::UpdateResponse {
                                new_value: Err(crate::contract::ExecutorError::request(
                                    freenet_stdlib::client_api::RequestError::ContractError(
                                        freenet_stdlib::client_api::ContractError::Put {
                                            key,
                                            cause: "missing contract parameters".into(),
                                        },
                                    ),
                                )),
                                state_changed: false,
                            },
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let source: SocketAddr = "127.0.0.1:15302".parse().unwrap();
        let source_key = crate::transport::TransportKeypair::new();
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.5),
            source,
            source_key.public().clone(),
            false,
        ));

        // 1. Hosted + in use -> triggers try_auto_fetch_contract.
        let key_in_use = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([208u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([209u8; 32]),
        );
        let _ = op_manager.ring.host_contract(
            key_in_use,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        op_manager
            .ring
            .add_client_subscription(key_in_use.id(), crate::client_events::ClientId::next());
        assert!(
            op_manager
                .ring
                .outstanding_resync_requests
                .record(*key_in_use.id(), source)
        );
        let _ = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncResponse {
                key: key_in_use,
                state_bytes: vec![1u8, 2, 3],
                summary_bytes: vec![4u8],
            },
        )
        .await;
        assert!(
            op_manager
                .pending_contract_fetches
                .contains_key(key_in_use.id()),
            "ResyncResponse missing-params on in-use contract must trigger auto-fetch"
        );

        // 2. Hosted but NOT in use -> stays quiet (#4473).
        let key_idle = freenet_stdlib::prelude::ContractKey::from_id_and_code(
            freenet_stdlib::prelude::ContractInstanceId::new([210u8; 32]),
            freenet_stdlib::prelude::CodeHash::new([211u8; 32]),
        );
        let _ = op_manager.ring.host_contract(
            key_idle,
            8,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::Other,
        );
        assert!(
            op_manager
                .ring
                .outstanding_resync_requests
                .record(*key_idle.id(), source)
        );
        let _ = handle_interest_sync_message(
            &op_manager,
            source,
            crate::message::InterestMessage::ResyncResponse {
                key: key_idle,
                state_bytes: vec![1u8, 2, 3],
                summary_bytes: vec![4u8],
            },
        )
        .await;
        assert!(
            !op_manager
                .pending_contract_fetches
                .contains_key(key_idle.id()),
            "ResyncResponse missing-params on non-in-use contract must stay quiet"
        );
    }

    /// Regression test: when a solicited `ResyncResponse` fails `UpdateQuery`,
    /// it must NEVER upsert the sender's summary into `interest_manager`:
    /// - `InvalidUpdate` exec rejection records `MergeFailureClass::Invalid` in `merge_backoff`
    /// - `ContractQueueFull` and `SchedulerOverloaded` do NOT record `merge_backoff`
    /// - WASM compute timeout records `MergeFailureClass::Timeout` (contract-wide `InBackoff` at 1)
    /// - `missing_contract_parameters` does NOT upsert summary and does NOT record `merge_backoff`
    #[tokio::test]
    async fn resync_response_failed_apply_does_not_poison_summary_and_records_merge_backoff() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU8, Ordering};

        use crate::contract::{ContractHandlerEvent, ContractQueueFull, ExecutorError};
        use crate::ring::merge_backoff::{MergeDecision, merge_payload_hash};

        let config_args = crate::config::ConfigArgs {
            id: Some("resync-resp-failed-apply".to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, mut ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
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
        op_manager
            .ring
            .connection_manager
            .set_own_addr_local_for_test("127.0.0.1:14312".parse().unwrap());

        // Failure mode selector:
        // 0 = InvalidUpdate, 1 = ContractQueueFull, 2 = SchedulerOverloaded,
        // 3 = ComputeTimeout (WASM timeout), 4 = missing_contract_parameters
        let failure_mode = Arc::new(AtomicU8::new(0));
        let failure_mode_handler = Arc::clone(&failure_mode);
        let _handler = tokio::spawn(async move {
            while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                if let ContractHandlerEvent::UpdateQuery { key, .. } = ev {
                    let err: ExecutorError = match failure_mode_handler.load(Ordering::SeqCst) {
                        0 => {
                            let req: freenet_stdlib::client_api::RequestError =
                                freenet_stdlib::client_api::ContractError::update_exec_error(
                                    key,
                                    "invalid contract update",
                                )
                                .into();
                            req.into()
                        }
                        1 => ExecutorError::other(ContractQueueFull),
                        2 => ExecutorError::test_host_scheduler_timeout(key),
                        3 => ExecutorError::test_host_compute_timeout(key),
                        4 => {
                            ExecutorError::request(freenet_stdlib::client_api::ContractError::Put {
                                key,
                                cause: "missing contract parameters".into(),
                            })
                        }
                        other => panic!("unexpected failure_mode {other}"),
                    };
                    if ch_channel
                        .send_to_sender(
                            id,
                            ContractHandlerEvent::UpdateResponse {
                                new_value: Err(err),
                                state_changed: false,
                            },
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let source: SocketAddr = "127.0.0.1:15312".parse().unwrap();
        let other_peer: SocketAddr = "127.0.0.1:15399".parse().unwrap();
        let source_key = crate::transport::TransportKeypair::new();
        let peer_key = crate::ring::PeerKey::from(source_key.public().clone());
        assert!(op_manager.ring.connection_manager.add_connection(
            crate::ring::Location::new(0.5),
            source,
            source_key.public().clone(),
            false,
        ));

        let make_hosted_key = |seed: u8| {
            let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
                freenet_stdlib::prelude::ContractInstanceId::new([seed; 32]),
                freenet_stdlib::prelude::CodeHash::new([seed.wrapping_add(1); 32]),
            );
            let _ = op_manager.ring.host_contract(
                key,
                8,
                crate::ring::AccessType::Get,
                crate::ring::HostingCause::Other,
            );
            key
        };

        let run_case = |mode: u8,
                        key: freenet_stdlib::prelude::ContractKey,
                        state_bytes: Vec<u8>| {
            let op_manager = Arc::clone(&op_manager);
            let failure_mode = Arc::clone(&failure_mode);
            let peer_key = peer_key.clone();
            async move {
                failure_mode.store(mode, Ordering::SeqCst);
                assert!(
                    op_manager
                        .ring
                        .outstanding_resync_requests
                        .record(*key.id(), source)
                );
                let reply = handle_interest_sync_message(
                    &op_manager,
                    source,
                    crate::message::InterestMessage::ResyncResponse {
                        key,
                        state_bytes,
                        summary_bytes: vec![0xAAu8, 0xBB],
                    },
                )
                .await;
                assert!(reply.is_none());
                assert!(
                    op_manager
                        .interest_manager
                        .get_peer_summary(&key, &peer_key)
                        .is_none(),
                    "mode {mode}: failed ResyncResponse apply must NOT upsert sender summary into interest_manager"
                );
            }
        };

        // Case 0: InvalidUpdate -> records MergeFailureClass::Invalid (exact payload memoized,
        // fresh payload from another peer still Allowed).
        let key_invalid = make_hosted_key(212);
        let invalid_bytes = vec![9u8, 8, 7, 6];
        run_case(0, key_invalid, invalid_bytes.clone()).await;
        assert_eq!(
            op_manager.ring.merge_backoff.check(
                key_invalid.id(),
                source,
                merge_payload_hash(false, &invalid_bytes)
            ),
            MergeDecision::KnownFailedPayload,
            "InvalidUpdate ResyncResponse must record failure in merge_backoff"
        );
        assert_eq!(
            op_manager.ring.merge_backoff.check(
                key_invalid.id(),
                other_peer,
                merge_payload_hash(false, &[1, 2, 3])
            ),
            MergeDecision::Allow,
            "single InvalidUpdate ResyncResponse must not trigger contract-wide Timeout quarantine"
        );

        // Case 1: ContractQueueFull -> must NOT record merge_backoff or upsert summary.
        let key_qfull = make_hosted_key(214);
        let qfull_bytes = vec![11u8, 12, 13, 14];
        run_case(1, key_qfull, qfull_bytes.clone()).await;
        assert_eq!(
            op_manager.ring.merge_backoff.check(
                key_qfull.id(),
                source,
                merge_payload_hash(false, &qfull_bytes)
            ),
            MergeDecision::Allow,
            "ContractQueueFull ResyncResponse must NOT record merge_backoff"
        );

        // Case 2: SchedulerOverloaded -> must NOT record merge_backoff or upsert summary.
        let key_sched = make_hosted_key(216);
        let sched_bytes = vec![21u8, 22, 23, 24];
        run_case(2, key_sched, sched_bytes.clone()).await;
        assert_eq!(
            op_manager.ring.merge_backoff.check(
                key_sched.id(),
                source,
                merge_payload_hash(false, &sched_bytes)
            ),
            MergeDecision::Allow,
            "SchedulerOverloaded ResyncResponse must NOT record merge_backoff"
        );

        // Case 3: WASM compute timeout -> records MergeFailureClass::Timeout
        // (contract-wide InBackoff at 1 failure, blocking even a fresh payload
        // from a different peer).
        let key_timeout = make_hosted_key(218);
        let timeout_bytes = vec![31u8, 32, 33, 34];
        run_case(3, key_timeout, timeout_bytes).await;
        assert_eq!(
            op_manager.ring.merge_backoff.check(
                key_timeout.id(),
                other_peer,
                merge_payload_hash(false, &[99, 98, 97])
            ),
            MergeDecision::InBackoff,
            "WASM compute timeout ResyncResponse must record MergeFailureClass::Timeout"
        );

        // Case 4: missing_contract_parameters -> must NOT upsert summary or record merge_backoff.
        let key_missing = make_hosted_key(220);
        let missing_bytes = vec![41u8, 42, 43, 44];
        run_case(4, key_missing, missing_bytes.clone()).await;
        assert_eq!(
            op_manager.ring.merge_backoff.check(
                key_missing.id(),
                source,
                merge_payload_hash(false, &missing_bytes)
            ),
            MergeDecision::Allow,
            "missing_contract_parameters ResyncResponse must NOT record merge_backoff"
        );
    }

    /// #4864 round-8 (Codex P1) source-scrape pin: the `ResyncResponse` receive
    /// arm MUST require-and-consume an outstanding `ResyncRequest`
    /// (`outstanding_resync_requests.consume(..)`) BEFORE it applies the state via
    /// `ContractHandlerEvent::UpdateQuery`. If the consume ever moves after (or is
    /// downgraded to a non-consuming peek), an unsolicited or replayed
    /// ResyncResponse would reach the un-backoff-gated full-state WASM merge —
    /// exactly the DoS surface the behavioral tests above guard against.
    #[test]
    fn resync_response_arm_consumes_outstanding_before_apply() {
        let src = include_str!("node.rs");
        let arm = src
            .find(r#"event = "resync_response_received""#)
            .expect("ResyncResponse receive anchor not found");
        let region = &src[arm..];
        let consume = region.find("outstanding_resync_requests").expect(
            "ResyncResponse arm must correlate via outstanding_resync_requests (#4864 round-8)",
        );
        let apply = region
            .find("ContractHandlerEvent::UpdateQuery")
            .expect("ResyncResponse arm must apply via UpdateQuery");
        assert!(
            consume < apply,
            "outstanding_resync_requests.consume MUST run BEFORE the UpdateQuery apply so an \
             unsolicited/replayed ResyncResponse never reaches WASM (#4864 round-8)"
        );
        assert!(
            region[consume..(consume + 120).min(region.len())].contains(".consume("),
            "the correlation must be a require-and-consume (.consume), not a peek"
        );
        // #6582: the deadline is sized from the response, so the call must pass
        // the received length (state plus summary). Bounded to the call's own
        // argument list: from the receiver up to the `) {` that opens the
        // rejection branch.
        let call_end = region[consume..]
            .find(") {")
            .expect("the consume call must be the `if !..` condition")
            + consume;
        let call = &region[consume..call_end];
        assert!(
            call.contains("state_bytes.len() + summary_bytes.len()"),
            "consume must receive the response's size (state plus summary) so a \
             large response gets its size-based deadline (#6582), got: {call}"
        );
    }

    // Superseded: Old addr-only equality (same_addr_different_keys → equal) was replaced
    // with full-field equality (addr + pub_key) in #3616. Kept as historical documentation
    // of the old behavior.
    #[ignore]
    #[rstest]
    #[case::same_addr_different_keys(8080, 8080, true)]
    #[case::different_addr_same_key(8080, 8081, false)]
    fn test_peer_id_equality(#[case] port1: u16, #[case] port2: u16, #[case] expected_equal: bool) {
        let keypair1 = TransportKeypair::new();
        let keypair2 = TransportKeypair::new();
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port1);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), port2);
        // Old behavior: PeerId equality was addr-only, so same_addr_different_keys was true.
        // New behavior: equality uses full fields, so same_addr_different_keys is false.
        let peer1 = PeerId::new(keypair1.public().clone(), addr1);
        let peer2 = PeerId::new(keypair2.public().clone(), addr2);
        assert_eq!(peer1 == peer2, expected_equal);
    }

    // PeerId (KnownPeerKeyLocation) equality tests
    // PeerId now uses full-field equality (both addr and pub_key), matching identity semantics.
    #[test]
    fn test_peer_id_equality_same_key_same_addr() {
        let keypair = TransportKeypair::new();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8080);
        let peer1 = PeerId::new(keypair.public().clone(), addr);
        let peer2 = PeerId::new(keypair.public().clone(), addr);
        assert_eq!(peer1, peer2);
    }

    #[test]
    fn test_peer_id_equality_different_key_same_addr() {
        let keypair1 = TransportKeypair::new();
        let keypair2 = TransportKeypair::new();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8080);
        // Different keys at same addr are different peers (key is identity)
        let peer1 = PeerId::new(keypair1.public().clone(), addr);
        let peer2 = PeerId::new(keypair2.public().clone(), addr);
        assert_ne!(peer1, peer2);
    }

    #[test]
    fn test_peer_id_equality_different_addr() {
        let keypair = TransportKeypair::new();
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8080);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8081);
        let peer1 = PeerId::new(keypair.public().clone(), addr1);
        let peer2 = PeerId::new(keypair.public().clone(), addr2);
        assert_ne!(peer1, peer2);
    }

    #[rstest]
    #[case::lower_port_first(8080, 8081)]
    #[case::high_port_diff(1024, 65535)]
    fn test_peer_id_ordering(#[case] lower_port: u16, #[case] higher_port: u16) {
        let keypair = TransportKeypair::new();
        let addr1 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), lower_port);
        let addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), higher_port);

        let peer1 = PeerId::new(keypair.public().clone(), addr1);
        let peer2 = PeerId::new(keypair.public().clone(), addr2);

        assert!(peer1 < peer2);
        assert!(peer2 > peer1);
    }

    #[test]
    fn test_peer_id_hash_consistency() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let keypair = TransportKeypair::new();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 8080);

        let peer1 = PeerId::new(keypair.public().clone(), addr);
        let peer2 = PeerId::new(keypair.public().clone(), addr);

        let mut hasher1 = DefaultHasher::new();
        let mut hasher2 = DefaultHasher::new();
        peer1.hash(&mut hasher1);
        peer2.hash(&mut hasher2);

        // Same key + same address should produce same hash
        assert_eq!(hasher1.finish(), hasher2.finish());
    }

    #[test]
    fn test_peer_id_random_produces_unique() {
        let peer1 = PeerId::random();
        let peer2 = PeerId::random();

        // Random peers should have different addresses (with high probability)
        assert_ne!(peer1.socket_addr(), peer2.socket_addr());
    }

    #[test]
    fn test_peer_id_serialization() {
        let peer = PeerId::random();
        let bytes = peer.to_bytes();
        assert!(!bytes.is_empty());

        // Should be deserializable
        let deserialized: PeerId = bincode::deserialize(&bytes).unwrap();
        assert_eq!(peer.socket_addr(), deserialized.socket_addr());
    }

    #[test]
    fn test_peer_id_display() {
        let peer = PeerId::random();
        let display = format!("{}", peer);
        let debug = format!("{:?}", peer);

        // Display and Debug should produce the same output
        assert_eq!(display, debug);
        // Should not be empty
        assert!(!display.is_empty());
    }

    // InitPeerNode tests
    #[test]
    fn test_init_peer_node_construction() {
        let keypair = TransportKeypair::new();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), 8080);
        let peer_key_location = PeerKeyLocation::new(keypair.public().clone(), addr);
        let location = Location::new(0.5);

        let init_peer = InitPeerNode::new(peer_key_location.clone(), location);

        assert_eq!(init_peer.peer_key_location, peer_key_location);
        assert_eq!(init_peer.location, location);
    }

    // Tests for `try_forward_driver_reply`.
    //
    // The bypass routes a reply directly to an awaiting
    // `OpCtx::send_and_await` caller. These tests cover the
    // helper's contract; end-to-end branch coverage lives in the
    // per-driver tests.
    mod callback_forward_tests {
        use super::super::try_forward_driver_reply;
        use crate::message::{MessageStats, NetMessage, NetMessageV1, Transaction};
        use crate::operations::connect::ConnectMsg;

        fn dummy_reply() -> NetMessage {
            NetMessage::V1(NetMessageV1::Aborted(Transaction::new::<ConnectMsg>()))
        }

        // ───────────────────────────────────────────────────────────
        // Tests for `try_forward_driver_reply`.
        //
        // The bypass routes a reply directly to an awaiting
        // `OpCtx::send_and_await` caller. These tests cover the
        // helper's contract; end-to-end branch coverage lives in the
        // per-driver tests.
        // ───────────────────────────────────────────────────────────

        #[tokio::test]
        async fn bypass_forwards_when_callback_registered() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let reply = dummy_reply();
            let expected_id = *reply.id();

            let taken = try_forward_driver_reply(Some(&tx), reply, "subscribe");
            assert!(taken, "callback present → bypass must be taken");

            let received = rx
                .try_recv()
                .expect("helper should forward the reply to the callback");
            match received {
                crate::node::WaiterReply::Reply(msg)
                | crate::node::WaiterReply::ReplyFrom { reply: msg, .. } => {
                    assert_eq!(*msg.id(), expected_id)
                }
                other @ (crate::node::WaiterReply::PeerDisconnected { .. }
                | crate::node::WaiterReply::UpstreamConnectFailed { .. }) => {
                    panic!("expected WaiterReply::Reply, got: {other:?}")
                }
            }
        }

        #[tokio::test]
        async fn bypass_returns_false_when_no_callback() {
            // No callback registered → caller must fall through to legacy
            // `handle_op_request`. The helper must not panic and must
            // return `false`.
            let taken = try_forward_driver_reply(None, dummy_reply(), "subscribe");
            assert!(!taken, "no callback → bypass must not be taken");
        }

        #[tokio::test]
        async fn bypass_returns_true_even_when_receiver_dropped() {
            // Structural rule: once a callback is registered, the bypass
            // is taken — the legacy path must NOT run regardless of
            // whether the task-side receiver is still alive. If the task
            // was cancelled and dropped its receiver, `try_send` fails
            // with `Closed` and we log, but we still return `true` so
            // the caller returns `Ok(None)` from the pipeline.
            //
            // Running `handle_op_request` in this case would call
            // `load_or_init` on an empty DashMap and return
            // `OpNotPresent`, which is meaningless for a tx owned by a
            // (now-dead) task and pointlessly wastes a pipeline
            // iteration.
            let (tx, rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            drop(rx);

            let taken = try_forward_driver_reply(Some(&tx), dummy_reply(), "subscribe");
            assert!(
                taken,
                "callback present but receiver dropped → bypass still taken"
            );
        }

        // Note: the behavioral contract of the dropped-reply path (drop the
        // reply, never block, still return `true`) is already pinned for both
        // the closed-receiver and full-channel cases by
        // `bypass_returns_true_even_when_receiver_dropped` and
        // `bypass_does_not_block_when_channel_already_full`. The pin test
        // below guards that the drop is logged at `debug`, never at the alarm
        // levels (`error` / `warn`).

        /// Pin the log level of the dropped-reply path in
        /// `try_forward_driver_reply`. A `try_send` failure here is always a
        /// benign, intentionally-lossy drop — either a closed receiver (caller
        /// finished / cancelled / timed out, dominated by SUBSCRIBE renewals,
        /// see issue #4350) or a full reply channel (CONNECT's capacity-N
        /// fan-in overflow, or a capacity-1 duplicate). Per
        /// `.claude/rules/operations.md` ("WHEN a reply arrives with no waiter
        /// → Benign → debug log") and `channel-safety.md` (drop-when-full is
        /// intended), it MUST be logged at `debug` — never `error` (which
        /// produced ~30/hr false-alarm errors on nova after the v0.2.69
        /// rollout) and never `warn` (CONNECT legitimately reaches the
        /// full-channel case under load, so warning on it is also a false
        /// alarm).
        ///
        /// Reads `node.rs` at compile time and asserts this function's body
        /// logs at `debug` and contains no `error!` / `warn!`. A refactor that
        /// re-escalates the benign drop fails here at the unit-test level.
        /// Needles are assembled at runtime so this test cannot match its own
        /// source; the window is bounded to the function body.
        #[test]
        fn forward_driver_reply_logs_benign_drop_at_debug_only() {
            const SOURCE: &str = include_str!("node.rs");

            let fn_anchor: String = ["fn try_forward_driver_reply", "("].concat();
            let start = SOURCE.find(&fn_anchor).expect(
                "try_forward_driver_reply definition not found — \
                 it was renamed or moved; update this guard",
            );
            // Bound the window at this function's own closing brace (a `}` in
            // column 0), so only its body is inspected — not any neighbouring
            // function's doc comment or body.
            let fn_end: String = ["\n", "}", "\n"].concat();
            let after = start + fn_anchor.len();
            let window_end = SOURCE[after..]
                .find(&fn_end)
                .map(|i| after + i + fn_end.len())
                .expect("closing brace of try_forward_driver_reply not found");
            let body = &SOURCE[start..window_end];

            let debug_macro: String = ["tracing", "::debug!"].concat();
            let warn_macro: String = ["tracing", "::warn!"].concat();
            let error_macro: String = ["tracing", "::error!"].concat();

            assert!(
                body.contains(&debug_macro),
                "the benign dropped-reply path must be logged at debug"
            );
            assert!(
                !body.contains(&error_macro),
                "try_forward_driver_reply must NOT log at error: the dropped \
                 reply (closed receiver from a cancelled SUBSCRIBE renewal, or \
                 a full CONNECT fan-in channel) is benign and intentionally \
                 lossy. Re-escalating to error! reintroduces the false-alarm \
                 spam this guard prevents (see issue #4350)."
            );
            assert!(
                !body.contains(&warn_macro),
                "try_forward_driver_reply must NOT log at warn: CONNECT's \
                 capacity-N fan-in legitimately reaches the full-channel case \
                 under load, so warning on the benign drop is also a false \
                 alarm."
            );
        }

        /// Pin the bypass call site. Without this regression guard a
        /// future refactor could delete the
        /// `try_forward_driver_reply` invocation in the SUBSCRIBE
        /// branch of `handle_pure_network_message_v1` and the unit tests
        /// on the helper itself would still pass — because unit coverage
        /// on the helper only proves the helper works, not that it's
        /// wired in. Integration (simulation) failures would catch it
        /// eventually but as end-to-end hangs, which is a noisy signal.
        ///
        /// This test reads the `node.rs` source at compile time via
        /// `include_str!` and asserts that the SUBSCRIBE branch of
        /// `handle_pure_network_message_v1` invokes
        /// `try_forward_driver_reply` before running
        /// `handle_op_request`. A refactor that deletes the bypass call
        /// will fail this test at the unit-test level (review finding
        /// Testing #1).
        ///
        /// If the match arm structure changes (e.g. SUBSCRIBE branch
        /// moves or is renamed), the string patterns below need to be
        /// updated to match. That's a load-bearing but intentional
        /// coupling — the whole point is to fail loudly when the wiring
        /// changes so the change is noticed.
        #[test]
        fn bypass_is_wired_into_subscribe_branch_regression_guard() {
            // Full file text, read at compile time.
            const SOURCE: &str = include_str!("node.rs");

            // Locate the SUBSCRIBE branch of handle_pure_network_message_v1.
            // Use a runtime-built needle so this test cannot self-match
            // its own anchor string in the test source below.
            let subscribe_branch_anchor: String =
                ["NetMessageV1::", "Subscribe(ref op)", " => {"].concat();
            let branch_start = SOURCE.find(&subscribe_branch_anchor).expect(
                "SUBSCRIBE branch of handle_pure_network_message_v1 not found; \
                         the match arm has been renamed or moved — update this regression guard",
            );

            // Bound the window at the end-of-SUBSCRIBE-arm sentinel
            // ("Non-transactional message types:" header that precedes
            // the next match arm).
            let next_variant_anchor: String = ["// Non-transactional", " message types:"].concat();
            let window_end = SOURCE[branch_start..]
                .find(&next_variant_anchor)
                .expect("end of SUBSCRIBE branch not found — update guard")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];

            // The bypass helper MUST be invoked in the SUBSCRIBE branch.
            // If this assertion fails, either:
            //   (a) the bypass was removed (regression — re-add it), or
            //   (b) the branch was restructured (update this guard).
            assert!(
                window.contains("try_forward_driver_reply("),
                "SUBSCRIBE branch no longer calls \
                 try_forward_driver_reply before relay dispatch. \
                 Either restore the bypass or update this regression \
                 guard if the branch was legitimately refactored."
            );

            // The bypass MUST be gated on Response-only. Without this
            // filter, non-terminal messages like ForwardingAck fill the
            // capacity-1 reply channel and cause UnexpectedOpState
            // (commit 5cb6f37c).
            let response_gate: String = [
                "matches!(op, ",
                "subscribe::SubscribeMsg::Response { .. }",
                ")",
            ]
            .concat();
            assert!(
                window.contains(&response_gate),
                "SUBSCRIBE branch bypass is not gated on Response-only. \
                 Non-terminal messages (ForwardingAck, Unsubscribe) must NOT \
                 be forwarded to the driver channel — they would fill \
                 the capacity-1 reply slot and block the real Response."
            );
        }

        /// Issue #4111 regression guard. The PUT branch of
        /// `handle_pure_network_message_v1` must forward `PutMsg::Error`
        /// through `try_forward_driver_reply` exactly like
        /// `PutMsg::Response` / `PutMsg::ResponseStreaming`. Without
        /// this, the originator-loopback failure path's
        /// `send_local_loopback(PutMsg::Error)` would arrive at the
        /// dispatch site, find no bypass match for `Error`, and the
        /// catch-all wildcard would drop it as
        /// "non-dispatch variant ignored" — re-introducing the bug
        /// the fix addresses (retry-storm + `"failed notifying,
        /// channel closed"` synthesised for a deterministic local
        /// failure).
        ///
        /// Same pattern as
        /// `bypass_is_wired_into_subscribe_branch_regression_guard`:
        /// a structural source-scrape so a future refactor that
        /// breaks the wiring fails at the unit-test level instead of
        /// as an end-to-end hang.
        #[test]
        fn put_branch_bypass_includes_error_variant_regression_guard() {
            const SOURCE: &str = include_str!("node.rs");

            let put_branch_anchor: String = ["NetMessageV1::", "Put(ref op)", " => {"].concat();
            let branch_start = SOURCE.find(&put_branch_anchor).expect(
                "PUT branch of handle_pure_network_message_v1 not found; \
                 the match arm has been renamed or moved — update this guard",
            );

            // The PUT branch ends at the GET branch start.
            let next_anchor: String = ["NetMessageV1::", "Get(ref op)", " => {"].concat();
            let window_end = SOURCE[branch_start..]
                .find(&next_anchor)
                .expect("end of PUT branch not found — update guard")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];

            assert!(
                window.contains("try_forward_driver_reply("),
                "PUT branch no longer calls try_forward_driver_reply \
                 — either restore the bypass or update this guard."
            );

            // The terminal-reply gate MUST list `Error` alongside
            // `Response` and `ResponseStreaming`. We check on the
            // substring rather than the full `matches!` pattern so a
            // line-wrap or arm-reorder doesn't trip the guard
            // spuriously — the load-bearing claim is "Error appears
            // inside the matches! that gates the bypass forward".
            let gate_start = window
                .find("matches!(\n                op,")
                .or_else(|| window.find("matches!(op,"))
                .expect("terminal-gate matches! not found in PUT branch");
            let gate_end = window[gate_start..]
                .find(") && try_forward_driver_reply(")
                .expect("end of terminal-gate matches! not found")
                + gate_start;
            let gate = &window[gate_start..gate_end];

            for expected in [
                "put::PutMsg::Response { .. }",
                "put::PutMsg::ResponseStreaming { .. }",
                "put::PutMsg::Error { .. }",
            ] {
                assert!(
                    gate.contains(expected),
                    "PUT bypass terminal-gate missing `{expected}` — \
                     issue #4111: without Error in the gate, the \
                     originator-loopback failure path's \
                     send_local_loopback(PutMsg::Error) lands in the \
                     dispatch wildcard and the originator's retry-loop \
                     re-runs the same deterministic local failure."
                );
            }
        }

        #[tokio::test]
        async fn bypass_does_not_block_when_channel_already_full() {
            // Pin the non-blocking contract: `try_send` on a full
            // channel must fail without blocking the handler. Future
            // refactors must not switch to `.send().await` (see
            // `.claude/rules/channel-safety.md`).
            let (tx, _rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            // Pre-fill the capacity-1 channel.
            tx.try_send(crate::node::WaiterReply::Reply(dummy_reply()))
                .expect("capacity-1 channel should accept first message");

            let taken = try_forward_driver_reply(Some(&tx), dummy_reply(), "subscribe");
            assert!(
                taken,
                "callback present but channel full → bypass still taken"
            );
            // The test would hang on regression: blocking `send().await`
            // on a full channel whose receiver is still alive would
            // stall the `#[tokio::test]` runtime indefinitely.
        }

        // Note on per-variant coverage: Phase 1's point is that every op
        // variant of `handle_pure_network_message_v1` can terminate an
        // `OpCtx::send_and_await` round-trip. The helper tested above is
        // variant-agnostic once the `is_operation_completed` guard passes,
        // and each op's own `is_completed` impl is covered by unit tests in
        // `crates/core/src/operations/{connect,put,get,subscribe,update}.rs`.
        // The remaining "do the five branches of `handle_pure_network_message_v1`
        // actually invoke the helper with the matching reply variant?"
        // question is enforced by the compiler — each branch binds `ref op`
        // for the concrete op type and reconstructs the same variant before
        // handing it to `forward_pending_op_result_if_completed`. An
        // end-to-end integration test that spins up a node and exercises
        // `OpCtx::send_and_await` for each op kind belongs alongside
        // the per-op driver suites.

        // ───────────────────────────────────────────────────────────
        // Regression tests for the subscribe-branch message-type
        // filter added in the ForwardingAck fix (5cb6f37c).
        //
        // The bug: `try_forward_driver_reply` was called for ALL
        // subscribe message types (including ForwardingAck). A relay
        // peer's ForwardingAck would fill the capacity-1 reply
        // channel, causing the task to receive it instead of the
        // real Response and fail with UnexpectedOpState.
        //
        // These tests verify the filtering logic that
        // `handle_pure_network_message_v1` applies BEFORE calling the
        // bypass helper: only `SubscribeMsg::Response` is forwarded.
        // ───────────────────────────────────────────────────────────

        use crate::operations::VisitedPeers;
        use crate::operations::subscribe::{SubscribeMsg, SubscribeMsgResult};

        /// Helper: simulate the filtering logic from the SUBSCRIBE
        /// branch of `handle_pure_network_message_v1`. Returns
        /// `true` if the message would be forwarded to the
        /// driver channel (and the branch would return early).
        fn subscribe_branch_would_forward(
            op: &SubscribeMsg,
            callback: Option<&tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
        ) -> bool {
            matches!(op, SubscribeMsg::Response { .. })
                && try_forward_driver_reply(
                    callback,
                    NetMessage::V1(NetMessageV1::Subscribe(op.clone())),
                    "subscribe",
                )
        }

        #[tokio::test]
        async fn subscribe_response_is_forwarded_to_task() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let sub_tx = Transaction::new::<SubscribeMsg>();
            let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([1u8; 32]);
            let key = freenet_stdlib::prelude::ContractKey::from_id_and_code(
                instance_id,
                freenet_stdlib::prelude::CodeHash::new([2u8; 32]),
            );
            let op = SubscribeMsg::Response {
                id: sub_tx,
                instance_id,
                result: SubscribeMsgResult::Subscribed { key },
                hop_count: 0,
            };

            let taken = subscribe_branch_would_forward(&op, Some(&tx));
            assert!(taken, "Response with callback → must be forwarded");

            match rx.try_recv().expect("Response should be in channel") {
                crate::node::WaiterReply::Reply(msg)
                | crate::node::WaiterReply::ReplyFrom { reply: msg, .. } => {
                    assert_eq!(*msg.id(), sub_tx)
                }
                other @ (crate::node::WaiterReply::PeerDisconnected { .. }
                | crate::node::WaiterReply::UpstreamConnectFailed { .. }) => {
                    panic!("expected WaiterReply::Reply, got: {other:?}")
                }
            }
        }

        #[tokio::test]
        async fn forwarding_ack_is_not_forwarded_to_task() {
            // ForwardingAck is non-terminal: relay peers send it to
            // signal "I'm working on it". Forwarding it would fill
            // the capacity-1 channel and block the real Response.
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let sub_tx = Transaction::new::<SubscribeMsg>();
            let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([3u8; 32]);
            let op = SubscribeMsg::ForwardingAck {
                id: sub_tx,
                instance_id,
            };

            let taken = subscribe_branch_would_forward(&op, Some(&tx));
            assert!(
                !taken,
                "ForwardingAck must NOT be forwarded to task channel"
            );
            assert!(
                rx.try_recv().is_err(),
                "channel must remain empty after ForwardingAck"
            );
        }

        #[tokio::test]
        async fn unsubscribe_is_not_forwarded_to_task() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let sub_tx = Transaction::new::<SubscribeMsg>();
            let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([4u8; 32]);
            let op = SubscribeMsg::Unsubscribe {
                id: sub_tx,
                instance_id,
            };

            let taken = subscribe_branch_would_forward(&op, Some(&tx));
            assert!(!taken, "Unsubscribe must NOT be forwarded to task channel");
            assert!(rx.try_recv().is_err(), "channel must remain empty");
        }

        #[tokio::test]
        async fn request_is_not_forwarded_to_task() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let sub_tx = Transaction::new::<SubscribeMsg>();
            let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([5u8; 32]);
            let op = SubscribeMsg::Request {
                id: sub_tx,
                instance_id,
                htl: 5,
                visited: VisitedPeers::new(&sub_tx),
                is_renewal: false,
            };

            let taken = subscribe_branch_would_forward(&op, Some(&tx));
            assert!(!taken, "Request must NOT be forwarded to task channel");
            assert!(rx.try_recv().is_err(), "channel must remain empty");
        }

        #[tokio::test]
        async fn response_without_callback_falls_through() {
            // No callback registered (legacy path) — filter must
            // return false so handle_op_request runs.
            let sub_tx = Transaction::new::<SubscribeMsg>();
            let instance_id = freenet_stdlib::prelude::ContractInstanceId::new([6u8; 32]);
            let op = SubscribeMsg::Response {
                id: sub_tx,
                instance_id,
                result: SubscribeMsgResult::NotFound,
                hop_count: 0,
            };

            let taken = subscribe_branch_would_forward(&op, None);
            assert!(
                !taken,
                "Response without callback → must fall through to legacy path"
            );
        }

        // ───────────────────────────────────────────────────────────
        // Regression guard: PUT branch of handle_pure_network_message_v1
        // must call try_forward_driver_reply before relay dispatch,
        // gated on Response|ResponseStreaming only.
        // ───────────────────────────────────────────────────────────

        #[test]
        fn bypass_is_wired_into_put_branch_regression_guard() {
            const SOURCE: &str = include_str!("node.rs");

            let put_branch_anchor = "NetMessageV1::Put(ref op) => {";
            let branch_start = SOURCE.find(put_branch_anchor).expect(
                "PUT branch of handle_pure_network_message_v1 not found; \
                 the match arm has been renamed or moved — update this regression guard",
            );

            // End the window at the next NetMessageV1 variant to bound
            // the search to the PUT arm only.
            let next_variant = "NetMessageV1::Get(ref op) => {";
            let window_end = SOURCE[branch_start..]
                .find(next_variant)
                .expect("could not find end of PUT arm")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];

            assert!(
                window.contains("try_forward_driver_reply("),
                "PUT branch no longer calls try_forward_driver_reply. \
                 Restore the bypass or update this regression guard."
            );

            assert!(
                window.contains("put::PutMsg::Response { .. }"),
                "PUT branch bypass is not gated on Response. \
                 Non-terminal messages must NOT be forwarded to the driver channel."
            );

            assert!(
                window.contains("put::PutMsg::ResponseStreaming { .. }"),
                "PUT branch bypass is not gated on ResponseStreaming. \
                 Both terminal variants must be forwarded."
            );

            // The legacy fallthrough must NOT return. Compose needles
            // at runtime so the assert source itself does not contain
            // them.
            let legacy_dispatch_needle = format!("handle{}::<put::PutOp, _>", "_op_request");
            assert!(
                !window.contains(&legacy_dispatch_needle),
                "PUT branch must not call legacy state-machine dispatch"
            );
            let dashmap_gate_needle = format!("has{}_op", "_put");
            assert!(
                !window.contains(&dashmap_gate_needle),
                "PUT branch must not gate dispatch on per-op DashMap existence"
            );
        }

        // ───────────────────────────────────────────────────────────
        // Per-variant filter tests for the PUT branch bypass.
        // Only Response and ResponseStreaming may be forwarded; all
        // other variants must fall through to relay dispatch.
        // ───────────────────────────────────────────────────────────

        use crate::operations::put::PutMsg;
        use freenet_stdlib::prelude::*;

        fn dummy_put_key(a: u8, b: u8) -> ContractKey {
            ContractKey::from_id_and_code(ContractInstanceId::new([a; 32]), CodeHash::new([b; 32]))
        }

        fn put_branch_would_forward(
            op: &PutMsg,
            callback: Option<&tokio::sync::mpsc::Sender<crate::node::WaiterReply>>,
        ) -> bool {
            matches!(
                op,
                PutMsg::Response { .. } | PutMsg::ResponseStreaming { .. }
            ) && try_forward_driver_reply(
                callback,
                NetMessage::V1(NetMessageV1::Put(op.clone())),
                "put",
            )
        }

        #[tokio::test]
        async fn put_response_is_forwarded_to_task() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let put_tx = Transaction::new::<PutMsg>();
            let key = dummy_put_key(10, 11);
            let op = PutMsg::Response {
                id: put_tx,
                key,
                hop_count: 0,
            };

            let taken = put_branch_would_forward(&op, Some(&tx));
            assert!(taken, "Response with callback → must be forwarded");

            match rx.try_recv().expect("Response should be in channel") {
                crate::node::WaiterReply::Reply(msg)
                | crate::node::WaiterReply::ReplyFrom { reply: msg, .. } => {
                    assert_eq!(*msg.id(), put_tx)
                }
                other @ (crate::node::WaiterReply::PeerDisconnected { .. }
                | crate::node::WaiterReply::UpstreamConnectFailed { .. }) => {
                    panic!("expected WaiterReply::Reply, got: {other:?}")
                }
            }
        }

        #[tokio::test]
        async fn put_response_streaming_is_forwarded_to_task() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let put_tx = Transaction::new::<PutMsg>();
            let key = dummy_put_key(12, 13);
            let op = PutMsg::ResponseStreaming {
                id: put_tx,
                key,
                continue_forwarding: false,
                hop_count: 0,
            };

            let taken = put_branch_would_forward(&op, Some(&tx));
            assert!(taken, "ResponseStreaming with callback → must be forwarded");

            match rx
                .try_recv()
                .expect("ResponseStreaming should be in channel")
            {
                crate::node::WaiterReply::Reply(msg)
                | crate::node::WaiterReply::ReplyFrom { reply: msg, .. } => {
                    assert_eq!(*msg.id(), put_tx)
                }
                other @ (crate::node::WaiterReply::PeerDisconnected { .. }
                | crate::node::WaiterReply::UpstreamConnectFailed { .. }) => {
                    panic!("expected WaiterReply::Reply, got: {other:?}")
                }
            }
        }

        #[tokio::test]
        async fn put_forwarding_ack_is_not_forwarded_to_task() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let put_tx = Transaction::new::<PutMsg>();
            let key = dummy_put_key(14, 15);
            let op = PutMsg::ForwardingAck {
                id: put_tx,
                contract_key: key,
            };

            let taken = put_branch_would_forward(&op, Some(&tx));
            assert!(
                !taken,
                "ForwardingAck must NOT be forwarded to task channel"
            );
            assert!(
                rx.try_recv().is_err(),
                "channel must remain empty after ForwardingAck"
            );
        }

        #[tokio::test]
        async fn put_request_is_not_forwarded_to_task() {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::node::WaiterReply>(1);
            let put_tx = Transaction::new::<PutMsg>();
            let op = PutMsg::Request {
                id: put_tx,
                contract: ContractContainer::Wasm(ContractWasmAPIVersion::V1(
                    WrappedContract::new(
                        std::sync::Arc::new(ContractCode::from(vec![0u8])),
                        Parameters::from(vec![]),
                    ),
                )),
                related_contracts: RelatedContracts::default(),
                value: WrappedState::new(vec![1u8]),
                htl: 5,
                skip_list: std::collections::HashSet::new(),
            };

            let taken = put_branch_would_forward(&op, Some(&tx));
            assert!(!taken, "Request must NOT be forwarded to task channel");
            assert!(rx.try_recv().is_err(), "channel must remain empty");
        }

        #[tokio::test]
        async fn put_response_without_callback_falls_through() {
            let put_tx = Transaction::new::<PutMsg>();
            let key = dummy_put_key(16, 17);
            let op = PutMsg::Response {
                id: put_tx,
                key,
                hop_count: 0,
            };

            let taken = put_branch_would_forward(&op, None);
            assert!(
                !taken,
                "Response without callback → must fall through to legacy path"
            );
        }

        // ───────────────────────────────────────────────────────────
        // Regression guards for the GET branch.
        //
        // Two dispatch layers:
        //   1. Reply bypass: terminal Response/ResponseStreaming for
        //      an active client driver → `try_forward_driver_reply`.
        //   2. Relay dispatch: `GetMsg::Request` →  `start_relay_get`,
        //      with originator loopback mapped to `upstream=own_addr`.
        // ───────────────────────────────────────────────────────────

        #[test]
        fn get_branch_dispatches_relay_driver() {
            const SOURCE: &str = include_str!("node.rs");
            let anchor = "NetMessageV1::Get(ref op) => {";
            let branch_start = SOURCE.find(anchor).expect(
                "GET branch of handle_pure_network_message_v1 not found; \
                 the match arm has been renamed or moved — update this guard",
            );
            // End the window at the next NetMessageV1 variant to bound
            // the search to the GET arm only.
            let next_variant = "NetMessageV1::Update(ref op) => {";
            let window_end = SOURCE[branch_start..]
                .find(next_variant)
                .expect("could not find end of GET arm")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];

            // Reply bypass must precede relay dispatch.
            assert!(
                window.contains("try_forward_driver_reply("),
                "GET branch no longer calls try_forward_driver_reply \
                 before relay dispatch. Restore the bypass."
            );
            assert!(
                window.contains("get::GetMsg::Response { .. }"),
                "GET branch bypass is not gated on Response. \
                 Non-terminal messages must NOT be forwarded to the driver channel."
            );
            assert!(
                window.contains("get::GetMsg::ResponseStreaming { .. }"),
                "GET branch bypass is not gated on ResponseStreaming. \
                 Both terminal variants must be forwarded."
            );

            // Relay dispatch must call start_relay_get.
            assert!(
                window.contains("start_relay_get("),
                "GET branch no longer calls start_relay_get for relay dispatch."
            );

            // Originator loopback (source_addr=None) is mapped to
            // upstream=own_addr, so dispatch is conditional on an
            // effective upstream rather than `source_addr.is_some()`.
            assert!(
                window.contains("effective_upstream") || window.contains("upstream_addr"),
                "GET relay dispatch must thread an effective upstream address \
                 (source_addr or own_addr loopback) into the relay driver."
            );

            // Legacy fallthrough and gate must stay deleted. Compose
            // needles at runtime so the assert source itself does not
            // contain them.
            let legacy_dispatch_needle = format!("handle{}::<get::GetOp, _>", "_op_request");
            assert!(
                !window.contains(&legacy_dispatch_needle),
                "GET branch must NOT call legacy state-machine dispatch"
            );
            let dashmap_gate_needle = format!("has{}_op", "_get");
            assert!(
                !window.contains(&dashmap_gate_needle),
                "GET branch must NOT gate on per-op DashMap existence"
            );

            // Bypass must precede relay dispatch in source order
            // (terminal-reply fast path has priority).
            let bypass_pos = window
                .find("try_forward_driver_reply(")
                .expect("try_forward_driver_reply not found in GET branch");
            let relay_pos = window
                .find("start_relay_get(")
                .expect("start_relay_get not found in GET branch");
            assert!(
                bypass_pos < relay_pos,
                "Reply bypass (try_forward_driver_reply) must \
                 appear BEFORE relay dispatch (start_relay_get) — \
                 swapping order would break the terminal-reply fast \
                 path."
            );
        }

        // ───────────────────────────────────────────────────────────
        // Regression guards for the UPDATE branch.
        //
        // UPDATE is fire-and-forget end-to-end — no upstream reply
        // to await, so no reply bypass exists. Only relay dispatch
        // is wired here.
        // ───────────────────────────────────────────────────────────

        /// Pin: every UPDATE wire variant dispatches to a relay
        /// driver. No legacy fallthrough remains — every reachable
        /// arm spawns a driver and returns `Ok(None)`.
        #[test]
        fn update_branch_dispatches_all_relay_drivers() {
            const SOURCE: &str = include_str!("node.rs");

            let anchor = "NetMessageV1::Update(ref op) => {";
            let branch_start = SOURCE.find(anchor).expect(
                "UPDATE branch of handle_pure_network_message_v1 not found; \
                 the match arm has been renamed or moved — update this regression guard",
            );

            // End the window at the next NetMessageV1 variant to bound
            // the search to the UPDATE arm only.
            let next_variant = "NetMessageV1::Subscribe(ref op) => {";
            let window_end = SOURCE[branch_start..]
                .find(next_variant)
                .expect("could not find end of UPDATE arm")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];

            for driver in [
                "start_relay_request_update(",
                "start_relay_broadcast_to(",
                "start_relay_request_update_streaming(",
                "start_relay_broadcast_to_streaming(",
            ] {
                assert!(
                    window.contains(driver),
                    "UPDATE branch must call {driver} for relay dispatch."
                );
            }

            // Negative pins for the fallthrough: composing
            // needles at runtime so this test's source doesn't trip its
            // own assertion.
            let legacy_call = ["handle_op_request::<update::", "UpdateOp", ", _>"].concat();
            assert!(
                !window.contains(&legacy_call),
                "UPDATE branch must NOT call handle_op_request"
            );
            let dispatch_gate = ["has_", "update_op"].concat();
            assert!(
                !window.contains(&dispatch_gate),
                "UPDATE relay dispatch must NOT consult has_update_op"
            );
        }

        /// Pin: relay UPDATE dispatch is gated on
        /// `source_addr.is_some()`; internal callers must not spawn
        /// drivers.
        #[test]
        fn update_branch_dispatch_gates_on_source_addr() {
            const SOURCE: &str = include_str!("node.rs");

            let anchor = "NetMessageV1::Update(ref op) => {";
            let branch_start = SOURCE.find(anchor).expect("UPDATE branch not found");
            let next_variant = "NetMessageV1::Subscribe(ref op) => {";
            let window_end = SOURCE[branch_start..]
                .find(next_variant)
                .expect("could not find end of UPDATE arm")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];

            assert!(
                window.contains("if let Some(sender_addr) = source_addr"),
                "UPDATE relay dispatch must be gated on source_addr.is_some() — \
                 internal callers must NOT spawn relay drivers."
            );
        }

        // ── Relay PUT dispatch structural pin tests.

        #[test]
        fn put_branch_dispatches_relay_drivers() {
            const SOURCE: &str = include_str!("node.rs");
            let anchor = "NetMessageV1::Put(ref op) => {";
            let branch_start = SOURCE.find(anchor).expect(
                "PUT branch of handle_pure_network_message_v1 not found; \
                 the match arm has been renamed or moved — update this guard",
            );
            // End the window at the next NetMessageV1 variant to bound
            // the search to the PUT arm only.
            let next_variant = "NetMessageV1::Get(ref op) => {";
            let window_end = SOURCE[branch_start..]
                .find(next_variant)
                .expect("could not find end of PUT arm")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];
            assert!(
                window.contains("start_relay_put("),
                "PUT branch no longer calls start_relay_put for relay dispatch."
            );
            assert!(
                window.contains("start_relay_put_streaming("),
                "PUT branch must call start_relay_put_streaming for streaming relay hops."
            );
            // Originator loopback (source_addr=None) is mapped to
            // upstream=own_addr, so dispatch is conditional on an
            // effective upstream rather than `source_addr.is_some()`.
            assert!(
                window.contains("effective_upstream") || window.contains("upstream_addr"),
                "PUT relay dispatch must thread an effective upstream address \
                 (source_addr or own_addr loopback) into the relay drivers."
            );
            // Legacy fallthrough and gate must stay deleted. Compose
            // needles at runtime so the assert source itself does not
            // contain them.
            let legacy_dispatch_needle = format!("handle{}::<put::PutOp, _>", "_op_request");
            assert!(
                !window.contains(&legacy_dispatch_needle),
                "PUT branch must NOT call legacy state-machine dispatch"
            );
            let dashmap_gate_needle = format!("has{}_op", "_put");
            assert!(
                !window.contains(&dashmap_gate_needle),
                "PUT branch must NOT gate on per-op DashMap existence"
            );
        }

        /// Pin: `start_relay_put` (slice A driver) MUST itself perform
        /// the upgrade-on-forward decision. The dispatch gate in
        /// node.rs no longer pre-checks `should_use_streaming` —
        /// the driver re-serializes the merged payload after
        /// `relay_put_store_locally` and conditionally builds either
        /// `PutMsg::Request` or `PutMsg::RequestStreaming` +
        /// `send_stream`.
        #[test]
        fn start_relay_put_handles_upgrade_on_forward() {
            const SOURCE: &str = include_str!("operations/put/op_ctx_task.rs");
            let anchor = "async fn drive_relay_put<CB>(";
            let driver_start = SOURCE
                .find(anchor)
                .expect("drive_relay_put fn not found — has the signature changed?");
            // Bound the search to the function body. End at the next
            // top-level `async fn` declaration in the module.
            let driver_end = SOURCE[driver_start + anchor.len()..]
                .find("\nasync fn ")
                .map(|idx| idx + driver_start + anchor.len())
                .unwrap_or(SOURCE.len());
            let body = &SOURCE[driver_start..driver_end];
            assert!(
                body.contains("should_use_streaming("),
                "drive_relay_put must call should_use_streaming on the merged \
                 payload to decide between non-streaming Request and streaming \
                 upgrade on forward."
            );
            assert!(
                body.contains("PutMsg::RequestStreaming {"),
                "drive_relay_put must build PutMsg::RequestStreaming when the \
                 forwarded payload would exceed streaming_threshold."
            );
            assert!(
                body.contains("send_stream_with_progress("),
                "drive_relay_put must call send_stream_with_progress for the \
                 raw fragments after the RequestStreaming metadata send."
            );
        }

        // ── Relay SUBSCRIBE dispatch structural pin tests.
        //
        // Every SUBSCRIBE wire variant routes either to the relay
        // driver (Request) or to a dedicated inbound handler
        // (Unsubscribe). Response is forwarded via the reply bypass.

        #[test]
        fn subscribe_branch_dispatches_relay_driver() {
            const SOURCE: &str = include_str!("node.rs");
            let anchor = "NetMessageV1::Subscribe(ref op) => {";
            let branch_start = SOURCE.find(anchor).expect(
                "SUBSCRIBE branch of handle_pure_network_message_v1 not found; \
                 the match arm has been renamed or moved — update this guard",
            );
            // End the window at the next NetMessageV1 variant to bound
            // the search to the SUBSCRIBE arm only.
            let next_variant = "// Non-transactional message types:";
            let window_end = SOURCE[branch_start..]
                .find(next_variant)
                .expect("could not find end of SUBSCRIBE arm")
                + branch_start;
            let window = &SOURCE[branch_start..window_end];

            // Terminal-reply bypass must still be present (gated on
            // SubscribeMsg::Response).
            assert!(
                window.contains("try_forward_driver_reply("),
                "SUBSCRIBE branch no longer calls try_forward_driver_reply \
                 before relay dispatch — restore it."
            );
            assert!(
                window.contains("subscribe::SubscribeMsg::Response { .. }"),
                "SUBSCRIBE branch bypass is not gated on Response. \
                 Non-terminal messages must NOT be forwarded to the driver channel."
            );

            // Relay dispatch must call start_relay_subscribe and route
            // the Unsubscribe variant through the inbound handler.
            assert!(
                window.contains("start_relay_subscribe("),
                "SUBSCRIBE branch no longer calls start_relay_subscribe for relay \
                 dispatch — restore it."
            );
            assert!(
                window.contains("handle_unsubscribe_inbound("),
                "SUBSCRIBE branch must call handle_unsubscribe_inbound \
                 for Unsubscribe wire messages."
            );

            // Originator loopback (source_addr=None) is mapped to
            // upstream=own_addr.
            assert!(
                window.contains("effective_upstream") || window.contains("upstream_addr"),
                "SUBSCRIBE relay dispatch must thread an effective upstream address \
                 (source_addr or own_addr loopback) into the relay driver."
            );

            // Legacy fallthrough and gate must stay deleted. Compose
            // needles at runtime so the assert source itself does not
            // contain them.
            let legacy_dispatch_needle =
                format!("handle{}::<subscribe::SubscribeOp, _>", "_op_request");
            assert!(
                !window.contains(&legacy_dispatch_needle),
                "SUBSCRIBE branch must NOT call legacy state-machine dispatch"
            );
            let dashmap_gate_needle = format!("has{}_op", "_subscribe");
            assert!(
                !window.contains(&dashmap_gate_needle),
                "SUBSCRIBE branch must NOT gate on per-op DashMap existence"
            );

            // Bypass must precede relay dispatch in source order
            // (terminal-reply fast path has priority).
            let bypass_pos = window
                .find("try_forward_driver_reply(")
                .expect("try_forward_driver_reply not found in SUBSCRIBE branch");
            let relay_pos = window
                .find("start_relay_subscribe(")
                .expect("start_relay_subscribe not found in SUBSCRIBE branch");
            assert!(
                bypass_pos < relay_pos,
                "SUBSCRIBE bypass (try_forward_driver_reply) must appear \
                 BEFORE relay dispatch (start_relay_subscribe). Swapping order \
                 would break the client-driver terminal-reply fast path."
            );
        }

        /// Dispatch-seam regression test: `handle_pure_network_message_v1` must
        /// derive `originator_loopback` from `source_addr.is_none()`, so remote
        /// GET/PUT/SUBSCRIBE requests whose `source_addr == Some(own_addr)`
        /// still hit `relay_driver_admission`, while `source_addr == None`
        /// bypasses it.
        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn dispatch_does_not_treat_remote_some_own_addr_as_originator_loopback() {
            use crate::message::{NetMessageV1, Transaction};
            use crate::operations::VisitedPeers;
            use crate::operations::get::GetMsg;
            use crate::operations::put::PutMsg;
            use crate::operations::relay_admission::PER_SOURCE_CAP;
            use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
            use crate::operations::subscribe::SubscribeMsg;
            use crate::operations::test_utils::{MockNetworkBridge, make_test_contract};
            use crate::tracing::NetEventRegister;
            use freenet_stdlib::prelude::{ContractInstanceId, RelatedContracts, WrappedState};
            use std::collections::HashSet;

            let (op_manager, mut rx, _peers, _guards, _store) =
                op_manager_with_peers_and_store("dispatch-own-addr-provenance", 2).await;
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Some((reply_tx, _msg, _target)) = rx.recv().await {
                    held.push(reply_tx);
                }
            });

            let own_addr = op_manager
                .ring
                .connection_manager
                .get_own_addr()
                .expect("own addr");
            let held: Vec<_> = (0..PER_SOURCE_CAP)
                .map(|_| {
                    op_manager
                        .relay_driver_admission
                        .try_admit(own_addr)
                        .expect("fill own_addr cap")
                })
                .collect();

            let bridge = MockNetworkBridge::new();
            let mut listener: Box<dyn NetEventRegister> =
                Box::new(crate::tracing::DynamicRegister::new(vec![]));
            let contract = make_test_contract(b"dispatch-own-addr-provenance");
            let instance_id = ContractInstanceId::new([0xa1; 32]);

            // Remote `Some(own_addr)` must NOT get the loopback exemption.
            let get_tx = Transaction::new::<GetMsg>();
            super::super::handle_pure_network_message_v1(
                NetMessageV1::Get(GetMsg::Request {
                    id: get_tx,
                    instance_id,
                    fetch_contract: false,
                    htl: 3,
                    visited: VisitedPeers::new(&get_tx),
                    subscribe: false,
                }),
                Some(own_addr),
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            )
            .await
            .expect("remote GET dispatch succeeds");

            let put_tx = Transaction::new::<PutMsg>();
            super::super::handle_pure_network_message_v1(
                NetMessageV1::Put(PutMsg::Request {
                    id: put_tx,
                    contract: contract.clone(),
                    related_contracts: RelatedContracts::default(),
                    value: WrappedState::new(vec![1u8; 32]),
                    htl: 3,
                    skip_list: HashSet::new(),
                }),
                Some(own_addr),
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            )
            .await
            .expect("remote PUT dispatch succeeds");

            let sub_tx = Transaction::new::<SubscribeMsg>();
            super::super::handle_pure_network_message_v1(
                NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id: sub_tx,
                    instance_id,
                    htl: 3,
                    visited: VisitedPeers::new(&sub_tx),
                    is_renewal: false,
                }),
                Some(own_addr),
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            )
            .await
            .expect("remote SUBSCRIBE dispatch succeeds");

            assert_eq!(
                op_manager.relay_driver_admission.refused_total(),
                3,
                "remote GET/PUT/SUBSCRIBE with Some(own_addr) must all hit relay_driver_admission"
            );

            // Genuine local loopback (`source_addr = None`) IS exempt.
            let lb_get_tx = Transaction::new::<GetMsg>();
            super::super::handle_pure_network_message_v1(
                NetMessageV1::Get(GetMsg::Request {
                    id: lb_get_tx,
                    instance_id,
                    fetch_contract: false,
                    htl: 3,
                    visited: VisitedPeers::new(&lb_get_tx),
                    subscribe: false,
                }),
                None,
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            )
            .await
            .expect("loopback GET dispatch succeeds");

            let lb_put_tx = Transaction::new::<PutMsg>();
            super::super::handle_pure_network_message_v1(
                NetMessageV1::Put(PutMsg::Request {
                    id: lb_put_tx,
                    contract,
                    related_contracts: RelatedContracts::default(),
                    value: WrappedState::new(vec![2u8; 32]),
                    htl: 3,
                    skip_list: HashSet::new(),
                }),
                None,
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            )
            .await
            .expect("loopback PUT dispatch succeeds");

            let lb_sub_tx = Transaction::new::<SubscribeMsg>();
            super::super::handle_pure_network_message_v1(
                NetMessageV1::Subscribe(SubscribeMsg::Request {
                    id: lb_sub_tx,
                    instance_id,
                    htl: 3,
                    visited: VisitedPeers::new(&lb_sub_tx),
                    is_renewal: false,
                }),
                None,
                op_manager.clone(),
                bridge,
                listener.as_mut(),
                None,
            )
            .await
            .expect("loopback SUBSCRIBE dispatch succeeds");

            assert_eq!(
                op_manager.relay_driver_admission.refused_total(),
                3,
                "genuine loopback (source_addr = None) must bypass relay_driver_admission"
            );
            drop(held);
        }

        /// A relay's driver is told which side a `ConnectFailed` came from: the
        /// peer that sent the request, or the hop it was forwarded to.
        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn a_connect_failed_reaches_the_relay_driver_with_its_side() {
            use crate::message::NetMessageV1;
            use crate::node::WaiterReply;
            use crate::operations::connect::ConnectMsg;
            use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;
            use crate::operations::test_utils::MockNetworkBridge;
            use crate::tracing::NetEventRegister;

            let (op_manager, _rx, peers, _guards) =
                op_manager_with_peers("connect-failed-side", 2).await;
            let addr = |i: usize| peers[i].socket_addr().expect("peer addr");
            let (upstream, hop) = (addr(0), addr(1));
            let failed: std::net::SocketAddr = "203.0.113.60:5001".parse().unwrap();
            let tx = Transaction::new::<ConnectMsg>();
            op_manager.active_relay_connect_txs.insert(tx, upstream);

            for (source, from_upstream) in [(upstream, true), (hop, false)] {
                let (sender, mut driver) = tokio::sync::mpsc::channel(1);
                let mut listener: Box<dyn NetEventRegister> =
                    Box::new(crate::tracing::DynamicRegister::new(vec![]));
                super::super::handle_pure_network_message_v1(
                    NetMessageV1::Connect(ConnectMsg::ConnectFailed {
                        id: tx,
                        failed_acceptor_addr: failed,
                    }),
                    Some(source),
                    op_manager.clone(),
                    MockNetworkBridge::new(),
                    listener.as_mut(),
                    Some(sender),
                )
                .await
                .expect("dispatch succeeds");
                let got = driver.try_recv().expect("the driver gets the report");
                match got {
                    WaiterReply::UpstreamConnectFailed { failed_acceptor } => {
                        assert!(from_upstream, "{source}");
                        assert_eq!(failed_acceptor, failed);
                    }
                    WaiterReply::Reply(_) | WaiterReply::ReplyFrom { .. } => {
                        assert!(!from_upstream, "{source}")
                    }
                    WaiterReply::PeerDisconnected { .. } => panic!("no peer disconnected"),
                }
            }
        }

        /// A GET driver is told which peer a reply came from: a relay may be
        /// waiting for two. A reply this node made itself names nobody.
        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn a_get_reply_reaches_its_driver_with_its_sender() {
            use crate::message::NetMessageV1;
            use crate::node::WaiterReply;
            use crate::operations::get::{GetMsg, GetMsgResult};
            use crate::operations::route_attempt::driver_test_support::op_manager_with_peers;
            use crate::operations::test_utils::MockNetworkBridge;
            use crate::tracing::NetEventRegister;

            let (op_manager, _rx, peers, _guards) =
                op_manager_with_peers("get-reply-sender", 1).await;
            let peer = peers[0].socket_addr().expect("peer addr");
            let tx = Transaction::new::<GetMsg>();
            for source in [Some(peer), None] {
                let (sender, mut driver) = tokio::sync::mpsc::channel(1);
                let mut listener: Box<dyn NetEventRegister> =
                    Box::new(crate::tracing::DynamicRegister::new(vec![]));
                super::super::handle_pure_network_message_v1(
                    NetMessageV1::Get(GetMsg::Response {
                        id: tx,
                        instance_id: freenet_stdlib::prelude::ContractInstanceId::new([7; 32]),
                        result: GetMsgResult::NotFound,
                        hop_count: 1,
                    }),
                    source,
                    op_manager.clone(),
                    MockNetworkBridge::new(),
                    listener.as_mut(),
                    Some(sender),
                )
                .await
                .expect("dispatch succeeds");
                let named = match driver.try_recv().expect("the driver gets the reply") {
                    WaiterReply::ReplyFrom { source, .. } => Some(source),
                    WaiterReply::Reply(_) => None,
                    other @ (WaiterReply::PeerDisconnected { .. }
                    | WaiterReply::UpstreamConnectFailed { .. }) => panic!("{other:?}"),
                };
                assert_eq!(named, source);
            }
        }

        /// Wire-compatibility guard (#6636): an inbound `NetMessageV1::SubscribeHint`
        /// from an older peer must deserialize and be silently ignored without
        /// failing dispatch, emitting outbound traffic, or hosting the contract.
        #[tokio::test(flavor = "current_thread", start_paused = true)]
        async fn inbound_subscribe_hint_is_a_receive_side_noop() {
            use crate::message::{NetMessageV1, SubscribeHintMsg};
            use crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_store;
            use crate::operations::test_utils::{MockNetworkBridge, make_test_contract};
            use crate::tracing::NetEventRegister;

            let (op_manager, mut rx, peers, _guards, _store) =
                op_manager_with_peers_and_store("subscribe-hint-noop", 1).await;
            let sender = peers[0].clone();
            let sender_addr = sender.socket_addr().expect("peer addr");
            let contract = make_test_contract(b"subscribe-hint-noop");
            let key = contract.key();

            let bridge = MockNetworkBridge::new();
            let mut listener: Box<dyn NetEventRegister> =
                Box::new(crate::tracing::DynamicRegister::new(vec![]));

            super::super::handle_pure_network_message_v1(
                NetMessageV1::SubscribeHint(SubscribeHintMsg {
                    key,
                    holder: sender,
                }),
                Some(sender_addr),
                op_manager.clone(),
                bridge.clone(),
                listener.as_mut(),
                None,
            )
            .await
            .expect("inbound SubscribeHint must return Ok(()) as a no-op");

            assert!(
                bridge.sent_messages().is_empty(),
                "inbound SubscribeHint must emit zero outbound messages"
            );
            assert!(
                rx.try_recv().is_err(),
                "inbound SubscribeHint must not dispatch any contract-executor request"
            );
            assert!(
                !op_manager.ring.is_hosting_contract(&key),
                "inbound SubscribeHint must not host the hinted contract"
            );
        }
    }

    /// Tests for `fill_connect_response_acceptor_addr`. The driver
    /// does not see `source_addr`, so the dispatch site must rewrite
    /// the payload before forwarding.
    mod fill_connect_response_acceptor_addr_tests {
        use std::net::{IpAddr, Ipv4Addr, SocketAddr};

        use super::super::fill_connect_response_acceptor_addr;
        use crate::message::Transaction;
        use crate::operations::connect::{ConnectMsg, ConnectResponse};
        use crate::ring::{PeerAddr, PeerKeyLocation};

        fn dummy_unknown_pkl() -> PeerKeyLocation {
            let pkl = PeerKeyLocation::random();
            PeerKeyLocation {
                pub_key: pkl.pub_key,
                peer_addr: PeerAddr::Unknown,
            }
        }

        fn known_addr() -> SocketAddr {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 5)), 50051)
        }

        #[test]
        fn fills_unknown_acceptor_addr_from_source_addr() {
            let id = Transaction::new::<ConnectMsg>();
            let payload = ConnectResponse {
                acceptor: dummy_unknown_pkl(),
                native_decision: None,
            };
            let msg = ConnectMsg::Response { id, payload };

            let source = known_addr();
            let filled = fill_connect_response_acceptor_addr(msg, Some(source));

            #[allow(clippy::wildcard_enum_match_arm)]
            match filled {
                ConnectMsg::Response { payload, .. } => {
                    assert_eq!(payload.acceptor.socket_addr(), Some(source));
                }
                other => panic!("expected Response, got {other:?}"),
            }
        }

        #[test]
        fn leaves_known_acceptor_addr_unchanged() {
            let id = Transaction::new::<ConnectMsg>();
            let original_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 7)), 12345);
            let pkl = PeerKeyLocation::random();
            let payload = ConnectResponse {
                acceptor: PeerKeyLocation {
                    pub_key: pkl.pub_key,
                    peer_addr: PeerAddr::Known(original_addr),
                },
                native_decision: None,
            };
            let msg = ConnectMsg::Response { id, payload };

            let filled = fill_connect_response_acceptor_addr(msg, Some(known_addr()));

            #[allow(clippy::wildcard_enum_match_arm)]
            match filled {
                ConnectMsg::Response { payload, .. } => {
                    assert_eq!(
                        payload.acceptor.socket_addr(),
                        Some(original_addr),
                        "fill must NOT overwrite a known acceptor address"
                    );
                }
                other => panic!("expected Response, got {other:?}"),
            }
        }

        #[test]
        fn unknown_acceptor_without_source_addr_passes_through() {
            // No source_addr available (e.g. inbound delivery dropped it).
            // The helper must not panic; the unknown address survives so
            // the driver's downstream `socket_addr()` check logs+drops.
            let id = Transaction::new::<ConnectMsg>();
            let payload = ConnectResponse {
                acceptor: dummy_unknown_pkl(),
                native_decision: None,
            };
            let msg = ConnectMsg::Response { id, payload };

            let filled = fill_connect_response_acceptor_addr(msg, None);

            #[allow(clippy::wildcard_enum_match_arm)]
            match filled {
                ConnectMsg::Response { payload, .. } => {
                    assert!(
                        payload.acceptor.peer_addr.is_unknown(),
                        "fill must remain Unknown when source_addr is None"
                    );
                }
                other => panic!("expected Response, got {other:?}"),
            }
        }

        #[test]
        fn rejected_variant_passes_through_untouched() {
            // The bypass forwards both Response and Rejected; only Response
            // carries an acceptor. The helper must leave Rejected alone.
            use crate::ring::Location;
            let id = Transaction::new::<ConnectMsg>();
            let dl = Location::new(0.42);
            let msg = ConnectMsg::Rejected {
                id,
                desired_location: dl,
            };

            let filled = fill_connect_response_acceptor_addr(msg, Some(known_addr()));

            #[allow(clippy::wildcard_enum_match_arm)]
            match filled {
                ConnectMsg::Rejected {
                    id: rid,
                    desired_location,
                } => {
                    assert_eq!(rid, id);
                    assert_eq!(desired_location, dl);
                }
                other => panic!("expected Rejected, got {other:?}"),
            }
        }
    }

    /// Regression guards for the CONNECT bypass `matches!` predicate.
    ///
    /// The relay-CONNECT driver owns the entire tx lifetime in task
    /// locals, so all four non-`Request` `ConnectMsg` variants
    /// (Response, Rejected, ObservedAddress, ConnectFailed) must
    /// reach the per-tx waiter receiver. `Request` is the spawn
    /// signal and is handled by the dispatch gate.
    mod connect_bypass_coverage_guards {
        const SOURCE: &str = include_str!("node.rs");

        fn connect_branch_window() -> &'static str {
            let branch_anchor = "NetMessageV1::Connect(ref op) => {";
            let branch_start = SOURCE.find(branch_anchor).expect(
                "Connect branch of handle_pure_network_message_v1 not found; \
                 the match arm has been renamed or moved — update this guard",
            );

            let next_variant_anchor = "NetMessageV1::Put(ref op) => {";
            let window_end = SOURCE[branch_start..]
                .find(next_variant_anchor)
                .expect("end of Connect branch not found — update guard")
                + branch_start;

            &SOURCE[branch_start..window_end]
        }

        #[test]
        fn connect_branch_bypass_forwards_response() {
            assert!(
                connect_branch_window().contains("connect::ConnectMsg::Response { .. }"),
                "Connect bypass `matches!` no longer forwards Response. \
                 Response is the joiner-fan-in terminal variant and MUST \
                 reach the per-tx multi-reply receiver."
            );
        }

        #[test]
        fn connect_branch_bypass_forwards_rejected() {
            assert!(
                connect_branch_window().contains("connect::ConnectMsg::Rejected { .. }"),
                "Connect bypass `matches!` no longer forwards Rejected. \
                 Relay drivers and the joiner driver both observe Rejected \
                 to record connection failure / record_connection_failure."
            );
        }

        #[test]
        fn connect_branch_bypass_forwards_observed_address() {
            assert!(
                connect_branch_window().contains("connect::ConnectMsg::ObservedAddress { .. }"),
                "Connect bypass `matches!` no longer forwards \
                 ObservedAddress. The joiner driver inbox owns the \
                 set_own_addr / update_location side effect; dropping \
                 ObservedAddress here breaks NAT discovery."
            );
        }

        #[test]
        fn connect_branch_bypass_forwards_connect_failed() {
            assert!(
                connect_branch_window().contains("connect::ConnectMsg::ConnectFailed { .. }"),
                "Connect bypass `matches!` no longer forwards \
                 ConnectFailed. The relay driver inbox owns hole-punch \
                 failure re-route; dropping ConnectFailed here strands \
                 the re-route on legacy `process_message`."
            );
        }

        #[test]
        fn connect_branch_bypass_does_not_forward_request() {
            // `Request` is the spawn signal handled by the dispatch
            // gate (commit 3); forwarding it via the bypass would
            // route fresh Requests into a multi-reply receiver that
            // doesn't exist yet, dropping them silently.
            let window = connect_branch_window();
            // Locate the bypass `matches!` block specifically — the
            // dispatch gate further down does destructure
            // `ConnectMsg::Request { id, payload }`, which is fine.
            let bypass_anchor = "if matches!(\n                op,";
            let bypass_start = window
                .find(bypass_anchor)
                .expect("bypass `matches!` block not found in Connect branch — guard outdated");
            let bypass_end = window[bypass_start..]
                .find(") {")
                .expect("bypass `matches!` block has no closing `) {`")
                + bypass_start;
            let bypass_block = &window[bypass_start..bypass_end];

            assert!(
                !bypass_block.contains("connect::ConnectMsg::Request"),
                "Connect bypass `matches!` MUST NOT forward Request. \
                 Request is the spawn signal for start_relay_connect; \
                 forwarding it would route fresh Requests into a multi-reply \
                 receiver that doesn't exist yet."
            );
        }

        /// The Connect branch MUST dispatch to `start_relay_connect`
        /// for fresh inbound Requests.
        #[test]
        fn connect_branch_dispatches_start_relay_connect_for_fresh_request() {
            let window = connect_branch_window();
            assert!(
                window.contains("start_relay_connect("),
                "Connect branch no longer calls start_relay_connect — \
                 removing it strands relay CONNECT on legacy."
            );
        }

        /// Relay dispatch must be gated on `source_addr.is_some()` so
        /// originator loop-back from `start_client_connect` (which
        /// cannot happen for CONNECT, but the guard documents the
        /// invariant) is dropped rather than spawning a self-loop.
        #[test]
        fn connect_relay_dispatch_gated_on_source_addr() {
            let window = connect_branch_window();
            let dispatch_anchor = "start_relay_connect(";
            let dispatch_pos = window
                .find(dispatch_anchor)
                .expect("start_relay_connect not found in Connect branch");
            let gate_start = dispatch_pos.saturating_sub(500);
            let gate_window = &window[gate_start..dispatch_pos];
            assert!(
                gate_window.contains("source_addr"),
                "CONNECT relay dispatch is not gated on source_addr — \
                 originator loop-back must NOT spawn a relay driver."
            );
        }

        /// Relay dispatch must check `active_relay_connect_txs` before
        /// spawning a driver: same-upstream retransmits drop silently while
        /// distinct-upstream sibling branches receive an immediate `Rejected`
        /// instead of stalling until `OPERATION_TTL` (#6512).
        #[test]
        fn connect_relay_dispatch_guarded_by_active_relay_set() {
            let window = connect_branch_window();
            let dispatch_pos = window
                .find("start_relay_connect(")
                .expect("start_relay_connect not found in Connect branch");
            let strip_comments = |s: &str| -> String {
                s.lines()
                    .map(|line| line.split("//").next().unwrap_or(""))
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            let gate_start = dispatch_pos.saturating_sub(500);
            let gate_window = strip_comments(&window[gate_start..dispatch_pos]);
            assert!(
                gate_window.contains("active_relay_connect_txs"),
                "CONNECT relay dispatch is not guarded by \
                 active_relay_connect_txs.get(id). Without it, a \
                 duplicate Request retransmission could spawn a second \
                 driver before the first inserts into the dedup map."
            );
            // Slice AFTER `start_relay_connect(` so the reply bypass above
            // cannot vacuously satisfy this assertion (#6512).
            let dispatch_tail = strip_comments(&window[dispatch_pos..]);
            assert!(
                dispatch_tail.contains("ConnectMsg::Rejected"),
                "CONNECT relay dispatch must send ConnectMsg::Rejected to \
                 distinct-upstream siblings when a driver is already active (#6512)"
            );
        }
    }

    /// Source-level pin for the #4145 non-streaming caching safety net.
    ///
    /// The summary-cache fix (#4145) caches a peer's summary on any
    /// *delivered* broadcast. That is only safe because the
    /// `ResyncRequest` handler clears the SENDER's cached summary for the
    /// peer when a downstream delta fails to apply — otherwise a wrongly
    /// cached summary would trap the pair sending unappliable deltas.
    /// If a refactor drops the `update_peer_summary(.., None)` clear from
    /// this handler, the #4145 caching loses its corrective backstop and
    /// the behavioural sim test would still pass. Pin it at the source
    /// level so the omission fails CI.
    mod resync_request_clears_sender_summary {
        const SOURCE: &str = include_str!("node.rs");

        /// The body of the `InterestMessage::ResyncRequest` match arm,
        /// bounded by the start of the following `ResyncResponse` arm.
        fn resync_request_arm() -> &'static str {
            let arm_anchor = "InterestMessage::ResyncRequest { key } => {";
            let arm_start = SOURCE.find(arm_anchor).expect(
                "ResyncRequest arm of handle_interest_sync_message not found — \
                 the match arm has been renamed or moved; update this guard",
            );
            let next_anchor = "InterestMessage::ResyncResponse {";
            let arm_end = SOURCE[arm_start..]
                .find(next_anchor)
                .map(|i| arm_start + i)
                .expect("end of ResyncRequest arm not found — update guard");
            &SOURCE[arm_start..arm_end]
        }

        #[test]
        fn resync_request_handler_clears_cached_peer_summary() {
            let arm = resync_request_arm();
            assert!(
                arm.contains("clear_peer_summary"),
                "ResyncRequest handler no longer calls clear_peer_summary. \
                 #4145 caching relies on this handler clearing the sender's \
                 cached summary so a delta-apply failure forces a fresh \
                 full-state resend instead of looping on unappliable deltas."
            );
            // The clear MUST go through the tagged clear API, not a
            // `update_peer_summary` cache-write. Strip whitespace so the
            // multi-line call matches regardless of formatting.
            let collapsed: String = arm.chars().filter(|c| !c.is_whitespace()).collect();
            assert!(
                collapsed.contains("clear_peer_summary(&key,pk,"),
                "ResyncRequest handler must clear the cached summary via \
                 `clear_peer_summary`. Caching a summary here instead would \
                 defeat the #4145 backstop."
            );
            assert!(
                collapsed.contains("SummaryMissingReason::ClearedByResync"),
                "the clear must be tagged ClearedByResync — #4961 needs the \
                 full_no_their_summary_tracked arm attributed per clear path, \
                 and an untagged clear would silently land in another bucket"
            );
        }

        /// Pin (#4861 + #4864 round-4): the responder MUST, in order, (1) do a
        /// cheap state-presence check, (2) rate-limit per (peer, contract), (3)
        /// apply the global per-contract cap, and only then (4) do the expensive
        /// state/summary fetch. The existence check gating FIRST is the #4864
        /// round-4 fix — otherwise a peer spraying bogus keys exhausts the capped
        /// limiter maps and denies legit (peer, contract) keys.
        #[test]
        fn resync_request_handler_rate_limits_response() {
            let arm = resync_request_arm();
            // (1) cheap existence check BEFORE either limiter (async so the probe
            // is backend-agnostic: redb sync fast-path + real SQLite EXISTS,
            // #4864 round-5).
            let exists_pos = arm.find("contract_state_present_async(&key)").expect(
                "ResyncRequest handler must do a cheap state-presence check BEFORE \
                 the rate limiters (#4864 round-4/round-5)",
            );
            let gate_pos = arm.find("resync_response_limiter").expect(
                "ResyncRequest handler must rate-limit the response via \
                 resync_response_limiter (#4861)",
            );
            let state_fetch_pos = arm
                .find("get_contract_state(op_manager, &key)")
                .expect("state fetch not found in ResyncRequest arm");
            assert!(
                gate_pos < state_fetch_pos,
                "the responder rate-limit gate ({gate_pos}) must run BEFORE the \
                 state fetch ({state_fetch_pos}) so a suppressed request pays no \
                 fetch/summary cost"
            );
            // The GLOBAL per-contract cap must also gate, after the per-peer
            // limit and before the state fetch (#4861).
            let global_pos = arm.find("resync_response_global_limiter").expect(
                "ResyncRequest handler must also apply the GLOBAL per-contract \
                 response cap (#4861)",
            );
            assert!(
                exists_pos < gate_pos,
                "the cheap existence check ({exists_pos}) must run BEFORE the \
                 per-peer limiter ({gate_pos}) so a bogus contract never consumes \
                 a limiter slot (#4864 round-4)"
            );
            assert!(
                gate_pos < global_pos && global_pos < state_fetch_pos,
                "global cap ({global_pos}) must be checked after the per-peer \
                 limit ({gate_pos}) and before the state fetch ({state_fetch_pos})"
            );
            assert!(
                arm.contains("record_resync_response_suppressed_per_peer()")
                    && arm.contains("record_resync_response_suppressed_global()"),
                "each suppressed branch must record its own (per-peer vs global) \
                 resync-response-suppressed metric (#4864 review)"
            );
        }

        /// Pin (#4861): NO code path in node.rs may reset the merge-failure
        /// backoff. In particular the ResyncResponse APPLY arm must not — a
        /// full-state resync apply "succeeds" by replacing local state even in
        /// the semantic fork-oscillation poison class (it just flips the node to
        /// the other fork), so resetting here would make the backoff never trip
        /// and let the ~1-cycle/min storm continue. The backoff is reset ONLY by
        /// a genuine successful DELTA merge in the UPDATE broadcast driver
        /// (`operations/update/op_ctx_task.rs`) — full-state merges, streaming
        /// broadcast included, never reset because they carry the same
        /// fork-flip ambiguity as a resync apply.
        #[test]
        fn resync_apply_does_not_reset_merge_backoff() {
            // Assemble the needle from parts so the contiguous call string never
            // appears verbatim in this file — otherwise `.contains(<literal>)`
            // would match its OWN argument via `include_str!` (self-reference).
            let needle = concat!("merge_backoff", ".record_success");
            assert!(
                !SOURCE.contains(needle),
                "node.rs must NOT reset the merge backoff anywhere — a \
                 resync-apply (or any node.rs) reset would defeat the #4861 \
                 fork-oscillation containment. Reset belongs only in the broadcast \
                 drivers on a genuine merge success."
            );
        }

        /// Pin (#4864 round-5 item 6): the CHANGED ResyncResponse apply arm MUST
        /// call `invalidate_payload_memo` (presence — the no-reset pin above only
        /// asserts ABSENCE of a reset), and it must live in the `state_changed:
        /// true` sub-arm so a no-op apply does NOT invalidate the memo (item 8).
        /// Dropping the call silently widens the memo staleness corner to the full
        /// 10-min TTL.
        #[test]
        fn resync_changed_apply_invalidates_payload_memo() {
            // Window-bound to the ResyncResponse RECEIVE-and-apply arm so the
            // far-away test literals below cannot satisfy the needles
            // (self-reference guard). Anchored on the receive-log event (assembled
            // via concat so this literal isn't self-matched) rather than the first
            // `InterestMessage::ResyncResponse {` — that matched the SEND-side
            // construction in the ResyncRequest arm, and the #4864 round-8 consume
            // gate inserted between the receive log and the apply pushed the
            // sub-arm markers past the old fixed window.
            let start = SOURCE
                .find(concat!("event = \"resync_response_", "received\""))
                .expect("ResyncResponse receive arm not found");
            // Window widened to 8000 (#4864 round-9 addendum): after the round-8
            // consume gate the margin to `state_changed: false,` was only ~125
            // bytes, so the next addition to the arm would push it past the bound
            // and fail with a misleading "sub-arm not found".
            let arm = &SOURCE[start..(start + 8000).min(SOURCE.len())];
            let invalidate = concat!("invalidate_", "payload_memo(");
            // Match the PATTERN form (trailing comma) so a prose mention of
            // `state_changed: false` in the changed:true arm's comment is not
            // mistaken for the false sub-arm (self-reference guard).
            let changed_true = arm
                .find("state_changed: true,")
                .expect("state_changed:true sub-arm not found");
            let invalidate_pos = arm.find(invalidate).expect(
                "the CHANGED ResyncResponse apply arm must call invalidate_payload_memo \
                 (#4864 round-5 item 6)",
            );
            let changed_false = arm
                .find("state_changed: false,")
                .expect("state_changed:false sub-arm not found");
            assert!(
                changed_true < invalidate_pos && invalidate_pos < changed_false,
                "invalidate_payload_memo must live in the state_changed:true sub-arm \
                 so a no-op apply (state_changed:false) does NOT invalidate the memo"
            );
        }
    }

    /// Tests for `ShutdownHandle::shutdown`'s drain behaviour. The
    /// drain stops in-flight client PUT/GET/UPDATE/SUBSCRIBE drivers
    /// from being torn down mid-operation when the gateway is stopped
    /// for an auto-update (motivating incident: `freenet-git` mirror
    /// failures on the nova gateway).
    mod shutdown_drain {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        /// Construct a ShutdownHandle wired to a fresh channel,
        /// counter, and admission gate, mirroring the production
        /// wire-up in `NodeBuilder::build`. The receiver is returned
        /// so tests can assert what (if anything) was sent; the gate
        /// is returned so tests can observe Phase 1 flipping it.
        fn make_handle(
            initial_count: usize,
            drain_timeout: Duration,
        ) -> (
            ShutdownHandle,
            Arc<AtomicUsize>,
            Arc<std::sync::atomic::AtomicBool>,
            tokio::sync::mpsc::Receiver<NodeEvent>,
        ) {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let counter = Arc::new(AtomicUsize::new(initial_count));
            // Every simulated op is admitted now, so it is within its
            // drain window for the whole (sub-second) test.
            let deadlines = Arc::new(op_state_manager::ClientOpDeadlines::default());
            for _ in 0..initial_count {
                deadlines.register(op_state_manager::DEFAULT_CLIENT_OP_DRAIN_WINDOW);
            }
            let gate = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let handle = ShutdownHandle {
                tx,
                inflight_client_ops: counter.clone(),
                inflight_client_op_deadlines: deadlines,
                shutting_down: gate.clone(),
                drain_timeout,
            };
            (handle, counter, gate, rx)
        }

        /// A ShutdownHandle plus the counter and deadline registry it
        /// reads, so tests can admit real `ClientOpGuard`s and control
        /// each op's age with the paused tokio clock.
        fn make_handle_with_deadlines(
            drain_timeout: Duration,
        ) -> (
            ShutdownHandle,
            Arc<AtomicUsize>,
            Arc<op_state_manager::ClientOpDeadlines>,
            tokio::sync::mpsc::Receiver<NodeEvent>,
        ) {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let counter = Arc::new(AtomicUsize::new(0));
            let deadlines = Arc::new(op_state_manager::ClientOpDeadlines::default());
            let handle = ShutdownHandle {
                tx,
                inflight_client_ops: counter.clone(),
                inflight_client_op_deadlines: deadlines.clone(),
                shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                drain_timeout,
            };
            (handle, counter, deadlines, rx)
        }

        /// A streaming PUT attempt's liveness window, the longest phase
        /// window drivers pass to `note_client_op_progress`.
        const PUT_STREAM_WINDOW: Duration =
            crate::operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT;

        fn admit(
            counter: &Arc<AtomicUsize>,
            deadlines: &Arc<op_state_manager::ClientOpDeadlines>,
        ) -> op_state_manager::ClientOpGuard {
            op_state_manager::ClientOpGuard::new(counter.clone(), deadlines.clone())
        }

        /// Regression for #5838. A SIGTERM on the `framework` test peer
        /// found 14 River PUTs in flight, all 68-119 s old and stuck in
        /// summary-first probes; the drain waited its full 30 s and 8
        /// were still running. Ops past their drain deadline must not
        /// hold the shutdown.
        #[tokio::test(start_paused = true)]
        async fn drain_does_not_wait_for_ops_past_their_deadline() {
            let (handle, counter, deadlines, mut rx) =
                make_handle_with_deadlines(Duration::from_secs(30));
            let stuck: Vec<_> = (0..14).map(|_| admit(&counter, &deadlines)).collect();
            tokio::time::advance(
                op_state_manager::DEFAULT_CLIENT_OP_DRAIN_WINDOW + Duration::from_secs(8),
            )
            .await;

            let start = tokio::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            assert!(
                elapsed < Duration::from_secs(1),
                "every in-flight op is past its deadline, so shutdown must not \
                 wait the 30 s drain for them (waited {elapsed:?})"
            );
            assert_eq!(counter.load(Ordering::SeqCst), 14);
            drop(stuck);
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// An op that is fresh at SIGTERM is waited for only until its
        /// deadline, not for the whole drain window.
        #[tokio::test(start_paused = true)]
        async fn drain_stops_when_last_op_reaches_its_deadline() {
            let (handle, counter, deadlines, mut rx) =
                make_handle_with_deadlines(Duration::from_secs(30));
            let _stuck = admit(&counter, &deadlines);
            let into_life =
                op_state_manager::DEFAULT_CLIENT_OP_DRAIN_WINDOW - Duration::from_secs(10);
            tokio::time::advance(into_life).await;

            let start = tokio::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            assert!(
                elapsed >= Duration::from_secs(10) && elapsed < Duration::from_secs(11),
                "the drain must wait for the op until its deadline (10 s from \
                 now) and no longer; waited {elapsed:?}"
            );
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// Ops past their deadline do not cut the drain short while a
        /// fresh op is still running: the drain waits for the fresh one
        /// to finish, then stops without waiting for the old ones.
        #[tokio::test(start_paused = true)]
        async fn drain_waits_for_fresh_op_but_not_ones_past_deadline() {
            let (handle, counter, deadlines, mut rx) =
                make_handle_with_deadlines(Duration::from_secs(30));
            let _stuck = admit(&counter, &deadlines);
            tokio::time::advance(
                op_state_manager::DEFAULT_CLIENT_OP_DRAIN_WINDOW + Duration::from_secs(5),
            )
            .await;
            let fresh = admit(&counter, &deadlines);
            let finisher = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(4)).await;
                drop(fresh);
            });

            let start = tokio::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            finisher.await.expect("finisher must not panic");
            assert!(
                elapsed >= Duration::from_secs(4) && elapsed < Duration::from_secs(5),
                "the drain must wait for the fresh op (4 s) and then stop \
                 without waiting for the old one; waited {elapsed:?}"
            );
            assert_eq!(
                counter.load(Ordering::SeqCst),
                1,
                "the old op is still in flight"
            );
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// A streaming transfer can legitimately outlast `OPERATION_TTL`.
        /// While it keeps making progress, the drain keeps waiting for it,
        /// even at 90 s old: the `freenet-git` mirror push the drain was
        /// built for (#4291).
        #[tokio::test(start_paused = true)]
        async fn drain_waits_for_old_op_while_it_makes_progress() {
            let (handle, counter, deadlines, mut rx) =
                make_handle_with_deadlines(Duration::from_secs(30));
            let streaming = admit(&counter, &deadlines);
            tokio::time::advance(Duration::from_secs(90)).await;
            let drain = streaming.drain_handle();
            let transfer =
                tokio::spawn(op_state_manager::with_client_op_drain(drain, async move {
                    // A fragment every 4 s, done after 12 s.
                    for _ in 0..3 {
                        op_state_manager::note_client_op_progress(PUT_STREAM_WINDOW);
                        tokio::time::sleep(Duration::from_secs(4)).await;
                    }
                    drop(streaming);
                }));
            // Let the transfer note its first fragment before the signal.
            tokio::task::yield_now().await;

            let start = tokio::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            transfer.await.expect("transfer task must not panic");
            assert!(
                elapsed >= Duration::from_secs(12) && elapsed < Duration::from_secs(13),
                "an op making progress must be waited for until it finishes; \
                 waited {elapsed:?}"
            );
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// A stream with no activity for a progress window ages out of the
        /// drain, even though the op is still in flight: here the last
        /// fragment was 5 s short of a window ago, so the drain stops after
        /// 5 s rather than at `drain_timeout`.
        #[tokio::test(start_paused = true)]
        async fn drain_stops_waiting_for_a_stalled_stream() {
            let (handle, counter, deadlines, mut rx) =
                make_handle_with_deadlines(Duration::from_secs(30));
            let stalled = admit(&counter, &deadlines);
            tokio::time::advance(Duration::from_secs(90)).await;
            op_state_manager::with_client_op_drain(stalled.drain_handle(), async {
                op_state_manager::note_client_op_progress(PUT_STREAM_WINDOW);
            })
            .await;
            tokio::time::advance(PUT_STREAM_WINDOW - Duration::from_secs(5)).await;

            let start = tokio::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            // One progress window plus the 1 s throttle slack every note
            // carries, after the last fragment.
            assert!(
                elapsed >= Duration::from_secs(6) && elapsed < Duration::from_secs(7),
                "the drain must stop one progress window (plus the note's 1 s \
                 slack) after the last fragment; waited {elapsed:?}"
            );
            assert_eq!(
                counter.load(Ordering::SeqCst),
                1,
                "the stalled op is still in flight"
            );
            drop(stalled);
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// Progress reaches only the op whose driver installed the scope,
        /// and outside any scope (relay drivers share the streaming code)
        /// it does nothing and does not panic.
        #[tokio::test(start_paused = true)]
        async fn progress_only_touches_the_scoped_op() {
            let (handle, counter, deadlines, mut rx) =
                make_handle_with_deadlines(Duration::from_secs(30));
            let other = admit(&counter, &deadlines);
            let scoped = admit(&counter, &deadlines);
            tokio::time::advance(
                op_state_manager::DEFAULT_CLIENT_OP_DRAIN_WINDOW + Duration::from_secs(1),
            )
            .await;
            // Unscoped: a no-op, so `other` stays past its deadline.
            op_state_manager::note_client_op_progress(PUT_STREAM_WINDOW);
            op_state_manager::with_client_op_drain(scoped.drain_handle(), async {
                op_state_manager::note_client_op_progress(PUT_STREAM_WINDOW);
            })
            .await;

            // `scoped` just made progress, so the drain waits; it finishes
            // after 3 s and the drain must then stop at once.
            let finisher = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                drop(scoped);
            });
            let start = tokio::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            finisher.await.expect("finisher must not panic");
            assert!(
                elapsed >= Duration::from_secs(3) && elapsed < Duration::from_secs(4),
                "the drain must wait only for the op that made progress; \
                 waited {elapsed:?}"
            );
            assert_eq!(
                counter.load(Ordering::SeqCst),
                1,
                "`other` is still in flight"
            );
            drop(other);
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// Progress never lets the drain run past `drain_timeout`, the
        /// bound systemd's `TimeoutStopSec` is sized against.
        #[tokio::test(start_paused = true)]
        async fn progressing_op_is_still_bounded_by_drain_timeout() {
            let (handle, counter, deadlines, mut rx) =
                make_handle_with_deadlines(Duration::from_secs(30));
            let streaming = admit(&counter, &deadlines);
            let drain = streaming.drain_handle();
            let transfer = tokio::spawn(op_state_manager::with_client_op_drain(drain, async {
                loop {
                    op_state_manager::note_client_op_progress(PUT_STREAM_WINDOW);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }));
            tokio::task::yield_now().await;

            let start = tokio::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            assert!(
                elapsed >= Duration::from_secs(30) && elapsed < Duration::from_secs(31),
                "the drain must stop at drain_timeout (30 s); waited {elapsed:?}"
            );
            transfer.abort();
            drop(streaming);
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// Source pin (#5838): progress only helps if the streaming phases
        /// note it and the client drivers run inside a drain scope.
        /// Without the scope the note is a silent no-op,
        /// and a healthy streaming PUT older than `OPERATION_TTL` would
        /// be cut off at shutdown (the #4291 mirror-push failure).
        #[test]
        fn streaming_phases_extend_the_client_op_drain() {
            // A live (non-comment) call, so commenting it out goes red.
            fn calls(code: &str, needle: &str) -> bool {
                code.lines()
                    .any(|l| l.contains(needle) && !l.trim_start().starts_with("//"))
            }
            // Production code only (an anchor that moves must not match a
            // test module's string literals), and free-function bodies end
            // at their column-0 closing brace.
            fn production(src: &'static str) -> &'static str {
                src.split_once("\n#[cfg(test)]\nmod ")
                    .expect("test module must be locatable")
                    .0
            }
            fn fn_body(src: &'static str, sig: &str) -> &'static str {
                let (_, after) = production(src)
                    .split_once(sig)
                    .unwrap_or_else(|| panic!("{sig} not found in production code"));
                after
                    .split_once("\n}\n")
                    .unwrap_or_else(|| panic!("end of {sig} not found"))
                    .0
            }
            let get = include_str!("operations/get/op_ctx_task.rs");
            for (what, src, sig) in [
                (
                    "the streaming PUT attempt",
                    include_str!("operations/op_ctx.rs"),
                    "\nasync fn await_streaming_attempt(",
                ),
                (
                    "GET stream assembly",
                    get,
                    "\nasync fn assemble_noting_progress<",
                ),
            ] {
                assert!(
                    calls(fn_body(src, sig), "note_client_op_progress("),
                    "{what} must note client-op progress"
                );
            }
            // The call spans lines once rustfmt splits its arguments, so
            // match it with whitespace removed, comment lines left out.
            let compact: String = fn_body(get, "\nasync fn assemble_and_cache_stream(")
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .flat_map(|l| l.split_whitespace())
                .collect();
            assert!(
                compact.contains("assemble_noting_progress(handle.assemble(),"),
                "GET stream assembly must go through assemble_noting_progress"
            );
            let assemble_and_cache = fn_body(get, "\nasync fn assemble_and_cache_stream(");
            assert!(
                calls(
                    assemble_and_cache,
                    "let handle = match claim_noting_progress("
                ),
                "the GET stream claim must go through claim_noting_progress"
            );

            for (name, src, start) in [
                (
                    "put",
                    include_str!("operations/put/op_ctx_task.rs"),
                    "\npub(crate) async fn start_client_put(",
                ),
                ("get", get, "\npub(crate) async fn start_client_get("),
            ] {
                let body = fn_body(src, start);
                assert!(
                    calls(body, "with_client_op_drain("),
                    "start_client_{name} must run its driver inside with_client_op_drain"
                );
            }
        }

        #[tokio::test]
        async fn shutdown_with_zero_ops_returns_immediately() {
            let (handle, _counter, _gate, mut rx) = make_handle(0, Duration::from_secs(60));
            let start = std::time::Instant::now();
            handle.shutdown().await;
            assert!(
                start.elapsed() < Duration::from_millis(100),
                "shutdown with zero in-flight ops should not sleep"
            );
            // Disconnect must still be sent.
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        #[tokio::test]
        async fn shutdown_waits_then_proceeds_on_timeout() {
            // 1 op in flight that never decrements; drain capped at 200ms.
            let (handle, _counter, _gate, mut rx) = make_handle(1, Duration::from_millis(200));
            let start = std::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            assert!(
                elapsed >= Duration::from_millis(180),
                "shutdown should wait the full drain timeout when ops \
                 never finish (elapsed: {elapsed:?})"
            );
            // Disconnect must still be sent so the node can exit.
            assert!(matches!(
                rx.recv()
                    .await
                    .expect("Disconnect must be sent even on drain timeout"),
                NodeEvent::Disconnect { .. }
            ));
        }

        #[tokio::test]
        async fn shutdown_proceeds_as_soon_as_counter_clears() {
            // 1 op in flight; another task decrements after 100ms.
            let (handle, counter, _gate, mut rx) = make_handle(1, Duration::from_secs(5));
            let counter_clone = counter.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                counter_clone.fetch_sub(1, Ordering::Relaxed);
            });
            let start = std::time::Instant::now();
            handle.shutdown().await;
            let elapsed = start.elapsed();
            assert!(
                elapsed >= Duration::from_millis(80) && elapsed < Duration::from_secs(2),
                "shutdown should return shortly after the counter clears, \
                 not wait the full drain timeout (elapsed: {elapsed:?})"
            );
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        #[tokio::test]
        async fn drain_disabled_skips_wait_even_with_ops_in_flight() {
            // Tests opt out of the drain via Duration::ZERO so a
            // SimNetwork teardown doesn't block on the 30s production
            // default. Verify the zero-timeout path bypasses the wait
            // entirely even when ops are "in flight".
            let (handle, _counter, _gate, mut rx) = make_handle(5, Duration::ZERO);
            let start = std::time::Instant::now();
            handle.shutdown().await;
            assert!(
                start.elapsed() < Duration::from_millis(50),
                "drain_timeout=0 must skip the wait"
            );
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }

        /// Phase 1 of the three-phase shutdown: admission gate MUST be
        /// flipped before the drain begins, so `start_client_*` calls
        /// arriving during the drain wait fail fast and don't slip
        /// through the post-drain race window. Codex reviewer call-out
        /// 2026-05 — re-opening this race re-opens the
        /// gateway-restart-kills-mirror-PUT failure for any op spawned
        /// in the window between drain-complete and Disconnect-send.
        #[tokio::test]
        async fn shutdown_closes_admission_gate_before_drain() {
            // 1 op in flight; drain caps at 500ms so we have time to
            // observe the gate during the wait.
            let (handle, counter, gate, mut rx) = make_handle(1, Duration::from_millis(500));
            assert!(
                !gate.load(Ordering::Relaxed),
                "admission gate must start closed"
            );

            let counter_clone = counter.clone();
            let gate_clone = gate.clone();
            let observed_during_drain = tokio::spawn(async move {
                // Wait briefly so shutdown's Phase 1 fires first.
                tokio::time::sleep(Duration::from_millis(50)).await;
                let g = gate_clone.load(Ordering::Relaxed);
                // Release the op so drain can complete.
                counter_clone.fetch_sub(1, Ordering::Relaxed);
                g
            });

            handle.shutdown().await;

            let gate_was_set_during_drain = observed_during_drain
                .await
                .expect("observer task must not panic");
            assert!(
                gate_was_set_during_drain,
                "shutdown() must flip the admission gate BEFORE the \
                 drain wait, not after. Otherwise a new client op \
                 spawned during the drain bypasses the gate, bumps \
                 the counter (now unobserved), and gets cut off."
            );
            assert!(matches!(
                rx.recv().await.expect("Disconnect must be sent"),
                NodeEvent::Disconnect { .. }
            ));
        }
    }

    // ───────────────────────────────────────────────────────────
    // #3798 Gap 1: cap stale-contract SyncStateToPeer emission per
    // Summaries message. Anti-amplification hardening — a peer whose
    // summary diverges on many contracts must not trigger an unbounded
    // burst of SyncStateToPeer events in one handler invocation.
    // ───────────────────────────────────────────────────────────
    mod stale_sync_cap {
        use super::super::{
            MAX_STALE_SYNCS_PER_SUMMARIES, StaleSyncDisposition, count_stale_syncs_emitted,
            emitted_indices_for_rotation, stale_sync_emit_budget,
        };
        use std::collections::HashSet;

        const EMIT: StaleSyncDisposition = StaleSyncDisposition::Emit;
        const BANNED: StaleSyncDisposition = StaleSyncDisposition::Banned;
        const NO_STATE: StaleSyncDisposition = StaleSyncDisposition::NoState;

        #[test]
        fn emit_budget_caps_at_max() {
            // Below cap: budget is the full count.
            assert_eq!(stale_sync_emit_budget(0), 0);
            assert_eq!(stale_sync_emit_budget(1), 1);
            assert_eq!(
                stale_sync_emit_budget(MAX_STALE_SYNCS_PER_SUMMARIES - 1),
                MAX_STALE_SYNCS_PER_SUMMARIES - 1
            );
            // At and above cap: budget saturates at the cap.
            assert_eq!(
                stale_sync_emit_budget(MAX_STALE_SYNCS_PER_SUMMARIES),
                MAX_STALE_SYNCS_PER_SUMMARIES
            );
            assert_eq!(
                stale_sync_emit_budget(MAX_STALE_SYNCS_PER_SUMMARIES + 1),
                MAX_STALE_SYNCS_PER_SUMMARIES
            );
            assert_eq!(
                stale_sync_emit_budget(MAX_STALE_SYNCS_PER_SUMMARIES * 100),
                MAX_STALE_SYNCS_PER_SUMMARIES
            );
        }

        /// The core regression: with far more stale contracts than the cap, the
        /// loop emits at most MAX_STALE_SYNCS_PER_SUMMARIES events. Without the
        /// cap this would emit one per contract (here, 200).
        #[test]
        fn many_stale_contracts_emit_at_most_cap() {
            let n = MAX_STALE_SYNCS_PER_SUMMARIES * 100; // 3200 divergent contracts
            let dispositions = vec![EMIT; n];
            let emitted = count_stale_syncs_emitted(&dispositions);
            assert_eq!(
                emitted, MAX_STALE_SYNCS_PER_SUMMARIES,
                "a peer diverging on {n} contracts must emit at most the cap \
                 ({MAX_STALE_SYNCS_PER_SUMMARIES}) SyncStateToPeer events per \
                 Summaries message, not one per contract"
            );
        }

        /// Boundary: exactly cap-many emittable contracts emit all of them.
        #[test]
        fn exactly_cap_emits_all() {
            let dispositions = vec![EMIT; MAX_STALE_SYNCS_PER_SUMMARIES];
            assert_eq!(
                count_stale_syncs_emitted(&dispositions),
                MAX_STALE_SYNCS_PER_SUMMARIES
            );
        }

        /// Below cap: emits exactly the emittable count, no spurious cap.
        #[test]
        fn below_cap_emits_all_emittable() {
            let dispositions = vec![EMIT; 5];
            assert_eq!(count_stale_syncs_emitted(&dispositions), 5);
            assert_eq!(count_stale_syncs_emitted(&[]), 0);
        }

        /// Banned / no-state contracts are skipped WITHOUT consuming the budget,
        /// so the emit count is the number of emittable contracts (capped), and
        /// a leading run of skips does not starve later emittable contracts when
        /// the total emittable count is under the cap.
        #[test]
        fn skips_do_not_consume_budget() {
            // 10 banned/no-state skips followed by 3 emittable contracts.
            // budget = min(13, cap) = 13 (cap is 32), so all 3 emit despite the
            // skips appearing first.
            let mut dispositions = vec![BANNED, NO_STATE, BANNED, NO_STATE, BANNED];
            dispositions.extend([NO_STATE, BANNED, NO_STATE, BANNED, NO_STATE]);
            dispositions.extend([EMIT, EMIT, EMIT]);
            assert_eq!(
                count_stale_syncs_emitted(&dispositions),
                3,
                "banned/no-state contracts must be skipped without consuming \
                 the emit budget"
            );
        }

        /// Even with skips interleaved, the number of EMIT events never exceeds
        /// the cap when there are more than `cap` emittable contracts. Here the
        /// budget = min(len, cap) where len > cap, so the loop stops at the cap
        /// (the trailing emittable contracts beyond the cap are deferred).
        #[test]
        fn interleaved_skips_still_capped() {
            // cap*3 emittable contracts, each preceded by one skip → len = cap*6,
            // budget = cap. The loop counts only EMITs toward the budget and
            // breaks at the cap.
            let mut dispositions = Vec::new();
            for _ in 0..(MAX_STALE_SYNCS_PER_SUMMARIES * 3) {
                dispositions.push(BANNED);
                dispositions.push(EMIT);
            }
            let emitted = count_stale_syncs_emitted(&dispositions);
            assert_eq!(
                emitted, MAX_STALE_SYNCS_PER_SUMMARIES,
                "emitted SyncStateToPeer events must be capped at \
                 {MAX_STALE_SYNCS_PER_SUMMARIES} even with skips interleaved"
            );
        }

        /// Starvation regression (codex P2 on PR #4468): with more stale
        /// contracts than the cap, the random rotation must make EVERY contract
        /// eligible for some rotation start. Otherwise a contract stuck in the
        /// fixed leading `cap` positions would re-consume the budget every cycle
        /// and permanently starve the tail. Asserts the union of emitted indices
        /// over all rotation starts covers the whole stale set.
        #[test]
        fn rotation_covers_every_contract_over_cap() {
            let total = MAX_STALE_SYNCS_PER_SUMMARIES * 3; // 96 > cap
            let mut covered = HashSet::new();
            for start in 0..total {
                for idx in emitted_indices_for_rotation(total, start) {
                    covered.insert(idx);
                }
            }
            assert_eq!(
                covered.len(),
                total,
                "every one of the {total} stale contracts must be reachable for \
                 some rotation start — otherwise contracts past the cap are \
                 permanently starved when the leading prefix stays stale"
            );
            // And each cycle still emits exactly the cap (no over/under-emit).
            for start in 0..total {
                assert_eq!(
                    emitted_indices_for_rotation(total, start).len(),
                    MAX_STALE_SYNCS_PER_SUMMARIES
                );
            }
        }

        /// A contract stuck at original index 0 (its emit keeps failing) must
        /// NOT prevent an over-cap contract from being attempted. With
        /// `total = cap + 1`, each rotation window of `cap` consecutive indices
        /// (mod total) covers all but exactly one index, so there is a rotation
        /// start whose window includes the tail index while excluding the
        /// assumed-stuck head index 0 — proving the anti-starvation property the
        /// deterministic prefix-only loop lacked.
        #[test]
        fn stuck_prefix_does_not_block_tail_under_rotation() {
            let total = MAX_STALE_SYNCS_PER_SUMMARIES + 1; // cap + 1
            let last = total - 1;
            let mut found = false;
            for start in 0..total {
                let window: HashSet<usize> = emitted_indices_for_rotation(total, start)
                    .into_iter()
                    .collect();
                if window.contains(&last) && !window.contains(&0) {
                    found = true;
                    break;
                }
            }
            assert!(
                found,
                "there must be a rotation start that attempts the tail contract \
                 ({last}) without attempting the (assumed-stuck) head contract \
                 (0); otherwise a stuck head starves the tail"
            );
        }

        /// Source-scrape pin: the `Summaries` arm of
        /// `handle_interest_sync_message` must still wire the emit budget into
        /// its `for contract in stale_contracts` loop (compute the budget,
        /// rotate by a random offset when over the cap to avoid starvation,
        /// break when `emitted >= emit_budget`, and increment `emitted` per
        /// emission). Guards against a future refactor silently dropping the
        /// cap or the rotation and re-opening the #3798 Gap 1 amplification
        /// burst / starvation — the behavioral tests above run against the
        /// model helpers, not the live loop, so this pin keeps the two in
        /// lockstep.
        #[test]
        fn stale_sync_loop_uses_emit_budget_pin() {
            const SOURCE: &str = include_str!("node.rs");

            // Bound the search window to the stale-contract emission loop.
            let loop_anchor = "for contract in stale_contracts {";
            let start = SOURCE.find(loop_anchor).expect(
                "stale-contract emission loop not found; the `for contract in \
                 stale_contracts` loop has been renamed or moved — update this \
                 pin and re-verify the #3798 Gap 1 cap is still applied",
            );
            // End the window at the next sibling loop in the Summaries arm.
            let window_end = SOURCE[start..]
                .find("for (key, state_hash) in confirmed_states {")
                .map(|off| start + off)
                .unwrap_or(SOURCE.len());
            // Include the budget computation that immediately precedes the loop.
            let budget_decl = "let emit_budget = stale_sync_emit_budget(";
            let budget_pos = SOURCE[..start]
                .rfind(budget_decl)
                .expect("emit budget is not computed before the stale-sync loop");
            let window = &SOURCE[budget_pos..window_end];

            assert!(
                window.contains("stale_sync_emit_budget("),
                "stale-sync loop no longer computes the emit budget — the \
                 #3798 Gap 1 cap has been dropped"
            );
            assert!(
                window.contains("if emitted >= emit_budget {"),
                "stale-sync loop no longer breaks when the emit budget is \
                 reached — the #3798 Gap 1 cap is not enforced"
            );
            assert!(
                window.contains("emitted += 1;"),
                "stale-sync loop no longer counts emissions against the budget \
                 — the #3798 Gap 1 cap cannot be enforced without it"
            );
            assert!(
                window.contains("MAX_STALE_SYNCS_PER_SUMMARIES"),
                "stale-sync cap warning no longer references the cap constant"
            );
            // Starvation avoidance (codex P2 on #4468): the over-cap branch must
            // rotate the stale set by a random offset before the loop, else a
            // stuck leading prefix re-consumes the cap every cycle and starves
            // the tail.
            assert!(
                window.contains("if total_stale > emit_budget {")
                    && window.contains("rotate_left("),
                "stale-sync loop no longer rotates the stale set when over the \
                 cap — over-cap contracts can be permanently starved by a stuck \
                 prefix (#3798 Gap 1 / #4468 codex P2)"
            );
            assert!(
                window.contains("GlobalRng::random_range("),
                "stale-sync rotation offset is no longer drawn from GlobalRng — \
                 a fixed/non-random rotation does not avoid starvation and \
                 breaks simulation determinism"
            );
        }

        /// Source-scrape pin: the shadow-mode futile-repair attempt is recorded
        /// only where a heal is ACTUALLY emitted.
        ///
        /// The behavioural tests in `futile_repair_shadow` cannot see this: the
        /// harness contract is never banned, always has local state, and never
        /// exceeds the emit budget, so moving `record_repair_attempt` above
        /// those gates leaves them all green. But a heal we did not send is not
        /// a repair, and counting one would turn the detector into a measure of
        /// our own emit budget — the exact "metric re-derived away from the
        /// decision" failure in `.claude/rules/bug-prevention-patterns.md`.
        #[test]
        fn futile_repair_attempt_is_recorded_only_where_the_heal_is_emitted() {
            const SOURCE: &str = include_str!("node.rs");

            // Scoped to `emit_stale_peer_syncs`'s OWN body. An earlier revision
            // ran the window from the loop header to an anchor ~500 lines later
            // in the `Summaries` arm, so it stayed green for a
            // `record_repair_attempt` moved clean out of the function — which
            // is precisely the regression it names. The function's body ends at
            // the first `\n}` in column 0 after its signature, which is what a
            // top-level `fn` terminator looks like in this file.
            let fn_start = SOURCE
                .find("async fn emit_stale_peer_syncs(")
                .expect("emit_stale_peer_syncs not found — update this pin");
            let fn_end = fn_start
                + SOURCE[fn_start..]
                    .find("\n}\n")
                    .expect("end of emit_stale_peer_syncs not found")
                + 1;
            let body = &SOURCE[fn_start..fn_end];
            let start = fn_start
                + body
                    .find("for contract in stale_contracts {")
                    .expect("stale-contract emission loop not found");
            let window = &SOURCE[start..fn_end];

            let record = window.find("try_record_repair_attempt(").expect(
                "the futile-repair attempt is no longer recorded in the heal \
                 emission loop — the detector cannot pair an outcome with an \
                 attempt that was never recorded",
            );
            for (gate, why) in [
                (
                    "if emitted >= emit_budget {",
                    "an over-budget contract is deferred, not healed",
                ),
                (
                    "is_banned(contract.id())",
                    "a banned contract is skipped, not healed",
                ),
                (
                    "should_suppress_futile_repair",
                    "a quarantined futile-repair edge is skipped, not healed",
                ),
                (
                    "Skipping stale-peer sync",
                    "a contract with no local state is skipped, not healed",
                ),
            ] {
                let gate_pos = window.find(gate).unwrap_or_else(|| {
                    panic!("heal-loop gate `{gate}` not found — update this pin")
                });
                assert!(
                    gate_pos < record,
                    "try_record_repair_attempt must come AFTER `{gate}`: {why}, so \
                     charging the edge for it makes the futile-repair detector \
                     measure our own emit budget instead of whether repair works"
                );
            }
            let emitted_pos = window
                .find("emitted += 1;")
                .expect("heal-loop gate `emitted += 1;` not found: update this pin");
            assert!(
                record < emitted_pos,
                "emitted += 1 must come AFTER try_record_repair_attempt so a \
                 quarantine-suppressed edge never consumes emit_budget"
            );
        }

        /// Source-scrape pin: the outcome sites must pass the COMPARISON
        /// VERDICT, not a constant.
        ///
        /// This is the mutation the feature is defined against — a detector fed
        /// `false` unconditionally counts every repair as futile and is
        /// measuring load. `futile_repair_shadow` fails under that mutation
        /// too; this pin survives a `#[cfg(test)]` module being cut, and names
        /// the two observation sites so a third one cannot be added silently.
        #[test]
        fn futile_repair_outcome_sites_pass_the_staleness_verdict() {
            use crate::node::tests::code_only;

            const SOURCE: &str = include_str!("node.rs");
            let handler = SOURCE
                .find("async fn handle_interest_sync_message(")
                .expect("handle_interest_sync_message not found");
            // Bound the window to the handler region. Without this the pin
            // matches its OWN source (this test names every needle it looks
            // for) and passes no matter what the handler does — the
            // self-matching-needle trap.
            let handler_end = handler
                + SOURCE[handler..]
                    .find("\n#[cfg(test)]")
                    .or_else(|| SOURCE[handler..].find("\nmod tests {"))
                    .expect("end of handler region not found");
            let body = code_only(&SOURCE[handler..handler_end]);

            let sites: Vec<_> = body.match_indices("record_repair_outcome(").collect();
            assert_eq!(
                sites.len(),
                2,
                "expected exactly two futile-repair outcome sites (the \
                 `Summaries` two-sided comparison and the `SummaryDigests` \
                 agreement); found {}. A new site must be a genuinely \
                 two-sided comparison, or the detector starts scoring \
                 one-sided reports as successful repairs",
                sites.len()
            );
            let mut passes_tracked_evidence = 0usize;
            for (pos, _) in sites {
                let call = &body[pos..body[pos..]
                    .find(");")
                    .map(|o| pos + o)
                    .unwrap_or(body.len())];
                // Whitespace-stripped: rustfmt collapses or explodes an
                // argument list depending on how long the arguments are, so a
                // pin that matches raw source breaks the first time an argument
                // is renamed — and a broken pin gets weakened, not fixed. Only
                // the argument SEQUENCE is load-bearing here.
                let squashed_call: String = call.split_whitespace().collect();
                assert!(
                    squashed_call.contains("!is_stale"),
                    "a futile-repair outcome site passes something other than \
                     `!is_stale`: the verdict IS the detector — a constant \
                     there measures repair volume, not repair failure. Got: \
                     {call}"
                );
                // The verdict alone is not enough. `is_stale` also comes out
                // `true` when the per-message probe budget ran out or the delta
                // probe failed, neither of which is evidence about convergence,
                // and the first of those grows with peer breadth rather than
                // with brokenness. Every site must say which it is.
                assert!(
                    squashed_call.contains("evidence")
                        || squashed_call.contains("OutcomeEvidence::"),
                    "a futile-repair outcome site no longer passes an \
                     `OutcomeEvidence`: without it the load-correlated \
                     budget-exhausted default is counted as futility and the \
                     headline number tracks how busy this node is. Got: {call}"
                );
                if squashed_call.contains("!is_stale,evidence") {
                    passes_tracked_evidence += 1;
                }
            }
            assert_eq!(
                passes_tracked_evidence, 1,
                "exactly one outcome site (the `Summaries` arm) must pass the \
                 `evidence` TRACKED alongside the staleness decision. \
                 Hard-coding `OutcomeEvidence::Verdict` there re-derives the \
                 provenance away from the branch that took the default, which \
                 is the whole finding — only the `SummaryDigests` agreement \
                 arm may name a literal, and only because it compares \
                 byte-identical operands and can take no default"
            );
            // Whitespace-stripped so rustfmt wrapping the condition cannot
            // break the pin.
            let squashed: String = body.split_whitespace().collect();
            assert!(
                squashed.contains("our_summary.is_some()&&their_summary.is_some()"),
                "the `Summaries` outcome site no longer gates on a TWO-SIDED \
                 comparison — the one-sided arms return `false` for \"no basis \
                 to heal\", not for \"converged\", and feeding those in scores \
                 every contract we do not host as a successful repair"
            );
        }
    }

    // ───────────────────────────────────────────────────────────
    // Per-message cap on semantic-staleness WASM probes
    // (`MAX_STALENESS_PROBES_PER_SUMMARIES`). A peer sending crafted/novel
    // summary bytes for every hosted contract must not force unbounded
    // `get_state_delta` execution on the serial contract loop (#4857
    // secondary-finding DoS hardening). Cache hits are free and never
    // consume the budget; only cache MISSES (which need WASM) are rationed,
    // and the overflow falls back to the conservative byte comparison.
    // ───────────────────────────────────────────────────────────
    mod staleness_probe_cap {
        use super::super::{
            MAX_STALENESS_PROBES_PER_SUMMARIES, StalenessProbeAction, plan_staleness_probe,
        };

        #[test]
        fn cache_hit_bypasses_budget() {
            // A cache hit does no WASM, so it is answered even far past the cap.
            assert_eq!(
                plan_staleness_probe(Some(true), 0),
                StalenessProbeAction::UseCached(true)
            );
            assert_eq!(
                plan_staleness_probe(Some(false), MAX_STALENESS_PROBES_PER_SUMMARIES * 10),
                StalenessProbeAction::UseCached(false)
            );
        }

        #[test]
        fn cache_miss_probes_until_budget_then_falls_back() {
            // Under budget: run the WASM probe.
            assert_eq!(
                plan_staleness_probe(None, 0),
                StalenessProbeAction::RunProbe
            );
            assert_eq!(
                plan_staleness_probe(None, MAX_STALENESS_PROBES_PER_SUMMARIES - 1),
                StalenessProbeAction::RunProbe
            );
            // At/over budget: stop probing, fall back to the byte comparison.
            assert_eq!(
                plan_staleness_probe(None, MAX_STALENESS_PROBES_PER_SUMMARIES),
                StalenessProbeAction::BudgetExhaustedFallBack
            );
            assert_eq!(
                plan_staleness_probe(None, MAX_STALENESS_PROBES_PER_SUMMARIES + 5),
                StalenessProbeAction::BudgetExhaustedFallBack
            );
        }

        /// Simulates the handler loop's counter over a run of byte-differing
        /// cache-MISS contracts (the DoS shape: novel bytes for every contract)
        /// and asserts WASM probes are hard-capped while the overflow falls back
        /// to the conservative byte compare.
        #[test]
        fn probe_budget_caps_wasm_probes_per_message() {
            let total_contracts = MAX_STALENESS_PROBES_PER_SUMMARIES * 3; // 96 > cap
            let mut probes_used = 0usize;
            let mut probed = 0usize;
            let mut fell_back = 0usize;
            for _ in 0..total_contracts {
                match plan_staleness_probe(None, probes_used) {
                    StalenessProbeAction::RunProbe => {
                        probes_used += 1;
                        probed += 1;
                    }
                    StalenessProbeAction::BudgetExhaustedFallBack => fell_back += 1,
                    StalenessProbeAction::UseCached(_) => {
                        unreachable!("every contract is a cache miss in this scenario")
                    }
                }
            }
            assert_eq!(
                probed, MAX_STALENESS_PROBES_PER_SUMMARIES,
                "WASM probes must be hard-capped at the per-message budget"
            );
            assert_eq!(
                fell_back,
                total_contracts - MAX_STALENESS_PROBES_PER_SUMMARIES,
                "every over-budget contract must fall back to byte-compare"
            );
        }
    }

    // ───────────────────────────────────────────────────────────
    // Regression guard for #3791 (fixed by #3793) / #3796.
    //
    // The summary-mismatch handler in `handle_interest_sync_message`'s
    // `Summaries` arm must heal a stale peer with a TARGETED
    // `SyncStateToPeer` aimed at exactly that peer — never a
    // `BroadcastStateChange`, which fans the state out to ALL subscribers
    // (~28 peers in production) and caused the 19:1–163:1 upload/download
    // ratios reported in #3791.
    //
    // The ORIGINAL regression test only exercised `InterestManager`
    // stale-peer *data* logic and would have stayed green if the `node.rs`
    // dispatch were reverted to `BroadcastStateChange`. These tests instead
    // exercise the actual `node.rs` dispatch DECISION — which `NodeEvent`
    // variant is built, and which peer it targets — via the pure
    // `stale_peer_sync_event` builder the production loop calls. Reverting
    // that builder to a broadcast fails `is_targeted_not_broadcast`; a
    // source-scrape pin (`emit_site_uses_targeted_builder`) additionally
    // fails if the loop stops routing through the builder.
    // ───────────────────────────────────────────────────────────
    mod fanout_regression_guard {
        use super::super::stale_peer_sync_event;
        use crate::message::NodeEvent;
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey, WrappedState};

        fn test_key() -> ContractKey {
            ContractKey::from_id_and_code(
                ContractInstanceId::new([7u8; 32]),
                CodeHash::new([9u8; 32]),
            )
        }

        /// The load-bearing assertion: the summary-mismatch heal event is a
        /// TARGETED `SyncStateToPeer` at the reporting peer, NOT an
        /// all-subscriber `BroadcastStateChange`. This is exactly the bug
        /// #3791 reintroduced — the event that reverting the fix would flip
        /// back to a broadcast fan-out.
        #[test]
        fn stale_peer_sync_event_is_targeted_not_broadcast() {
            let key = test_key();
            let state = WrappedState::new(vec![1, 2, 3, 4]);
            let target: std::net::SocketAddr = "203.0.113.7:31337".parse().unwrap();

            let event = stale_peer_sync_event(key, state.clone(), target);

            // The whole point of #3791/#3796: this MUST be a targeted
            // SyncStateToPeer, NOT a BroadcastStateChange (all-subscriber
            // fan-out) or any other variant.
            let NodeEvent::SyncStateToPeer {
                key: ev_key,
                new_state,
                target: ev_target,
            } = event
            else {
                panic!(
                    "summary-mismatch heal must emit a targeted SyncStateToPeer, \
                     got fan-out/other variant: {event:?}"
                );
            };
            assert_eq!(
                ev_target, target,
                "SyncStateToPeer must target EXACTLY the peer that reported the \
                 stale summary, not any other peer"
            );
            assert_eq!(ev_key, key, "event must carry the mismatched contract key");
            assert_eq!(
                new_state.as_ref(),
                state.as_ref(),
                "event must carry the local state to heal the peer with"
            );
        }

        /// A different reporting peer must be the sole target — proves the
        /// event is genuinely per-peer targeted and not accidentally fixed to
        /// one address.
        #[test]
        fn stale_peer_sync_event_targets_the_reporting_peer() {
            let key = test_key();
            let state = WrappedState::new(vec![0xAB]);
            let a: std::net::SocketAddr = "198.51.100.1:1000".parse().unwrap();
            let b: std::net::SocketAddr = "198.51.100.2:2000".parse().unwrap();

            for target in [a, b] {
                let event = stale_peer_sync_event(key, state.clone(), target);
                let NodeEvent::SyncStateToPeer {
                    target: ev_target, ..
                } = event
                else {
                    panic!("expected targeted SyncStateToPeer, got {event:?}");
                };
                assert_eq!(ev_target, target);
            }
        }

        /// Source-scrape pin: the production emit site in the `Summaries` arm
        /// must route through `stale_peer_sync_event` rather than constructing
        /// a `NodeEvent` inline. Without this, someone could reintroduce an
        /// inline `NodeEvent::BroadcastStateChange { .. }` at the emit site and
        /// leave the (still-passing) builder tests above untouched — the exact
        /// test-gap #3796 calls out.
        #[test]
        fn emit_site_uses_targeted_builder() {
            const SOURCE: &str = include_str!("node.rs");

            let anchor = "for contract in stale_contracts {";
            let start = SOURCE
                .find(anchor)
                .expect("stale-contract emission loop not found — update this pin");
            let window_end = SOURCE[start..]
                .find("for (key, state_hash) in confirmed_states {")
                .map(|off| start + off)
                .unwrap_or(SOURCE.len());
            let window = &SOURCE[start..window_end];

            assert!(
                window.contains("stale_peer_sync_event(contract, state, source)"),
                "the stale-peer heal emit site no longer routes through \
                 `stale_peer_sync_event(contract, state, source)` — the \
                 targeted-vs-broadcast dispatch decision is no longer pinned \
                 by the builder tests (#3791/#3796)"
            );
            assert!(
                !window.contains("NodeEvent::BroadcastStateChange"),
                "the stale-peer heal emit site now constructs a \
                 NodeEvent::BroadcastStateChange — this is the #3791 \
                 regression (all-subscriber fan-out instead of a targeted \
                 SyncStateToPeer)"
            );
        }

        /// Source-scrape pin for the SECOND emit site (#3796 B2 gap): the
        /// proximity-cache overlap path in the connect handler must also route
        /// through `stale_peer_sync_event` and MUST NOT construct an inline
        /// `NodeEvent::SyncStateToPeer` (which a future edit could silently
        /// flip to `BroadcastStateChange`, uncaught by any test). This site
        /// was left unguarded by the first #3796 pass; this test closes it so
        /// BOTH targeted-send sites are pinned to the same guarded builder.
        #[test]
        fn proximity_overlap_emit_site_uses_targeted_builder() {
            const SOURCE: &str = include_str!("node.rs");

            let anchor = "Proximity cache overlap — syncing state to neighbor";
            let start = SOURCE
                .find(anchor)
                .expect("proximity-overlap emit site not found — update this pin");
            // Bound the window to the emit block: from the log line to the end
            // of the best-effort error handler that follows the try_notify call.
            let window_end = SOURCE[start..]
                .find("for proximity sync (best-effort)")
                .map(|off| start + off)
                .expect("proximity-overlap emit block end marker not found");
            let window = &SOURCE[start..window_end];

            assert!(
                window.contains("stale_peer_sync_event(key, state, source)"),
                "the proximity-overlap emit site no longer routes through \
                 `stale_peer_sync_event(key, state, source)` — its \
                 targeted-vs-broadcast dispatch decision is no longer pinned \
                 by the builder tests (#3791/#3796 B2 gap)"
            );
            assert!(
                !window.contains("NodeEvent::SyncStateToPeer"),
                "the proximity-overlap emit site constructs an inline \
                 NodeEvent::SyncStateToPeer instead of using the guarded \
                 builder — an inline construction is one edit away from an \
                 unguarded BroadcastStateChange fan-out (#3796 B2 gap)"
            );
            assert!(
                !window.contains("NodeEvent::BroadcastStateChange"),
                "the proximity-overlap emit site now constructs a \
                 NodeEvent::BroadcastStateChange — all-subscriber fan-out \
                 instead of a targeted SyncStateToPeer (#3791/#3796)"
            );
        }
    }

    /// Behavioural tests for the hash-first `InterestSync` exchange (#4965).
    ///
    /// The exchange replaces "ship every summary to every co-host every cycle"
    /// with "ship a digest, ship the bytes only on mismatch". The properties
    /// that matter, and that these tests pin:
    ///
    /// 1. A digest MATCH puts no summary bytes on the wire, yet still seeds the
    ///    peer-summary cache and still runs the staleness check.
    /// 2. A digest MISMATCH asks for the bytes, and the resulting `Summaries`
    ///    runs the untouched original handler — so the targeted
    ///    `SyncStateToPeer` heal still fires.
    /// 3. A peer that sends no digest at all (an old peer, or one with no
    ///    state) still converges.
    mod hash_first_summaries {
        use super::*;
        use crate::contract::{ContractHandlerEvent, StoreResponse};
        use crate::message::{InterestMessage, NodeEvent, SummaryDigestEntry, SummaryEntry};
        use crate::ring::interest::{PeerKey, contract_hash, summary_digest};
        use either::Either;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;

        /// Everything a hash-first handler test needs, kept alive together.
        struct Harness {
            op_manager: Arc<OpManager>,
            notifications: crate::node::EventLoopNotificationsReceiver,
            /// The one contract the node hosts, is locally interested in, and
            /// can summarize.
            key: ContractKey,
            /// The summary the stand-in contract handler reports for `key`.
            our_summary: Vec<u8>,
            /// A connected peer, recorded at the hash-first version floor.
            new_peer: SocketAddr,
            /// A connected peer with NO recorded version (an old peer, as far
            /// as the fail-closed gate is concerned).
            old_peer: SocketAddr,
            /// How many `GetSummaryQuery` round trips the stand-in contract
            /// handler has answered. The observable for the amplification
            /// bound: it counts the EXPENSIVE operation directly, rather than
            /// a proxy that could stay flat while the work still happened.
            summary_queries: std::sync::Arc<std::sync::atomic::AtomicUsize>,
            /// Contract keys whose `GetSummaryQuery` returns
            /// `Err(ContractQueueFull)` to simulate `Priority::Background`
            /// shedding under load (#5212).
            shed_summary_keys: std::sync::Arc<parking_lot::Mutex<HashSet<ContractKey>>>,
            _guard: Box<dyn std::any::Any>,
        }

        impl Harness {
            fn peer_key_of(&self, addr: SocketAddr) -> PeerKey {
                PeerKey::from(
                    self.op_manager
                        .ring
                        .connection_manager
                        .get_peer_by_addr(addr)
                        .expect("peer must be connected")
                        .pub_key
                        .clone(),
                )
            }

            /// Every `SyncStateToPeer` heal emitted so far, as
            /// (contract, target). This is the observable the "PRESERVE THE
            /// HEAL" property is asserted on.
            /// Drain the heals emitted so far, and deliver each one: this
            /// harness has no broadcast queue, so it stands in for the queue
            /// handing the leg to the peer, which is what lets the next
            /// comparison judge the repair (#6574). Use
            /// [`Self::drain_heals_undelivered`] for a heal still queued.
            fn drain_heals(&mut self) -> Vec<(ContractKey, SocketAddr)> {
                let out = self.drain_heals_undelivered();
                for (key, target) in &out {
                    if let Some(pk) = get_peer_key_from_addr(&self.op_manager, *target) {
                        self.op_manager
                            .interest_manager
                            .record_state_delivered(key, &pk);
                    }
                }
                out
            }

            /// Drain the heals emitted so far WITHOUT delivering them, as when
            /// the broadcast queue is still holding the legs (budget pacing).
            fn drain_heals_undelivered(&mut self) -> Vec<(ContractKey, SocketAddr)> {
                let mut out = Vec::new();
                while let Ok(ev) = self.notifications.notifications_receiver.try_recv() {
                    if let Either::Right(NodeEvent::SyncStateToPeer { key, target, .. }) = ev {
                        out.push((key, target));
                    }
                }
                out
            }
        }

        /// Build a node that hosts exactly one contract with a known summary,
        /// connected to one hash-first-capable peer and one pre-floor peer.
        ///
        /// `contract_state_present` returns `true` when no hosting storage is
        /// attached, so the `should_summarize_or_broadcast` gate is satisfied
        /// by `host_contract` alone and no redb temp dir is needed.
        /// What the stand-in contract handler answers a `GetDeltaQuery` — the
        /// semantic-staleness probe (#4857) — with.
        ///
        /// These are the three things `interest::peer_summary_has_pending_state`
        /// can return, and they produce three DIFFERENT provenances for one
        /// `is_stale: bool`. The futile-repair detector has to tell them apart
        /// (see `crate::ring::futile_repair::OutcomeEvidence`), so the harness
        /// has to be able to produce them.
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum DeltaBehavior {
            /// The contract holds state the peer lacks: a byte mismatch is a
            /// real divergence and heals. The default, and what every
            /// pre-existing test here assumes.
            NonEmpty,
            /// The contract says the peer is logically converged despite
            /// differing summary bytes — the non-deterministic-serialization
            /// shape #4857 exists for. A real verdict, and it is NOT stale.
            Empty,
            /// The probe produced no verdict at all.
            /// `summary_indicates_stale_peer` then falls back to the
            /// conservative byte compare, so the peer reads STALE on no
            /// evidence whatsoever.
            Failing,
        }

        async fn build_harness(id: &str, port_base: u16, our_summary: Vec<u8>) -> Harness {
            build_harness_with(id, port_base, our_summary, DeltaBehavior::NonEmpty).await
        }

        async fn build_harness_with(
            id: &str,
            port_base: u16,
            our_summary: Vec<u8>,
            delta_behavior: DeltaBehavior,
        ) -> Harness {
            let config_args = crate::config::ConfigArgs {
                id: Some(id.to_string()),
                mode: Some(crate::contract::OperationMode::Local),
                ..Default::default()
            };
            let node_config = NodeConfig::new(config_args.build().await.expect("build Config"))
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
            let self_addr: SocketAddr = format!("127.0.0.1:{port_base}").parse().unwrap();
            op_manager
                .ring
                .connection_manager
                .set_own_addr_local_for_test(self_addr);

            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new([42u8; 32]),
                CodeHash::new([43u8; 32]),
            );
            // Hosted + locally interested + hash-indexed, so
            // `summary_if_hosted_or_in_use` will summarize it and
            // `lookup_by_hash` will resolve the peer's advertised hash to it.
            let _ = op_manager.ring.host_contract(
                key,
                128,
                crate::ring::AccessType::Put,
                crate::ring::HostingCause::Other,
            );
            op_manager.interest_manager.register_local_hosting(&key);

            // Two connected peers, distinguished ONLY by whether a remote
            // version was recorded — the exact production discriminator.
            let new_peer: SocketAddr = format!("127.0.0.1:{}", port_base + 1).parse().unwrap();
            let old_peer: SocketAddr = format!("127.0.0.1:{}", port_base + 2).parse().unwrap();
            for (i, addr) in [new_peer, old_peer].into_iter().enumerate() {
                let pub_key = crate::transport::TransportPublicKey::from_bytes([(i as u8) + 1; 32]);
                assert!(
                    op_manager.ring.connection_manager.add_connection(
                        crate::ring::Location::new(0.1 + (i as f64) * 0.1),
                        addr,
                        pub_key,
                        false,
                    ),
                    "test peer must be admitted to the ring"
                );
            }
            op_manager.ring.connection_manager.record_remote_version(
                new_peer,
                Some(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION),
            );

            let summary_for_handler = our_summary.clone();
            let handler_key = key;
            let summary_queries = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let queries_for_handler = std::sync::Arc::clone(&summary_queries);
            let shed_summary_keys = std::sync::Arc::new(parking_lot::Mutex::new(HashSet::new()));
            let shed_for_handler = std::sync::Arc::clone(&shed_summary_keys);
            let handler = tokio::spawn(async move {
                while let Ok((id, ev, _priority)) = ch_channel.recv_from_sender().await {
                    #[allow(
                        clippy::wildcard_enum_match_arm,
                        reason = "a stand-in executor loop: it only serves the \
                                  three queries this test issues, and \
                                  ContractHandlerEvent has 20+ variants — any \
                                  other event reaching it is an unexpected-input \
                                  panic, not a silent fallthrough"
                    )]
                    let response = match ev {
                        ContractHandlerEvent::GetSummaryQuery { key } => {
                            queries_for_handler.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let summary = if shed_for_handler.lock().contains(&key) {
                                Err(crate::contract::ExecutorError::other(
                                    crate::contract::ContractQueueFull,
                                ))
                            } else {
                                Ok(StateSummary::from(summary_for_handler.clone()))
                            };
                            ContractHandlerEvent::GetSummaryResponse { key, summary }
                        }
                        ContractHandlerEvent::GetQuery { .. } => {
                            ContractHandlerEvent::GetResponse {
                                key: Some(handler_key),
                                response: Ok(StoreResponse {
                                    state: Some(WrappedState::new(vec![1u8, 2, 3])),
                                    contract: None,
                                }),
                            }
                        }
                        // The semantic-staleness probe (#4857). The default
                        // (`NonEmpty`) is the contract answering "yes, I hold
                        // state this peer lacks", which is what turns a byte
                        // mismatch into a real heal — returning an empty delta
                        // by default would make every divergence test vacuous.
                        // The other two variants exist so a test can produce
                        // the OTHER two provenances of `is_stale`; see
                        // `DeltaBehavior`.
                        ContractHandlerEvent::GetDeltaQuery { key, .. } => {
                            let delta = match delta_behavior {
                                DeltaBehavior::NonEmpty => {
                                    Ok(freenet_stdlib::prelude::StateDelta::from(vec![1u8, 2, 3]))
                                }
                                DeltaBehavior::Empty => {
                                    Ok(freenet_stdlib::prelude::StateDelta::from(Vec::<u8>::new()))
                                }
                                DeltaBehavior::Failing => {
                                    Err(crate::contract::ExecutorError::other(
                                        crate::contract::ContractQueueFull,
                                    ))
                                }
                            };
                            ContractHandlerEvent::GetDeltaResponse { key, delta }
                        }
                        other => panic!("unexpected handler event: {other:?}"),
                    };
                    if ch_channel.send_to_sender(id, response).await.is_err() {
                        break;
                    }
                }
            });

            let guard: Box<dyn std::any::Any> =
                Box::new((handler, result_router_rx, task_monitor, wait_for_event));
            Harness {
                op_manager,
                notifications,
                key,
                our_summary,
                new_peer,
                old_peer,
                summary_queries,
                shed_summary_keys,
                _guard: guard,
            }
        }

        /// A hash-first-capable peer asking for our interests gets DIGESTS
        /// back; a peer whose version we don't know gets the full bytes.
        ///
        /// This is the backward-compatibility property stated as behaviour
        /// rather than as a predicate: the same node, the same contract, the
        /// same handler call — only the recorded peer version differs, and the
        /// old peer still receives a message it can decode.
        #[tokio::test]
        async fn interests_reply_is_digests_only_for_capable_peers() {
            let mut h = build_harness("hf-reply-form", 17000, vec![7u8; 64]).await;
            let hash = contract_hash(&h.key);

            let to_new = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests { hashes: vec![hash] },
            )
            .await;
            match to_new {
                Some(InterestMessage::SummaryDigests { entries, .. }) => {
                    assert_eq!(entries.len(), 1);
                    assert_eq!(entries[0].hash, hash);
                    assert_eq!(
                        entries[0].summary_digest,
                        Some(summary_digest(&h.our_summary)),
                        "the digest must be computed from our ACTUAL summary"
                    );
                }
                other => panic!("expected SummaryDigests for a capable peer, got {other:?}"),
            }

            let to_old = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::Interests { hashes: vec![hash] },
            )
            .await;
            match to_old {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    assert_eq!(entries.len(), 1);
                    assert_eq!(
                        entries[0].summary_bytes.as_deref(),
                        Some(h.our_summary.as_slice()),
                        "a peer with an unknown version must still receive the \
                         full summary bytes — it cannot decode SummaryDigests \
                         and would drop the connection"
                    );
                }
                other => panic!("expected full Summaries for a pre-floor peer, got {other:?}"),
            }

            assert!(
                h.drain_heals().is_empty(),
                "answering an Interests query must not emit any heal"
            );
        }

        /// The 98.1% case: the peer advertises a digest equal to ours.
        ///
        /// Asserts all three halves of "cheap AND correct":
        /// - no `SummaryRequest` goes back, so NO summary bytes cross the wire;
        /// - the peer-summary cache is seeded with the agreed bytes (#4952), so
        ///   the peer does not stay a full-state broadcast target;
        /// - no heal fires, because there is nothing to heal.
        #[tokio::test]
        async fn matching_digest_costs_no_bytes_and_still_seeds_the_summary_cache() {
            let mut h = build_harness("hf-agree", 17010, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);
            let pk = h.peer_key_of(h.new_peer);

            assert!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&h.key, &pk)
                    .is_none(),
                "precondition: we hold no cached summary for this peer"
            );

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    emitter: crate::message::SummariesEmitter::Other,
                    entries: vec![SummaryDigestEntry {
                        hash,
                        summary_digest: Some(summary_digest(&h.our_summary)),
                    }],
                },
            )
            .await;

            assert!(
                reply.is_none(),
                "a digest that matches must produce NO follow-up message — not \
                 one summary byte on the wire. Got {reply:?}"
            );
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&h.key, &pk)
                    .as_deref()
                    .map(|s| s.to_vec()),
                Some(h.our_summary.clone()),
                "the agreed summary must still be cached for the peer (#4952): \
                 the digest PROVED these are the bytes it holds, so skipping \
                 the seeding would leave it a full-state broadcast target"
            );
            assert!(
                h.drain_heals().is_empty(),
                "two peers that agree must not trigger a state push"
            );
        }

        /// A digest we cannot match must ask for the bytes — and the answer to
        /// that request must be the FULL-BYTES `Summaries`, whose untouched
        /// handler then emits the targeted heal.
        ///
        /// This is the "PRESERVE THE HEAL" property end to end: the digest
        /// exchange defers the decision rather than making it, so divergence
        /// still reaches exactly the same `SyncStateToPeer` it reaches today,
        /// one round trip later.
        #[tokio::test]
        async fn mismatching_digest_requests_bytes_and_the_heal_still_fires() {
            let mut h = build_harness("hf-mismatch", 17020, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);

            // Leg 1: peer advertises a digest of DIFFERENT state.
            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    emitter: crate::message::SummariesEmitter::Other,
                    entries: vec![SummaryDigestEntry {
                        hash,
                        summary_digest: Some(summary_digest(b"some other state")),
                    }],
                },
            )
            .await;
            match &reply {
                Some(InterestMessage::SummaryRequest { hashes }) => {
                    assert_eq!(hashes, &vec![hash]);
                }
                other => panic!("a mismatching digest must request bytes, got {other:?}"),
            }
            assert!(
                h.drain_heals().is_empty(),
                "the digest leg must not heal on its own — it has not yet seen \
                 the peer's summary, so any heal here would be guesswork"
            );

            // Leg 2: the peer answers our request. It must answer with real
            // bytes, never with more digests (that would loop).
            let their_summary = vec![6u8; 128];
            let answer = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryRequest { hashes: vec![hash] },
            )
            .await;
            match &answer {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    assert_eq!(
                        entries[0].summary_bytes.as_deref(),
                        Some(h.our_summary.as_slice()),
                        "a SummaryRequest must be answered with the real bytes"
                    );
                }
                other => panic!(
                    "a SummaryRequest must be answered with full-bytes Summaries \
                     (answering with digests would loop), got {other:?}"
                ),
            }

            // Leg 3: the peer's bytes arrive here, through the ORIGINAL
            // handler. The heal fires exactly as it does on today's main.
            let follow_up = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Summaries {
                    emitter: crate::message::SummariesEmitter::Other,
                    entries: vec![SummaryEntry {
                        hash,
                        summary_bytes: Some(their_summary.clone()),
                    }],
                },
            )
            .await;
            assert!(follow_up.is_none(), "Summaries never replies");
            assert_eq!(
                h.drain_heals(),
                vec![(h.key, h.new_peer)],
                "once the bytes arrive, the targeted SyncStateToPeer heal MUST \
                 fire — hash-first defers the heal by one round trip, it does \
                 not remove it"
            );
            let pk = h.peer_key_of(h.new_peer);
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&h.key, &pk)
                    .as_deref()
                    .map(|s| s.to_vec()),
                Some(their_summary),
                "their real summary must be cached once received"
            );
        }

        /// A message whose hash list is over the per-message limit changes
        /// nothing and gets no reply, although it names a contract we share;
        /// a list over the digest-cache cap but within the limit is handled
        /// in full, since its sender is a legitimate peer.
        #[tokio::test]
        async fn interest_messages_over_the_hash_limit_are_dropped_whole() {
            use crate::ring::interest::{
                MAX_CACHED_INTEREST_HASHES_PER_PEER, MAX_INTEREST_HASHES_PER_MESSAGE,
            };
            let h = build_harness("hf-hash-limit", 17950, vec![9u8; 64]).await;
            let hash = contract_hash(&h.key);
            let pk = h.peer_key_of(h.new_peer);
            let im = &h.op_manager.interest_manager;
            // `len` hashes of contracts we do not have, `ours` among them.
            let list = |len: usize, ours: Option<u32>| {
                let mut hashes: Vec<u32> = (0..).filter(|x| *x != hash).take(len).collect();
                if let Some(ours) = ours {
                    hashes[len / 2] = ours;
                }
                hashes
            };
            let receive =
                |message| receive_interest_sync_message(&h.op_manager, h.new_peer, message);
            let too_long = MAX_INTEREST_HASHES_PER_MESSAGE + 1;
            let long = MAX_CACHED_INTEREST_HASHES_PER_PEER + 1;

            for message in [
                InterestMessage::Interests {
                    hashes: list(too_long, Some(hash)),
                },
                InterestMessage::ChangeInterests {
                    added: list(too_long, Some(hash)),
                    removed: vec![],
                },
            ] {
                assert!(receive(message).await.is_none());
                assert!(
                    im.get_peer_interest(&h.key, &pk).is_none(),
                    "not registered"
                );
            }

            let reply = receive(InterestMessage::Interests {
                hashes: list(long, Some(hash)),
            })
            .await;
            assert!(
                matches!(reply, Some(InterestMessage::SummaryDigests { ref entries, .. }) if entries.len() == 1 && entries[0].hash == hash),
                "got {reply:?}"
            );
            assert!(im.get_peer_interest(&h.key, &pk).is_some());

            for message in [
                InterestMessage::Interests {
                    hashes: list(too_long, None),
                },
                InterestMessage::ChangeInterests {
                    added: vec![],
                    removed: list(too_long, Some(hash)),
                },
            ] {
                assert!(receive(message).await.is_none());
                assert!(im.get_peer_interest(&h.key, &pk).is_some(), "not removed");
            }

            receive(InterestMessage::ChangeInterests {
                added: vec![],
                removed: list(long, Some(hash)),
            })
            .await;
            assert!(im.get_peer_interest(&h.key, &pk).is_none(), "removed");
        }

        /// Beyond the burst, repeated `Interests` from one address are not
        /// handled: no reply and no summarize calls.
        #[tokio::test]
        async fn repeated_interests_stop_costing_summaries_after_the_burst() {
            let h = build_harness("hf-interests-burst", 17955, vec![9u8; 64]).await;
            let hash = contract_hash(&h.key);
            let mut replies = 0;
            for _ in 0..20 {
                let message = InterestMessage::Interests { hashes: vec![hash] };
                if receive_interest_sync_message(&h.op_manager, h.new_peer, message)
                    .await
                    .is_some()
                {
                    replies += 1;
                }
            }
            assert_eq!(replies, crate::ring::interest::INTERESTS_BURST);
        }

        /// Repeated `ChangeInterests` for one contract get summaries up to the
        /// allowance, and the interest is recorded every time.
        #[tokio::test]
        async fn repeated_change_interests_stop_costing_summaries_after_the_burst() {
            use crate::ring::interest::{CHANGE_SUMMARIES_BURST, CHANGE_SUMMARIES_REFILL_INTERVAL};
            let h = build_harness("hf-change-burst", 17960, vec![9u8; 64]).await;
            let hash = contract_hash(&h.key);
            let pk = h.peer_key_of(h.new_peer);
            let sent = CHANGE_SUMMARIES_BURST * 2;
            let start = tokio::time::Instant::now();
            let mut summaries = 0;
            for _ in 0..sent {
                let message = InterestMessage::ChangeInterests {
                    added: vec![hash],
                    removed: vec![hash],
                };
                match receive_interest_sync_message(&h.op_manager, h.new_peer, message).await {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        summaries += entries.len() as u128
                    }
                    Some(InterestMessage::SummaryDigests { entries, .. }) => {
                        summaries += entries.len() as u128
                    }
                    Some(other) => panic!("unexpected reply {other:?}"),
                    None => {}
                }
                assert!(
                    h.op_manager
                        .interest_manager
                        .get_peer_interest(&h.key, &pk)
                        .is_some(),
                    "interest is recorded whether or not a summary is sent"
                );
            }
            // The clock is real here, so allow for what it earned meanwhile.
            let earned =
                start.elapsed().as_millis() / CHANGE_SUMMARIES_REFILL_INTERVAL.as_millis() + 1;
            let burst = u128::from(CHANGE_SUMMARIES_BURST);
            assert!(summaries >= burst, "{summaries}");
            assert!(
                summaries <= burst + earned,
                "{summaries} > {burst} + {earned}"
            );
        }

        /// One `ChangeInterests` naming many contracts after the allowance is
        /// used up: the summaries are left out, but every interest is recorded,
        /// not only those before the first summary left out.
        #[tokio::test]
        async fn change_interests_records_every_interest_after_the_allowance_is_used_up() {
            use crate::ring::interest::CHANGE_SUMMARIES_REFILL_INTERVAL;
            let h = build_harness("hf-change-many", 17965, vec![9u8; 64]).await;
            let keys = host_many(&h, 20);
            let added = distinct_hashes(&keys);
            let pk = h.peer_key_of(h.new_peer);
            let interests = &h.op_manager.interest_manager;
            // The clock is real here, so allow for what it earns meanwhile.
            let start = tokio::time::Instant::now();
            while interests.take_change_summary_token(&pk) {}
            let message = InterestMessage::ChangeInterests {
                added,
                removed: Vec::new(),
            };
            let sent = match receive_interest_sync_message(&h.op_manager, h.new_peer, message).await
            {
                Some(InterestMessage::Summaries { entries, .. }) => entries.len(),
                Some(InterestMessage::SummaryDigests { entries, .. }) => entries.len(),
                Some(other) => panic!("unexpected reply {other:?}"),
                None => 0,
            };
            let earned =
                start.elapsed().as_millis() / CHANGE_SUMMARIES_REFILL_INTERVAL.as_millis() + 1;
            assert!(sent as u128 <= earned, "{sent} > {earned}");
            for key in &keys {
                assert!(
                    interests.get_peer_interest(key, &pk).is_some(),
                    "interest in {key} was not recorded"
                );
            }
        }

        /// End-to-end #5157 digest-first `Interests` exchange:
        /// 1. Cold `InterestsDigest` triggers `InterestsRequest`, and immediate repeats are
        ///    per-peer rate-limited (`None`).
        /// 2. Full `Interests` seeds the receiver's cached hash view and replies normally.
        /// 3. Subsequent matching `InterestsDigest` produces the same summary reply without
        ///    resending the full hash list.
        /// 4. `ChangeInterests` (add, remove, and overlapping add+remove) updates the cached
        ///    digest so the old digest misses and the updated digest matches.
        /// 5. Mismatched `InterestsDigest` (digest or count) falls back to `InterestsRequest`.
        /// 6. `InterestsRequest` replies with full `Interests`, rate-limits immediate repeats,
        ///    and both `InterestsDigest` and `InterestsRequest` ignore unknown peers.
        #[tokio::test]
        async fn interests_digest_exchange_and_request_rate_limit_end_to_end() {
            let h = build_harness("hf-interests-digest", 17025, vec![9u8; 64]).await;
            let hash = contract_hash(&h.key);
            let pk = h.peer_key_of(h.new_peer);
            let (digest, count) = crate::ring::interest::interest_hashes_digest(&[hash]);

            // 1. Cold cache: InterestsDigest requests full Interests, and immediate
            //    repeat is throttled by the per-peer InterestsDigest rate limit.
            let cold_reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::InterestsDigest { digest, count },
            )
            .await;
            assert!(
                matches!(cold_reply, Some(InterestMessage::InterestsRequest)),
                "cold InterestsDigest must request full Interests, got {cold_reply:?}"
            );
            let digest_throttled = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::InterestsDigest { digest, count },
            )
            .await;
            assert!(
                digest_throttled.is_none(),
                "immediate repeat InterestsDigest must be rate-limited, got {digest_throttled:?}"
            );

            // Reset digest throttle via evict helper (simulating next heartbeat window).
            h.op_manager
                .interest_manager
                .evict_peer_interest_hash_cache(&pk);

            // 2. Full Interests seeds the cache and returns SummaryDigests.
            let seeded = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests { hashes: vec![hash] },
            )
            .await;
            assert!(
                matches!(seeded, Some(InterestMessage::SummaryDigests { ref entries, .. }) if entries.len() == 1 && entries[0].hash == hash),
                "full Interests must return SummaryDigests for capable peer, got {seeded:?}"
            );

            // Seed a cached summary on `h.key` AND a stale peer interest on an
            // unrelated contract to verify `PeerHashesInput::Cached` preserves
            // live cached summaries while removing stale entries.
            let stale_key = ContractKey::from_id_and_code(
                ContractInstanceId::new([0xEEu8; 32]),
                CodeHash::new([0xDDu8; 32]),
            );
            h.op_manager.interest_manager.register_peer_interest_from(
                &stale_key,
                pk.clone(),
                None,
                false,
                crate::ring::interest::InterestRegistrationSource::Interests,
            );
            let live_summary = freenet_stdlib::prelude::StateSummary::from(vec![42u8; 16]);
            h.op_manager.interest_manager.upsert_peer_summary_bounded(
                &h.key,
                &pk,
                live_summary.clone(),
                crate::ring::interest::SummaryPopulationSource::InterestSummary,
                None,
            );

            // 3. Matching InterestsDigest produces the same SummaryDigests reply,
            //    removes the stale interest, and preserves the live cached summary.
            let matched = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::InterestsDigest { digest, count },
            )
            .await;
            match matched {
                Some(InterestMessage::SummaryDigests { entries, .. }) => {
                    assert_eq!(entries.len(), 1);
                    assert_eq!(entries[0].hash, hash);
                    assert_eq!(
                        entries[0].summary_digest,
                        Some(summary_digest(&h.our_summary))
                    );
                }
                other => {
                    panic!("matching InterestsDigest must return SummaryDigests, got {other:?}")
                }
            }
            assert!(
                h.op_manager
                    .interest_manager
                    .get_peer_interest(&stale_key, &pk)
                    .is_none(),
                "InterestsDigest full-replace must remove stale peer interest absent from view"
            );
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&h.key, &pk)
                    .as_deref()
                    .map(|s| s.to_vec()),
                Some(live_summary.as_ref().to_vec()),
                "InterestsDigest refresh must preserve existing cached summary for live contract"
            );

            // 4. ChangeInterests (adding a second contract + keeping `hash` via
            //    overlapping added/removed) updates the cached digest in sync.
            let extra_keys = host_many(&h, 1);
            let hash2 = contract_hash(&extra_keys[0]);
            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::ChangeInterests {
                    added: vec![hash, hash2],
                    removed: vec![hash],
                },
            )
            .await;
            let (new_digest, new_count) =
                crate::ring::interest::interest_hashes_digest(&[hash, hash2]);
            assert!(
                h.op_manager
                    .interest_manager
                    .matching_peer_interest_hashes(&pk, digest, count)
                    .is_none(),
                "old digest must no longer match after ChangeInterests"
            );
            assert!(
                h.op_manager
                    .interest_manager
                    .matching_peer_interest_hashes(&pk, new_digest, new_count)
                    .is_some(),
                "updated digest must match after ChangeInterests (added-wins)"
            );

            // Exercise mismatching digest and mismatching count through the handler.
            let old_pk = h.peer_key_of(h.old_peer);
            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::Interests { hashes: vec![hash] },
            )
            .await;
            let bad_digest = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::InterestsDigest {
                    digest: digest ^ 1,
                    count,
                },
            )
            .await;
            assert!(
                matches!(bad_digest, Some(InterestMessage::InterestsRequest)),
                "mismatched digest must request full Interests, got {bad_digest:?}"
            );
            h.op_manager
                .interest_manager
                .evict_peer_interest_hash_cache(&old_pk);
            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::Interests { hashes: vec![hash] },
            )
            .await;
            let bad_count = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::InterestsDigest {
                    digest,
                    count: count + 1,
                },
            )
            .await;
            assert!(
                matches!(bad_count, Some(InterestMessage::InterestsRequest)),
                "mismatched count must request full Interests, got {bad_count:?}"
            );

            // 5. InterestsRequest returns full Interests once, then rate-limits repeats.
            let req_reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::InterestsRequest,
            )
            .await;
            match req_reply {
                Some(InterestMessage::Interests { hashes }) => {
                    assert!(
                        hashes.contains(&hash),
                        "InterestsRequest reply must include locally hosted contract hash"
                    );
                }
                other => panic!("InterestsRequest must reply with full Interests, got {other:?}"),
            }
            let throttled = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::InterestsRequest,
            )
            .await;
            assert!(
                throttled.is_none(),
                "immediate repeat InterestsRequest must be rate-limited, got {throttled:?}"
            );

            // 6. Unknown peer address must be ignored by BOTH InterestsDigest
            //    and InterestsRequest.
            let unknown_addr: SocketAddr = "127.0.0.1:19999".parse().unwrap();
            let unknown_digest_reply = handle_interest_sync_message(
                &h.op_manager,
                unknown_addr,
                InterestMessage::InterestsDigest { digest, count },
            )
            .await;
            assert!(
                unknown_digest_reply.is_none(),
                "InterestsDigest from unknown peer must be ignored, got {unknown_digest_reply:?}"
            );
            let unknown_reply = handle_interest_sync_message(
                &h.op_manager,
                unknown_addr,
                InterestMessage::InterestsRequest,
            )
            .await;
            assert!(
                unknown_reply.is_none(),
                "InterestsRequest from unknown peer must be ignored, got {unknown_reply:?}"
            );
        }

        /// Regression test for #5212: when `Priority::Background` summarize is
        /// shed or fails for a contract we genuinely hold, all reply producers
        /// (`Interests`, `InterestsDigest`, `SummaryRequest`, `ChangeInterests`)
        /// MUST omit that contract rather than shipping `None`, so the receiver
        /// keeps its existing cached summary instead of clearing it via
        /// `ClearedByNoneReport`. Truthful `NotHeld` contracts (gate declined)
        /// still emit `None` without touching the contract handler.
        #[tokio::test]
        async fn shed_summarize_is_omitted_and_preserves_receiver_cached_summary_5212() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-shed-5212", 17028, vec![11u8; 64]).await;
            let k1 = h.key;
            let extra = host_many(&h, 1);
            let k2 = extra[0];
            let hash1 = contract_hash(&k1);
            let hash2 = contract_hash(&k2);

            // A third contract with local interest (phantom interest, not
            // hosted in the ring and not in use): `should_summarize_or_broadcast`
            // is false -> truthful None, while `has_local_interest` is true so
            // the receiver processes the `None` report in Step 6.
            let unhosted_key = ContractKey::from_id_and_code(
                ContractInstanceId::new([0x77u8; 32]),
                CodeHash::new([0x88u8; 32]),
            );
            let unhosted_hash = contract_hash(&unhosted_key);
            let new_pk = h.peer_key_of(h.new_peer);
            h.op_manager
                .interest_manager
                .register_local_hosting(&unhosted_key);

            // Shed summarize ONLY for k1; k2 succeeds.
            h.shed_summary_keys.lock().insert(k1);

            // 1. Interests (digest-capable peer) with ONLY the shed contract -> None.
            let only_shed = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests {
                    hashes: vec![hash1],
                },
            )
            .await;
            assert!(
                only_shed.is_none(),
                "Interests reply for a solely shed contract must be omitted (None), got {only_shed:?}"
            );

            // 2. Interests (digest-capable peer) with [k1 (shed), k2 (ok), unhosted (NotHeld)]:
            //    k1 is omitted, k2 has Some(digest), unhosted has None without
            //    hitting the contract handler.
            let before_queries = h.summary_queries.load(Ordering::Relaxed);
            let digest_reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests {
                    hashes: vec![hash1, hash2, unhosted_hash],
                },
            )
            .await;
            let step2_queries = h.summary_queries.load(Ordering::Relaxed) - before_queries;
            assert_eq!(
                step2_queries, 2,
                "k1 and k2 must each issue one GetSummaryQuery while unhosted NotHeld must issue 0"
            );
            match &digest_reply {
                Some(InterestMessage::SummaryDigests { entries, .. }) => {
                    assert_eq!(
                        entries.len(),
                        2,
                        "expected only k2 and unhosted_key (k1 omitted), got {entries:?}"
                    );
                    assert!(
                        entries.iter().all(|e| e.hash != hash1),
                        "shed contract k1 must be omitted from SummaryDigests, got {entries:?}"
                    );
                    assert!(
                        entries
                            .iter()
                            .any(|e| e.hash == hash2 && e.summary_digest.is_some()),
                        "healthy contract k2 must keep its digest, got {entries:?}"
                    );
                    assert!(
                        entries
                            .iter()
                            .any(|e| e.hash == unhosted_hash && e.summary_digest.is_none()),
                        "genuinely unhosted contract must still report truthful None, got {entries:?}"
                    );
                }
                other => panic!("expected SummaryDigests reply, got {other:?}"),
            }

            // 3. Interests (legacy full-bytes peer) with [k1 (shed), k2 (ok)]:
            //    k1 is omitted, k2 carries full bytes.
            let full_reply = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::Interests {
                    hashes: vec![hash1, hash2],
                },
            )
            .await;
            match &full_reply {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    assert_eq!(entries.len(), 1, "shed k1 must be omitted: {entries:?}");
                    assert_eq!(entries[0].hash, hash2);
                    assert_eq!(
                        entries[0].summary_bytes.as_deref(),
                        Some(h.our_summary.as_slice())
                    );
                }
                other => panic!("expected full Summaries with only k2, got {other:?}"),
            }

            // 4. SummaryRequest for solely-shed [k1] -> None; for [k1, k2, unhosted] ->
            //    omits k1, carries full bytes for k2, and reports truthful None for unhosted.
            let req_only_shed = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryRequest {
                    hashes: vec![hash1],
                },
            )
            .await;
            assert!(
                req_only_shed.is_none(),
                "SummaryRequest for a solely shed contract must return None, got {req_only_shed:?}"
            );
            let req_reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryRequest {
                    hashes: vec![hash1, hash2, unhosted_hash],
                },
            )
            .await;
            match &req_reply {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    assert_eq!(
                        entries.len(),
                        2,
                        "SummaryRequest must omit shed k1 and keep k2 + unhosted: {entries:?}"
                    );
                    assert!(
                        entries.iter().all(|e| e.hash != hash1),
                        "SummaryRequest must omit shed k1: {entries:?}"
                    );
                    assert!(
                        entries.iter().any(|e| e.hash == hash2
                            && e.summary_bytes.as_deref() == Some(h.our_summary.as_slice())),
                        "SummaryRequest must return full bytes for k2: {entries:?}"
                    );
                    assert!(
                        entries
                            .iter()
                            .any(|e| e.hash == unhosted_hash && e.summary_bytes.is_none()),
                        "SummaryRequest must preserve truthful None for NotHeld unhosted_key: {entries:?}"
                    );
                }
                other => {
                    panic!("expected SummaryRequest reply with k2 and unhosted, got {other:?}")
                }
            }

            // 5. ChangeInterests for solely-shed [k1] -> None; for [k1, k2, unhosted] ->
            //    omits k1, carries digest for k2, and reports truthful None for unhosted.
            let change_only_shed = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::ChangeInterests {
                    added: vec![hash1],
                    removed: vec![],
                },
            )
            .await;
            assert!(
                change_only_shed.is_none(),
                "ChangeInterests for a solely shed contract must return None, got {change_only_shed:?}"
            );
            let change_reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::ChangeInterests {
                    added: vec![hash1, hash2, unhosted_hash],
                    removed: vec![],
                },
            )
            .await;
            match &change_reply {
                Some(InterestMessage::SummaryDigests { entries, .. }) => {
                    assert_eq!(
                        entries.len(),
                        2,
                        "ChangeInterests must omit shed k1 and keep k2 + unhosted: {entries:?}"
                    );
                    assert!(
                        entries.iter().all(|e| e.hash != hash1),
                        "ChangeInterests must omit shed k1: {entries:?}"
                    );
                    assert!(
                        entries
                            .iter()
                            .any(|e| e.hash == hash2 && e.summary_digest.is_some()),
                        "ChangeInterests must keep digest for k2: {entries:?}"
                    );
                    assert!(
                        entries
                            .iter()
                            .any(|e| e.hash == unhosted_hash && e.summary_digest.is_none()),
                        "ChangeInterests must preserve truthful None for NotHeld unhosted_key: {entries:?}"
                    );
                }
                other => {
                    panic!("expected ChangeInterests reply with k2 and unhosted, got {other:?}")
                }
            }

            // 6. End-to-end receiver check: seed cached summaries for BOTH k1
            //    (omitted because shed) and unhosted_key (truthful None). Feed
            //    the digest reply and full reply into the receiver; verify k1
            //    survives intact while unhosted_key IS cleared by its truthful
            //    None report (positive control).
            let good_summary = freenet_stdlib::prelude::StateSummary::from(vec![0xABu8; 32]);
            h.op_manager.interest_manager.upsert_peer_summary_bounded(
                &k1,
                &new_pk,
                good_summary.clone(),
                crate::ring::interest::SummaryPopulationSource::InterestSummary,
                None,
            );
            h.op_manager.interest_manager.upsert_peer_summary_bounded(
                &unhosted_key,
                &new_pk,
                good_summary.clone(),
                crate::ring::interest::SummaryPopulationSource::InterestSummary,
                None,
            );
            let _ = handle_interest_sync_message(&h.op_manager, h.new_peer, digest_reply.unwrap())
                .await;
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&k1, &new_pk)
                    .as_deref()
                    .map(|s| s.to_vec()),
                Some(good_summary.as_ref().to_vec()),
                "receiver's cached summary for k1 must survive a shed SummaryDigests reply"
            );
            assert!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&unhosted_key, &new_pk)
                    .is_none(),
                "positive control: receiver must still clear a truthful NotHeld None report"
            );
            let _ =
                handle_interest_sync_message(&h.op_manager, h.new_peer, full_reply.unwrap()).await;
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&k1, &new_pk)
                    .as_deref()
                    .map(|s| s.to_vec()),
                Some(good_summary.as_ref().to_vec()),
                "receiver's cached summary for k1 must survive a shed full Summaries reply"
            );

            // 7. Matched InterestsDigest with [k1 (shed), k2 (ok)] also omits k1.
            let (d12, c12) = crate::ring::interest::interest_hashes_digest(&[hash1, hash2]);
            h.op_manager
                .interest_manager
                .evict_peer_interest_hash_cache(&new_pk);
            h.op_manager
                .interest_manager
                .record_peer_interest_hashes(&new_pk, &[hash1, hash2]);
            let digest_hb_reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::InterestsDigest {
                    digest: d12,
                    count: c12,
                },
            )
            .await;
            match &digest_hb_reply {
                Some(InterestMessage::SummaryDigests { entries, .. }) => {
                    assert_eq!(
                        entries.len(),
                        1,
                        "InterestsDigest must omit shed k1: {entries:?}"
                    );
                    assert_eq!(entries[0].hash, hash2);
                    assert!(
                        entries[0].summary_digest.is_some(),
                        "InterestsDigest must carry k2's digest: {entries:?}"
                    );
                }
                other => panic!("expected SummaryDigests from InterestsDigest, got {other:?}"),
            }
        }

        /// Mutation-killing coverage for #5212 budget charging and cursor
        /// advancement in `handle_peer_interests_hashes`:
        /// - Case A (mixed shed + healthy >64): shedding 20 of the first 64
        ///   contracts still charges 64 summarize calls (kills deleting
        ///   `summarized += 1`), emits 44 entries, records 0 cursor rejections,
        ///   and resumes round 2 at index 64 (kills passing `entries.len()`
        ///   instead of `covered` to `record_summary_cursor`).
        /// - Case B (all-64-shed window + 16 healthy): round 1 returns `None`
        ///   yet still advances the cursor across all 64 shed positions with 0
        ///   rejections so round 2 emits the remaining 16 healthy contracts
        ///   without stalling.
        /// - Case C (`FullBytes` legacy fallback with leading shed contracts
        ///   before an oversized healthy summary): the first healthy oversized
        ///   summary still goes out and the rotation cursor advances cleanly
        ///   with 0 rejections.
        #[tokio::test]
        async fn shed_summarize_charges_budget_and_advances_rotation_cursor_5212() {
            use std::sync::atomic::Ordering;

            // Case A: 80 hosted contracts, shed sorted[0..20].
            {
                let h = build_harness("hf-shed-cursor-a", 17032, vec![13u8; 64]).await;
                let keys = host_many(&h, 80);
                let hashes = distinct_hashes(&keys);
                let mut sorted = keys.clone();
                sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));

                {
                    let mut shed = h.shed_summary_keys.lock();
                    for k in &sorted[0..20] {
                        shed.insert(*k);
                    }
                }
                let pk = h.peer_key_of(h.new_peer);
                h.op_manager
                    .interest_manager
                    .seed_summary_cursor_at_origin(&pk, &sorted, 0);

                let before = h.summary_queries.load(Ordering::Relaxed);
                let round1 = handle_interest_sync_message(
                    &h.op_manager,
                    h.new_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                let round1_queries = h.summary_queries.load(Ordering::Relaxed) - before;
                assert_eq!(
                    round1_queries, 64,
                    "shed contracts must still charge the 64-call summarize budget"
                );
                let round1_hashes = digest_hashes(round1);
                let expected_r1: Vec<u32> = sorted[20..64].iter().map(contract_hash).collect();
                assert_eq!(
                    round1_hashes, expected_r1,
                    "round 1 must omit sorted[0..20] and emit sorted[20..64]"
                );
                assert_eq!(
                    h.op_manager.interest_manager.summary_cursor_rejections(),
                    0,
                    "cursor record with covered=64 must not be rejected"
                );

                let before_r2 = h.summary_queries.load(Ordering::Relaxed);
                let round2 = handle_interest_sync_message(
                    &h.op_manager,
                    h.new_peer,
                    InterestMessage::Interests { hashes },
                )
                .await;
                let round2_queries = h.summary_queries.load(Ordering::Relaxed) - before_r2;
                assert_eq!(
                    round2_queries, 64,
                    "round 2 must again bound summarize queries at 64 across the wrap"
                );
                let round2_hashes = digest_hashes(round2);
                // Round 2 starts at index 64 (16 healthy), wraps through
                // sorted[0..20] (20 shed, omitted), and emits sorted[20..48]
                // (28 healthy) before hitting the 64-call budget.
                let expected_r2: Vec<u32> = sorted[64..80]
                    .iter()
                    .chain(sorted[20..48].iter())
                    .map(contract_hash)
                    .collect();
                assert_eq!(
                    round2_hashes, expected_r2,
                    "round 2 must resume at index 64 (sorted[64..80]), skip shed sorted[0..20], and emit sorted[20..48]"
                );
                assert_eq!(
                    h.op_manager.interest_manager.summary_cursor_rejections(),
                    0,
                    "round 2 cursor record must not be rejected"
                );
            }

            // Case B: 80 hosted contracts, shed sorted[0..64] (entire first window).
            {
                let h = build_harness("hf-shed-cursor-b", 17036, vec![14u8; 64]).await;
                let keys = host_many(&h, 80);
                let hashes = distinct_hashes(&keys);
                let mut sorted = keys.clone();
                sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));

                {
                    let mut shed = h.shed_summary_keys.lock();
                    for k in &sorted[0..64] {
                        shed.insert(*k);
                    }
                }
                let pk = h.peer_key_of(h.new_peer);
                h.op_manager
                    .interest_manager
                    .seed_summary_cursor_at_origin(&pk, &sorted, 0);

                let before = h.summary_queries.load(Ordering::Relaxed);
                let round1 = handle_interest_sync_message(
                    &h.op_manager,
                    h.new_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                let round1_queries = h.summary_queries.load(Ordering::Relaxed) - before;
                assert!(
                    round1.is_none(),
                    "all-shed first window must suppress reply (None), got {round1:?}"
                );
                assert_eq!(
                    round1_queries, 64,
                    "all-shed first window must still bound summarize queries at 64"
                );
                assert_eq!(
                    h.op_manager.interest_manager.summary_cursor_rejections(),
                    0,
                    "all-shed window must still advance cursor without rejection"
                );

                let round2 = handle_interest_sync_message(
                    &h.op_manager,
                    h.new_peer,
                    InterestMessage::Interests { hashes },
                )
                .await;
                let round2_hashes = digest_hashes(round2);
                let expected_r2: Vec<u32> = sorted[64..80].iter().map(contract_hash).collect();
                assert_eq!(
                    round2_hashes, expected_r2,
                    "round 2 after an all-shed window must advance to sorted[64..80]"
                );
                assert_eq!(
                    h.op_manager.interest_manager.summary_cursor_rejections(),
                    0,
                    "round 2 cursor record must not be rejected"
                );
            }

            // Case C: FullBytes legacy fallback with leading shed contracts
            // before an oversized (> 9 KiB) healthy summary.
            {
                let h = build_harness("hf-shed-cursor-c", 17040, vec![15u8; 20_000]).await;
                assert!(
                    h.our_summary.len() > MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY,
                    "premise: summary must exceed the full-bytes reply budget"
                );
                let keys = host_many(&h, 8);
                let hashes = distinct_hashes(&keys);
                let mut sorted = keys.clone();
                sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));

                {
                    let mut shed = h.shed_summary_keys.lock();
                    for k in &sorted[0..3] {
                        shed.insert(*k);
                    }
                }
                let pk = h.peer_key_of(h.old_peer);
                h.op_manager
                    .interest_manager
                    .seed_summary_cursor_at_origin(&pk, &sorted, 0);

                let round1 = handle_interest_sync_message(
                    &h.op_manager,
                    h.old_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                match round1 {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        assert_eq!(
                            entries.len(),
                            1,
                            "round 1 must omit sorted[0..3] and send the first oversized healthy entry sorted[3]"
                        );
                        assert_eq!(entries[0].hash, contract_hash(&sorted[3]));
                    }
                    other => panic!("round 1: expected full Summaries, got {other:?}"),
                }
                assert_eq!(
                    h.op_manager.interest_manager.summary_cursor_rejections(),
                    0,
                    "round 1 legacy fallback cursor record must not be rejected"
                );

                let round2 = handle_interest_sync_message(
                    &h.op_manager,
                    h.old_peer,
                    InterestMessage::Interests { hashes },
                )
                .await;
                match round2 {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        assert_eq!(
                            entries.len(),
                            1,
                            "round 2 must advance past sorted[3] to sorted[4]"
                        );
                        assert_eq!(entries[0].hash, contract_hash(&sorted[4]));
                    }
                    other => panic!("round 2: expected full Summaries, got {other:?}"),
                }
                assert_eq!(
                    h.op_manager.interest_manager.summary_cursor_rejections(),
                    0,
                    "round 2 legacy fallback cursor record must not be rejected"
                );
            }
        }

        // ===== #5155: bounded, rotating full-bytes summary fallback =====

        /// Host `n` additional contracts, all summarizable by the harness's
        /// stand-in handler, and return them in advertisement order.
        fn host_many(h: &Harness, n: u32) -> Vec<ContractKey> {
            let mut keys = Vec::with_capacity(n as usize);
            for i in 0..n {
                let mut id = [0u8; 32];
                id[0..4].copy_from_slice(&i.to_le_bytes());
                id[4] = 0x5A;
                let mut code = [0u8; 32];
                code[0..4].copy_from_slice(&i.to_le_bytes());
                code[4] = 0xC0;
                let key =
                    ContractKey::from_id_and_code(ContractInstanceId::new(id), CodeHash::new(code));
                let _ = h.op_manager.ring.host_contract(
                    key,
                    128,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::Other,
                );
                h.op_manager.interest_manager.register_local_hosting(&key);
                keys.push(key);
            }
            keys
        }

        /// Advertised hashes for `keys`, asserting they are pairwise distinct
        /// so entry counts can be compared against contract counts.
        fn distinct_hashes(keys: &[ContractKey]) -> Vec<u32> {
            let hashes: Vec<u32> = keys.iter().map(contract_hash).collect();
            assert_eq!(
                hashes.iter().copied().collect::<HashSet<u32>>().len(),
                hashes.len(),
                "premise: the fixture's contract hashes must not collide, or \
                 entry counts stop being comparable to contract counts"
            );
            hashes
        }

        fn summary_bytes_of(entries: &[SummaryEntry]) -> usize {
            entries
                .iter()
                .filter_map(|e| e.summary_bytes.as_ref())
                .map(|b| b.len())
                .sum()
        }

        /// The fallback reply is bounded at the widest shared set observed in
        /// the field (2,448 contracts), not merely at the fleet average.
        ///
        /// This is the whole point of #5155: `get_matching_contracts` returned
        /// one full summary per shared contract with no send-side cap, and the
        /// largest single message seen in production was 1.26 MB. The bound has
        /// to hold at the tail, because the tail is where the bytes are.
        #[tokio::test]
        async fn fallback_reply_is_bounded_at_the_widest_observed_shared_set() {
            let h = build_harness("hf-bound-wide", 17100, vec![7u8; 64]).await;
            let keys = host_many(&h, 2448);
            let hashes = distinct_hashes(&keys);

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::Interests {
                    hashes: hashes.clone(),
                },
            )
            .await;

            match reply {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    assert!(
                        !entries.is_empty(),
                        "the reply must still carry something — a bound that \
                         sends nothing is not a bound, it is a silent outage"
                    );
                    // ABSOLUTE literals, deliberately not the constants. An
                    // assertion written against the constant that produced the
                    // value moves with any regression to it and can never fail:
                    // raising the cap to 100k would leave `entries.len() <=
                    // MAX_FALLBACK_SUMMARIES_PER_REPLY` true and this test
                    // green while the field message went back to megabytes.
                    assert!(
                        entries.len() <= 64,
                        "fallback reply carried {} entries against {} shared \
                         contracts; the intended cap is 64",
                        entries.len(),
                        hashes.len()
                    );
                    // The byte bound is `budget + one entry` by construction:
                    // the budget is checked before each entry and never blocks
                    // the first. See `MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY`.
                    let bytes = summary_bytes_of(&entries);
                    assert!(
                        bytes <= 9 * 1024 + h.our_summary.len(),
                        "fallback reply carried {bytes} summary bytes, over the \
                         intended 9 KiB budget plus one entry"
                    );
                    // Pin which limit is doing the work in THIS fixture, so a
                    // regression to either one is caught rather than masked by
                    // the other. 64-byte summaries: 64 entries is 4 KB, well
                    // under the byte budget, so the entry cap must bind exactly.
                    assert_eq!(
                        entries.len(),
                        64,
                        "premise: with 64-byte summaries the ENTRY cap should be \
                         the binding constraint at 2,448 shared contracts"
                    );
                }
                other => panic!("a version-unknown peer must get full bytes, got {other:?}"),
            }
        }

        /// The entry cap alone does not bound the message, so the byte budget
        /// has to bind first when summaries are large.
        ///
        /// Summaries are ~16.7 KB for a River room and near-zero for a contract
        /// we do not host. The 143 B/entry the entry cap is derived from is a
        /// fleet AVERAGE; 64 heavy entries is ~1.07 MB, which is the message
        /// class this change exists to remove. Without this test the cap could
        /// regress to entries-only and every other assertion here would still
        /// pass.
        #[tokio::test]
        async fn fallback_byte_budget_binds_before_the_entry_cap() {
            let h = build_harness("hf-bound-bytes", 17110, vec![9u8; 5000]).await;
            let keys = host_many(&h, 200);
            let hashes = distinct_hashes(&keys);

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.old_peer,
                InterestMessage::Interests { hashes },
            )
            .await;

            match reply {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    let bytes = summary_bytes_of(&entries);
                    assert!(
                        bytes > 0,
                        "premise: the fixture's contracts must actually be \
                         summarizable, or the byte budget is untested"
                    );
                    assert!(
                        entries.len() < MAX_FALLBACK_SUMMARIES_PER_REPLY,
                        "with 5 KB summaries the BYTE budget must bind before \
                         the {MAX_FALLBACK_SUMMARIES_PER_REPLY}-entry cap; got \
                         {} entries",
                        entries.len()
                    );
                    assert!(
                        bytes <= MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY + h.our_summary.len(),
                        "{bytes} summary bytes exceeds the budget plus one entry"
                    );
                }
                other => panic!("expected full bytes, got {other:?}"),
            }
        }

        /// A single summary larger than the whole budget still goes out, and
        /// the rotation still advances past it.
        ///
        /// The alternative — refusing any entry that would breach the budget —
        /// makes an oversized contract a permanent hole: it is never
        /// advertised, and because the cursor never passes it, nothing behind
        /// it is either. A stalled rotation is far worse than one oversized
        /// message, so the budget never blocks the first entry.
        #[tokio::test]
        async fn oversized_summary_still_sends_and_the_rotation_advances() {
            let h = build_harness("hf-bound-oversize", 17120, vec![3u8; 20_000]).await;
            assert!(
                h.our_summary.len() > MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY,
                "premise: this fixture's summary must exceed the whole budget"
            );
            let keys = host_many(&h, 8);
            let hashes = distinct_hashes(&keys);

            // Seed the cursor so both rounds are mid-cycle and the starting
            // offset is fixed. Without this the first round would begin at a
            // random cycle-boundary offset (see `begin_summary_window`) and a
            // start on the last contract would wrap into a second random draw,
            // making the "moved on to a different contract" assertion flaky.
            let mut sorted = keys.clone();
            sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
            h.op_manager.interest_manager.seed_summary_cursor(
                &h.peer_key_of(h.old_peer),
                *sorted[0].id(),
                1,
                sorted.len(),
            );

            let mut seen: Vec<u32> = Vec::new();
            for round in 0..2 {
                let reply = handle_interest_sync_message(
                    &h.op_manager,
                    h.old_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                match reply {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        assert_eq!(
                            entries.len(),
                            1,
                            "round {round}: exactly one oversized entry should \
                             fit — more would breach the budget, none would stall"
                        );
                        seen.push(entries[0].hash);
                    }
                    other => panic!("round {round}: expected full bytes, got {other:?}"),
                }
            }
            assert_ne!(
                seen[0], seen[1],
                "the rotation must move on to the next contract rather than \
                 re-sending the same oversized one every heartbeat"
            );
        }

        // ===== #5238: the digest path is bounded by CALLS, not by bytes =====

        /// The digest reply is bounded too, and the observable is the number of
        /// `GetSummaryQuery` round trips it makes — not the entry count.
        ///
        /// This is the regression test for #5238, and it deliberately asserts
        /// on the EXPENSIVE operation rather than on the message. #5155 read
        /// this path as cheap because a digest is 21 bytes; the cost that
        /// stormed is the `summary_if_hosted_or_in_use` call each entry needs
        /// to PRODUCE its digest, which is a contract-handler round trip that
        /// can re-enter WASM. An entry-count assertion alone would stay green
        /// under a regression that trimmed the reply after summarizing
        /// everything, which is exactly the shape that costs nothing to write
        /// and reproduces the storm in full.
        ///
        /// The fixture is the field case: 933 hosted contracts on the NATed
        /// peer in #5238, all shared with one digest-capable neighbour.
        #[tokio::test]
        async fn digest_reply_bounds_the_summarize_calls_not_just_the_entries() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-digest-bound", 17130, vec![7u8; 64]).await;
            let keys = host_many(&h, 933);
            let hashes = distinct_hashes(&keys);

            let before = h.summary_queries.load(Ordering::Relaxed);
            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests {
                    hashes: hashes.clone(),
                },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            match reply {
                Some(InterestMessage::SummaryDigests { entries, .. }) => {
                    assert!(
                        !entries.is_empty(),
                        "the reply must still carry something — a bound that \
                         sends nothing is not a bound, it is a silent outage"
                    );
                    // ABSOLUTE literals, not the constants that produced them:
                    // an assertion written against its own constant moves with
                    // any regression to it and can never fail.
                    assert!(
                        entries.len() <= 64,
                        "digest reply carried {} entries against {} shared \
                         contracts; the intended cap is 64",
                        entries.len(),
                        hashes.len()
                    );
                    assert_eq!(
                        entries.len(),
                        64,
                        "premise: at 933 shared contracts the entry cap must be \
                         the binding constraint"
                    );
                }
                other => panic!("a hash-first-capable peer must get digests, got {other:?}"),
            }

            assert!(
                fetches > 0,
                "premise: the fixture must actually reach the summarize path, \
                 or the bound below can never fail. Entry count does not cover \
                 this — entries are pushed with a `None` summary when the gate \
                 declines, so a gate regression would leave `entries.len()` at \
                 64 and `fetches` at 0"
            );
            assert!(
                fetches <= 64,
                "building the digest reply made {fetches} summarize round trips \
                 against {} shared contracts. This is the #5238 storm: bounding \
                 the MESSAGE without bounding the LOOP leaves the CPU cost \
                 exactly where it was, because a digest costs a full summarize \
                 to produce",
                hashes.len()
            );
        }

        /// Successive digest replies rotate, so the whole shared set is still
        /// covered — in `ceil(n / cap)` heartbeats instead of one.
        ///
        /// This is the convergence half of the bound. A cap without rotation
        /// would advertise the same 64 contracts to that peer forever and never
        /// tell it about the rest, converting a CPU fix into permanent silent
        /// divergence. The cost that IS accepted is latency: at the 5-minute
        /// heartbeat, a peer sharing 933 contracts takes 15 rounds — about 75
        /// minutes — for anti-entropy to come back round to a given contract.
        /// (`MAX_DIGEST_SUMMARIES_PER_REPLY` quotes ~40 minutes for the same
        /// node: that is the ~450-contract SHARED set implied by the field
        /// measurement, where 933 is the HOSTED set, i.e. the worst case of a
        /// peer sharing interest in every contract we hold.) Live fan-out and
        /// the event-driven repairs are untouched and still carry every update
        /// anybody actually makes.
        ///
        /// # Why the CURSOR is seeded, not just the RNG
        ///
        /// HISTORICAL, and the rationale was WRONG — kept because the seeding
        /// is still worth having, but corrected because the old wording talked
        /// the reader out of the bug.
        ///
        /// It used to read: a round whose window ends on the highest id leaves
        /// the cursor past the end, which the window-start helper reads as a
        /// cycle boundary and answers with a fresh random offset, and "that is
        /// deliberate anti-starvation behaviour rather than a bug". It was a
        /// bug — #5181. A window ending on the highest id has WRAPPED, not
        /// finished, and re-drawing there breaks the very contiguity the
        /// `ceil(n / cap)` tiling depends on. At n=200 and cap=64 it hit 3 of
        /// the 200 possible starts, which is where this test's ~1% flake came
        /// from; the test was right and the production code was wrong.
        ///
        /// Since #5181 `begin_summary_window` wraps mid-cycle, so the tiling
        /// now holds from ANY origin and neither seed is load-bearing for it.
        /// Both are kept for determinism: `GlobalRng` falls back to
        /// `rand::rng()` when unseeded, and a reproducible schedule is worth
        /// more here than exercising a random one. The rotation's
        /// origin-independence is asserted directly, over every origin, by
        /// `ring::interest::tests::the_real_api_covers_every_contract_from_every_origin`.
        #[tokio::test]
        async fn digest_rotation_covers_the_whole_shared_set() {
            // Guarded rather than bare: `set_seed` also pins THREAD_INDEX to 0,
            // and `config.rs` asks callers to pair it with `clear_seed`. The
            // guard does that on unwind too, so a panicking assertion below
            // cannot leave the seed pinned for whatever runs next on this
            // thread.
            let _seed = crate::config::GlobalRng::seed_guard(0x5238_D16E);
            let h = build_harness("hf-digest-rotate", 17150, vec![7u8; 64]).await;
            let keys = host_many(&h, 200);
            let hashes = distinct_hashes(&keys);
            let expected: HashSet<u32> = hashes.iter().copied().collect();
            let rounds = hashes.len().div_ceil(MAX_DIGEST_SUMMARIES_PER_REPLY);

            let mut sorted = keys.clone();
            sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
            h.op_manager.interest_manager.seed_summary_cursor(
                &h.peer_key_of(h.new_peer),
                *sorted[0].id(),
                1,
                sorted.len(),
            );

            let mut covered: HashSet<u32> = HashSet::new();
            for round in 0..rounds {
                let reply = handle_interest_sync_message(
                    &h.op_manager,
                    h.new_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                match reply {
                    Some(InterestMessage::SummaryDigests { entries, .. }) => {
                        // Holds BY FIXTURE, not by the cap: since #5338 a reply
                        // is bounded at 64 SUMMARIZE CALLS and at
                        // MAX_SUMMARY_ENTRIES_PER_MESSAGE entries, so a reply may
                        // legitimately carry more than 64 entries. Every contract
                        // here is hosted, so every entry is costed and the
                        // summarize budget is what binds. Do not read this as
                        // "replies are capped at 64 entries".
                        assert!(entries.len() <= MAX_DIGEST_SUMMARIES_PER_REPLY);
                        covered.extend(entries.iter().map(|e| e.hash));
                    }
                    other => panic!("round {round}: expected digests, got {other:?}"),
                }
            }

            assert_eq!(
                covered.len(),
                expected.len(),
                "after {rounds} rounds (ceil({}/{MAX_DIGEST_SUMMARIES_PER_REPLY})) \
                 the digest rotation covered {} of {} shared contracts — the \
                 window is not advancing, so the cap is starving the tail",
                hashes.len(),
                covered.len(),
                expected.len()
            );
            assert_eq!(covered, expected);
        }

        // ===== #5338: the window is as wide as it is advertised to be =====

        /// Hashes carried by a `SummaryDigests` reply, in wire order.
        fn digest_hashes(reply: Option<InterestMessage>) -> Vec<u32> {
            match reply {
                Some(InterestMessage::SummaryDigests { entries, .. }) => {
                    entries.iter().map(|e| e.hash).collect()
                }
                other => panic!("expected a digest reply, got {other:?}"),
            }
        }

        /// A peer that resumes on a NEW SOURCE PORT keeps its place in the
        /// rotation.
        ///
        /// The cursor was keyed by `SocketAddr` until #5338, so a NATed peer
        /// reconnecting on a fresh port lost it outright — no LRU pressure
        /// needed. A missing cursor is not a missing optimisation: it re-draws a
        /// RANDOM offset (deliberately, as anti-starvation), which turns the
        /// advertised contiguous `ceil(n / 64)` tiling into coupon-collector,
        /// roughly 90 minutes rather than 40 at n = 450. The population that hit
        /// hardest was the frequently-reconnecting NATed peer #5238 was measured
        /// on, so the headline convergence number was least accurate exactly
        /// where it was validated.
        ///
        /// The assertion is on the EXACT window both rounds carry, not merely
        /// that round 2 differs from round 1: a random re-draw agrees with the
        /// contiguous answer 1 time in 200 here, and "not equal to the previous
        /// window" would pass under the bug on all the other 199.
        #[tokio::test]
        async fn summary_window_cursor_follows_the_peer_not_its_address() {
            // Seeded because BOTH paths draw here: round one has no cursor, so
            // it takes the cycle-boundary arm and draws an offset, and a
            // regression's re-draw on round two must be reproducible rather than
            // flaky-red. (An earlier comment claimed the fixed path never draws,
            // which was wrong — the fix changes WHICH rounds draw, not whether
            // any does.)
            let _seed = crate::config::GlobalRng::seed_guard(0x5338_ADD8);
            let h = build_harness("hf-cursor-identity", 17200, vec![7u8; 64]).await;
            let keys = host_many(&h, 200);
            let hashes = distinct_hashes(&keys);
            let mut sorted = keys.clone();
            sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
            // 64 hashes from `start`, WRAPPING — `rotation_window_indices`
            // wraps, and a window that runs off the end mid-cycle is ordinary.
            let expected_from = |start: usize| -> Vec<u32> {
                (0..64)
                    .map(|i| contract_hash(&sorted[(start + i) % sorted.len()]))
                    .collect()
            };

            // The first round is driven through the handler rather than by
            // seeding the cursor directly, so that the SECOND round's assertion
            // is the one a regression trips. Seeding via
            // `record_summary_cursor` would make a re-keyed cursor miss on
            // round one too, and the test would then fail on its own premise
            // without ever exercising the reconnect.
            let pk = h.peer_key_of(h.new_peer);
            let first = digest_hashes(
                handle_interest_sync_message(
                    &h.op_manager,
                    h.new_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await,
            );
            assert_eq!(
                first.len(),
                64,
                "premise: the first round must fill the whole entry cap"
            );
            // Where the second round MUST resume: immediately after the last id
            // the first one sent. Derived from what round one actually did, so
            // it is an exact expectation without depending on which offset the
            // cycle-boundary draw picked.
            let resume = sorted
                .iter()
                .position(|k| contract_hash(k) == *first.last().expect("64 entries"))
                .expect("the last hash sent must be one of ours")
                + 1;
            assert!(
                resume < sorted.len(),
                "premise: round one must not end on the highest id (resume=\
                 {resume}), or round two is at a CYCLE BOUNDARY and re-draws a \
                 random offset legitimately, proving nothing about the cursor"
            );

            // The SAME peer reappears on a different source port. Public key
            // unchanged — that is what makes it the same peer — and the
            // previous address is left registered because the harness has no
            // disconnect hook; the reply is built for whichever address the
            // request arrives on, which is the whole point.
            let resumed_addr: SocketAddr = "127.0.0.1:17209".parse().unwrap();
            assert!(
                h.op_manager.ring.connection_manager.add_connection(
                    crate::ring::Location::new(0.42),
                    resumed_addr,
                    pk.0.clone(),
                    false,
                ),
                "the reconnecting peer must be admitted to the ring"
            );
            h.op_manager.ring.connection_manager.record_remote_version(
                resumed_addr,
                Some(crate::node::HASH_FIRST_SUMMARIES_MIN_VERSION),
            );
            assert_eq!(
                h.peer_key_of(resumed_addr),
                pk,
                "premise: the new address must resolve to the SAME peer key, or \
                 this test is about two different peers and proves nothing"
            );

            let second = digest_hashes(
                handle_interest_sync_message(
                    &h.op_manager,
                    resumed_addr,
                    InterestMessage::Interests { hashes },
                )
                .await,
            );
            assert_eq!(
                second,
                expected_from(resume),
                "the rotation must resume where the previous reply to this PEER \
                 stopped. Keying the cursor by address instead loses it on every \
                 reconnect and restarts the cycle at a random offset"
            );
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .peek_summary_cursor(&pk)
                    .as_ref(),
                Some(sorted[(resume + 63) % sorted.len()].id()),
                "and the advanced cursor must be stored against the peer, not \
                 against the address it happened to arrive from"
            );
        }

        /// Contracts we track but do NOT host must not consume slots of the
        /// summarize budget — and must still be advertised.
        ///
        /// `matching` comes from `contract_hash_index`, which peer interest
        /// registrations populate as well as our own hosting, so it contains
        /// contracts we track and cannot summarize. Those return `None` through
        /// the in-memory gate with no contract-handler round trip, yet the build
        /// loop charged them a slot of a budget that exists to bound exactly
        /// that round trip. Convergence latency for the contracts we CAN
        /// advertise therefore scaled with `|matching|` while the cost being
        /// bounded scaled only with the hosted subset.
        ///
        /// # What each assertion rules out
        ///
        /// The fixture alternates hosted and tracked-only contracts in id order,
        /// so a slot-charging regression halves the hosted coverage. Three
        /// independent observables are pinned, because no one of them
        /// distinguishes the two ways this can go wrong:
        ///
        /// - `fetches` — the budget is still spent in full, and still only 64.
        ///   Goes to 32 if free entries are charged again.
        /// - the `Some` entries — the advertised set is the whole hosted
        ///   subset, not half of it.
        /// - the `None` entries — the free entries are still SENT. They drive
        ///   `clear_peer_summary` through `DigestVerdict::PeerHasNoState`, so
        ///   "don't charge it" must not become "don't send it"; that regression
        ///   would leave `fetches` at 64 and only this assertion would notice.
        #[tokio::test]
        async fn non_hosted_entries_do_not_consume_summarize_slots() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-free-entries", 17220, vec![7u8; 64]).await;
            let tracker = h.peer_key_of(h.old_peer);

            // Big-endian index in the leading bytes, so sorted-by-id order is
            // exactly `j` order and the interleave is a property of the fixture
            // rather than of how the ids happen to hash.
            let mut all = Vec::with_capacity(128);
            let mut hosted = Vec::new();
            let mut tracked = Vec::new();
            for j in 0..128u32 {
                let mut id = [0u8; 32];
                id[0..4].copy_from_slice(&j.to_be_bytes());
                id[4] = 0x99;
                let key = ContractKey::from_id_and_code(
                    ContractInstanceId::new(id),
                    CodeHash::new([0xC1; 32]),
                );
                if j % 2 == 0 {
                    let _ = h.op_manager.ring.host_contract(
                        key,
                        128,
                        crate::ring::AccessType::Put,
                        crate::ring::HostingCause::Other,
                    );
                    h.op_manager.interest_manager.register_local_hosting(&key);
                    hosted.push(key);
                } else {
                    // Indexed by a DIFFERENT peer's interest and never hosted
                    // here: the exact shape the build loop was charging for.
                    h.op_manager.interest_manager.register_peer_interest_from(
                        &key,
                        tracker.clone(),
                        None,
                        false,
                        crate::ring::interest::InterestRegistrationSource::Interests,
                    );
                    tracked.push(key);
                }
                all.push(key);
            }
            let hashes = distinct_hashes(&all);
            assert_eq!((hosted.len(), tracked.len()), (64, 64));

            // An id below every contract in the fixture, so the window starts
            // at index 0 with no random draw.
            let pk = h.peer_key_of(h.new_peer);
            h.op_manager.interest_manager.seed_summary_cursor(
                &pk,
                ContractInstanceId::new([0u8; 32]),
                1,
                all.len(),
            );

            let before = h.summary_queries.load(Ordering::Relaxed);
            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests { hashes },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            let entries = match reply {
                Some(InterestMessage::SummaryDigests { entries, .. }) => entries,
                other => panic!("expected a digest reply, got {other:?}"),
            };
            let advertised: Vec<u32> = entries
                .iter()
                .filter(|e| e.summary_digest.is_some())
                .map(|e| e.hash)
                .collect();
            let free: Vec<u32> = entries
                .iter()
                .filter(|e| e.summary_digest.is_none())
                .map(|e| e.hash)
                .collect();

            assert_eq!(
                fetches, 64,
                "the reply must spend its whole 64-call budget on contracts it \
                 can actually summarize; charging the tracked-only contracts a \
                 slot leaves half the budget buying nothing"
            );
            assert_eq!(
                advertised,
                hosted.iter().map(contract_hash).collect::<Vec<u32>>(),
                "one round must advertise all 64 hosted contracts, in id order"
            );
            assert_eq!(
                free,
                tracked[..63]
                    .iter()
                    .map(contract_hash)
                    .collect::<Vec<u32>>(),
                "the tracked-only contracts encountered on the way must still be \
                 SENT — they are what clears a peer's stale belief that we hold \
                 state (`DigestVerdict::PeerHasNoState`). Not charging them a \
                 slot must not turn into not sending them"
            );
            assert_eq!(
                entries.len(),
                127,
                "64 charged entries plus the 63 free ones interleaved between \
                 them; the loop stops on the 64th charged entry rather than \
                 running on to collect free entries nobody asked for"
            );
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .peek_summary_cursor(&pk)
                    .as_ref(),
                Some(hosted[63].id()),
                "the cursor advances to the last entry SENT, so the next round \
                 resumes after it"
            );
        }

        /// BOTH receive arms charge their comparison budget for the entries
        /// that COST a comparison, not for every entry.
        ///
        /// This is the half of #5338 the issue did not name, and without it the
        /// send-side fix above delivers nothing. `MAX_SUMMARY_COMPARISONS_PER_MESSAGE`
        /// used to cap the number of ENTRIES a message could contribute, so a
        /// reply carrying 64 charged entries plus free ones would be randomly
        /// truncated back to 64 entries by the receiver — the free entries would
        /// crowd out the very digests the sender spent its CPU budget producing,
        /// and the send window's contiguous tiling would arrive as a random
        /// sample. In the worst case (half the shared set not hosted) the sender
        /// would summarize 64 contracts to deliver 32, which is what it delivers
        /// today: double the CPU for identical coverage.
        ///
        /// An entry carrying no summary is settled without our summary being
        /// consulted — `classify_summary_digest`'s `(_, None)` arm on the digest
        /// leg, the `_ => false` staleness arm on the full-bytes one — so it
        /// genuinely costs nothing here either. The free entries are placed
        /// FIRST so that a budget-charged-per-entry regression consumes the
        /// whole budget on them and reaches none of the costed entries behind.
        ///
        /// # Why both forms, and why that is not symmetry for its own sake
        ///
        /// The two arms carry near-identical logic that was written twice, so
        /// covering one proves nothing about the other. And the full-bytes arm
        /// is not the legacy path its name suggests. It is reached two ways:
        ///
        /// - Directly, by any peer below [`HASH_FIRST_SUMMARIES_MIN_VERSION`].
        /// - **As the second leg of every digest exchange that finds a
        ///   disagreement**, for every peer at every version: a `SummaryRequest`
        ///   is answered with a plain `Summaries`, which lands here. The digest
        ///   arm defers its heal decision to this one by design.
        ///
        /// So the arm whose new `costs_a_summarize` branch had no coverage at
        /// all was the one with the widest live reach in the change.
        ///
        /// The per-form observable differs because the arms answer differently:
        /// a disagreeing digest provokes a `SummaryRequest`, while disagreeing
        /// BYTES are resolved in place and recorded by `upsert_peer_summary_from`.
        /// Both are proof that the costed entries were reached at all, which is
        /// what a per-entry budget would have prevented.
        #[tokio::test]
        async fn free_entries_do_not_consume_the_receive_budget() {
            use std::sync::atomic::Ordering;

            for (label, port) in [("digests", 17240u16), ("full-bytes", 17260)] {
                // Seeded because the pre-fix path rotates by a random offset
                // before truncating; a regression must fail reproducibly.
                let _seed = crate::config::GlobalRng::seed_guard(0x5338_5EC0);
                let h = build_harness(&format!("hf-recv-free-{label}"), port, vec![7u8; 64]).await;
                // Exactly MAX_SUMMARY_ENTRIES_PER_MESSAGE entries: 64 free then
                // 64 costed. Sized to sit ON the ceiling rather than over it,
                // so the receive leg's over-ceiling truncation is not what this
                // test measures — a bigger fixture would drop costed entries at
                // random and the assertions below would be testing the
                // truncation instead of the budget.
                let keys = host_many(&h, 128);
                let hashes = distinct_hashes(&keys);
                let pk = h.peer_key_of(h.new_peer);

                // A belief about the peer that the free entries must clear.
                // Without it, "processed for free" and "silently dropped" look
                // identical from the costed-entry observable alone.
                h.op_manager.interest_manager.upsert_peer_summary_from(
                    &keys[127],
                    &pk,
                    StateSummary::from(vec![4u8; 8]),
                    crate::ring::interest::SummaryPopulationSource::InterestSummary,
                );

                // Disagrees with the harness's `vec![7u8; 64]`, so nothing
                // short-circuits and every costed entry reaches the comparison.
                let theirs = vec![9u8; 8];
                let message = if label == "digests" {
                    let mut entries: Vec<SummaryDigestEntry> = hashes[64..]
                        .iter()
                        .map(|&hash| SummaryDigestEntry {
                            hash,
                            summary_digest: None,
                        })
                        .collect();
                    entries.extend(hashes[..64].iter().map(|&hash| SummaryDigestEntry {
                        hash,
                        summary_digest: Some(summary_digest(&theirs)),
                    }));
                    assert_eq!(
                        entries.len(),
                        128,
                        "{label} premise: 64 free entries, then 64 costed ones"
                    );
                    InterestMessage::SummaryDigests {
                        entries,
                        emitter: crate::message::SummariesEmitter::InterestsReply,
                    }
                } else {
                    let mut entries: Vec<SummaryEntry> = hashes[64..]
                        .iter()
                        .map(|&hash| SummaryEntry {
                            hash,
                            summary_bytes: None,
                        })
                        .collect();
                    entries.extend(hashes[..64].iter().map(|&hash| SummaryEntry {
                        hash,
                        summary_bytes: Some(theirs.clone()),
                    }));
                    assert_eq!(
                        entries.len(),
                        128,
                        "{label} premise: 64 free entries, then 64 costed ones"
                    );
                    InterestMessage::Summaries {
                        entries,
                        emitter: crate::message::SummariesEmitter::InterestsReply,
                    }
                };

                let before = h.summary_queries.load(Ordering::Relaxed);
                let reply = handle_interest_sync_message(&h.op_manager, h.new_peer, message).await;
                let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

                // Per-form proof that the costed entries were reached.
                if label == "digests" {
                    match reply {
                        Some(InterestMessage::SummaryRequest { hashes: requested }) => {
                            assert_eq!(
                                requested.iter().copied().collect::<HashSet<u32>>(),
                                hashes[..64].iter().copied().collect::<HashSet<u32>>(),
                                "every digest that disagreed must be followed up. \
                                 A budget charged per ENTRY is spent on the 64 \
                                 free ones first and never reaches these at all"
                            );
                        }
                        other => panic!(
                            "{label}: a message full of disagreeing digests must \
                             ask for bytes, got {other:?}"
                        ),
                    }
                } else {
                    assert!(
                        reply.is_none(),
                        "{label}: the `Summaries` arm resolves in place and sends \
                         no reply, got {reply:?}"
                    );
                    assert_eq!(
                        h.op_manager
                            .interest_manager
                            .get_peer_interest(&keys[0], &pk)
                            .and_then(|i| i.summary().cloned())
                            .map(|s| s.as_ref().to_vec()),
                        Some(theirs.clone()),
                        "{label}: a costed entry must be compared and its bytes \
                         cached against the peer. A budget charged per ENTRY is \
                         spent on the 64 free entries first, so this one is \
                         never processed and no summary is recorded"
                    );
                }

                assert_eq!(
                    fetches, 64,
                    "{label}: exactly one summarize per costed entry, and none at \
                     all for the free ones — the receive budget must bound the \
                     round trips, not the entry count"
                );
                assert_eq!(
                    h.op_manager
                        .interest_manager
                        .get_peer_interest(&keys[127], &pk)
                        .and_then(|i| i.summary().cloned()),
                    None,
                    "{label}: a free entry still carries its repair — it clears \
                     our cached belief that the peer holds state. Not charging \
                     it must not mean discarding it"
                );
            }
        }

        /// The simulation-only `emit_confirmed` path still summarizes for a free
        /// entry, where production does not. Pinned deliberately, in both
        /// directions, because each half protects something different.
        ///
        /// **Why production must skip.** The verdict for an entry carrying no
        /// summary cannot depend on ours, so the round trip is pure cost — the
        /// whole point of #5338's receive half.
        ///
        /// **Why simulation must NOT skip.** The `StateConfirmed` events these
        /// fetches produce are consumed, and a search for the variant name at
        /// the consumers will tell you they are not. The chain is:
        /// `EventKind::stored_state_hash()` returns the hash for this variant;
        /// `SimNetwork::check_convergence` and `check_convergence_from_logs`
        /// fold it with `contract_key()` into a per-(peer, contract) latest-hash
        /// map; several `simulation_integration` assertions read the same
        /// accessor directly; and `StateVerifier::build_histories` admits the
        /// event through `contract_key()`. The direct runner calls
        /// `SimulationIdleTimeout::enable()` for EVERY simulation, so this is
        /// not a corner.
        ///
        /// Removing it fails in both directions. A peer's last recorded hash
        /// goes stale, which reads as divergence that is not there (flaky red);
        /// or the peer leaves `contract_states` for that contract, dropping it
        /// below the two-peer threshold the check requires, so the contract is
        /// skipped without comment and the suite **passes vacuously**. The
        /// second is the one that matters — a green signal that has quietly
        /// stopped checking.
        ///
        /// #5338 removed this exception once and had to put it back. The
        /// reasoning was "nothing reads `StateConfirmed`", from a grep for that
        /// string across the consumers; the consumption is through a generic
        /// accessor, so the string is not there to find. If you are about to
        /// delete this test because the divergence looks untidy, trace
        /// `stored_state_hash()` first.
        ///
        /// The cost is real and is recorded at
        /// `MAX_SUMMARY_COMPARISONS_PER_MESSAGE`: under the flag the receive
        /// leg's round trips are bounded by `MAX_SUMMARY_ENTRIES_PER_MESSAGE`
        /// instead, so a simulation's summarize count reads high.
        #[tokio::test]
        async fn emit_confirmed_keeps_the_free_entry_summarize_production_skips() {
            use std::sync::atomic::Ordering;

            /// Restores the thread-local flag even if an assertion panics, so a
            /// failure here cannot silently change what the next test on this
            /// thread observes.
            struct FlagGuard;
            impl Drop for FlagGuard {
                fn drop(&mut self) {
                    crate::config::SimulationIdleTimeout::disable();
                }
            }

            for (label, port) in [("digests", 17320u16), ("full-bytes", 17340)] {
                let h = build_harness(&format!("hf-emit-conf-{label}"), port, vec![7u8; 64]).await;
                let keys = host_many(&h, 64);
                let hashes = distinct_hashes(&keys);

                // Every entry free, so the fetch count is exactly the number of
                // free-entry summarize calls and nothing else.
                let message = || {
                    if label == "digests" {
                        InterestMessage::SummaryDigests {
                            entries: hashes
                                .iter()
                                .map(|&hash| SummaryDigestEntry {
                                    hash,
                                    summary_digest: None,
                                })
                                .collect(),
                            emitter: crate::message::SummariesEmitter::InterestsReply,
                        }
                    } else {
                        InterestMessage::Summaries {
                            entries: hashes
                                .iter()
                                .map(|&hash| SummaryEntry {
                                    hash,
                                    summary_bytes: None,
                                })
                                .collect(),
                            emitter: crate::message::SummariesEmitter::InterestsReply,
                        }
                    }
                };

                assert!(
                    !crate::config::SimulationIdleTimeout::is_enabled(),
                    "{label} premise: the production path is the default, or the \
                     two halves of this test measure the same thing"
                );
                let before = h.summary_queries.load(Ordering::Relaxed);
                let _ = handle_interest_sync_message(&h.op_manager, h.new_peer, message()).await;
                let production = h.summary_queries.load(Ordering::Relaxed) - before;

                let guard = FlagGuard;
                crate::config::SimulationIdleTimeout::enable();
                let before = h.summary_queries.load(Ordering::Relaxed);
                let _ = handle_interest_sync_message(&h.op_manager, h.new_peer, message()).await;
                let simulated = h.summary_queries.load(Ordering::Relaxed) - before;
                drop(guard);

                assert_eq!(
                    production, 0,
                    "{label}: production must make no summarize round trip for an \
                     entry that carries no summary — the verdict cannot depend on \
                     ours, so the call is pure cost"
                );
                assert_eq!(
                    simulated, 64,
                    "{label}: and simulation must still make it. These fetches are \
                     what produce the StateConfirmed events the convergence \
                     checker folds into its per-peer state map; without them a \
                     contract can fall below the two-peer threshold and be \
                     skipped silently, so the suite passes while checking less"
                );
            }
        }

        /// A source we hold no connection for gets a reply, and gets no cursor.
        ///
        /// `peer_key` is an `Option`, and #5338 made the rotation depend on it.
        /// The degraded branch is the one the change's safety argument leans on,
        /// so it is worth exercising rather than asserting: with no stable
        /// identity there is nothing to rotate against, so the reply draws a
        /// fresh random offset and records nothing. That is the same degraded
        /// mode an evicted cursor already gets, and it is acceptable for the
        /// same reason — a source with no connection entry is also a source
        /// whose interest this handler declines to register.
        ///
        /// The load-bearing assertion is the third one: a fabricated
        /// address-derived key would make round two resume contiguously after
        /// round one. It is an inequality because "holds no memory of this
        /// source" is the property, and pinning which random offset it draws
        /// would pin `GlobalRng`'s internals rather than the behaviour.
        ///
        /// Note which WIRE FORM this path produces, because it is not the one
        /// you would guess: `summary_reply_form` fails closed on an unknown
        /// peer version, and a source with no connection entry has no recorded
        /// version, so an unresolvable source gets FULL BYTES. Asserted rather
        /// than tolerated — it means this degraded path also spends the
        /// full-bytes byte budget, which is worth knowing if the fail-closed
        /// default ever moves.
        #[tokio::test]
        async fn an_unresolvable_source_gets_a_reply_but_no_cursor() {
            let _seed = crate::config::GlobalRng::seed_guard(0x5338_0FFC);
            let h = build_harness("hf-no-peer-key", 17280, vec![7u8; 64]).await;
            let keys = host_many(&h, 200);
            let hashes = distinct_hashes(&keys);
            let mut sorted = keys.clone();
            sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));

            // Never added to the ring, so `get_peer_key_from_addr` returns None.
            let stranger: SocketAddr = "127.0.0.1:17289".parse().unwrap();
            assert!(
                h.op_manager
                    .ring
                    .connection_manager
                    .get_peer_by_addr(stranger)
                    .is_none(),
                "premise: this address must have no connection entry, or the \
                 test exercises the resolvable path instead"
            );

            // A known peer's cursor, which the stranger must not touch.
            let known = h.peer_key_of(h.new_peer);
            h.op_manager.interest_manager.seed_summary_cursor(
                &known,
                *sorted[5].id(),
                1,
                sorted.len(),
            );

            // Full bytes, not digests: the version gate fails closed on a
            // source we have no connection entry for.
            let full_bytes_hashes = |reply: Option<InterestMessage>| -> Vec<u32> {
                match reply {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        entries.iter().map(|e| e.hash).collect()
                    }
                    other => panic!(
                        "an unresolvable source has no recorded version, so the \
                         fail-closed gate must send full bytes, got {other:?}"
                    ),
                }
            };

            let first = full_bytes_hashes(
                handle_interest_sync_message(
                    &h.op_manager,
                    stranger,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await,
            );
            assert_eq!(
                first.len(),
                64,
                "an unresolvable source is still served a full bounded reply — \
                 degrading the rotation must not degrade the answer"
            );

            let resume = sorted
                .iter()
                .position(|k| contract_hash(k) == *first.last().expect("64 entries"))
                .expect("the last hash sent must be one of ours")
                + 1;
            let second = full_bytes_hashes(
                handle_interest_sync_message(
                    &h.op_manager,
                    stranger,
                    InterestMessage::Interests { hashes },
                )
                .await,
            );
            let contiguous: Vec<u32> = (0..64)
                .map(|i| contract_hash(&sorted[(resume + i) % sorted.len()]))
                .collect();
            assert_ne!(
                second, contiguous,
                "with no peer key there is no cursor to resume from, so round \
                 two must NOT continue where round one stopped. Fabricating a \
                 key from the address would make it resume — and would key the \
                 cursor by address again, which is the defect #5338 fixes"
            );

            assert_eq!(
                h.op_manager
                    .interest_manager
                    .peek_summary_cursor(&known)
                    .as_ref(),
                Some(sorted[5].id()),
                "and an unresolvable source must not advance — or read — the \
                 cursor of a peer we DO know"
            );
        }

        /// A window with nothing to summarize walks to the entry ceiling and
        /// stops there, spending no budget at all.
        ///
        /// Two properties in one fixture, both otherwise unpinned:
        ///
        /// - **The `MAX_SUMMARY_ENTRIES_PER_MESSAGE` ceiling.** Every other test
        ///   here stops on the summarize budget well before it, so a regression
        ///   shrinking the ceiling back toward 64 would pass all of them. The
        ///   sizing is the crux of the argument that the send-side fix is not
        ///   a no-op — at 1x the ceiling binds before the budget and the whole
        ///   change does nothing — and an unpinned constant is an argument with
        ///   nothing holding it up.
        /// - **The all-free window.** With no hosted contract anywhere in the
        ///   set the loop never reaches `summarized >= summarize_cap`, so the
        ///   ceiling is the ONLY thing that terminates it. Without one it would
        ///   walk the entire shared set — the unbounded reply #5238 removed.
        #[tokio::test]
        async fn an_all_free_window_stops_at_the_entry_ceiling() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-all-free", 17300, vec![7u8; 64]).await;
            let tracker = h.peer_key_of(h.old_peer);

            // 400 contracts we track and none we host, so every entry is free.
            // Big-endian index so sorted-by-id order is `j` order.
            let mut tracked = Vec::with_capacity(400);
            for j in 0..400u32 {
                let mut id = [0u8; 32];
                id[0..4].copy_from_slice(&j.to_be_bytes());
                id[4] = 0x77;
                let key = ContractKey::from_id_and_code(
                    ContractInstanceId::new(id),
                    CodeHash::new([0xC2; 32]),
                );
                h.op_manager.interest_manager.register_peer_interest_from(
                    &key,
                    tracker.clone(),
                    None,
                    false,
                    crate::ring::interest::InterestRegistrationSource::Interests,
                );
                tracked.push(key);
            }
            let hashes = distinct_hashes(&tracked);

            // An id below every contract in the fixture, so the window starts
            // at index 0 with no random draw.
            let pk = h.peer_key_of(h.new_peer);
            h.op_manager.interest_manager.seed_summary_cursor(
                &pk,
                ContractInstanceId::new([0u8; 32]),
                1,
                tracked.len(),
            );

            let before = h.summary_queries.load(Ordering::Relaxed);
            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests { hashes },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            let entries = match reply {
                Some(InterestMessage::SummaryDigests { entries, .. }) => entries,
                other => panic!("expected a digest reply, got {other:?}"),
            };
            assert_eq!(
                fetches, 0,
                "not one of these contracts is hosted, so the gate declines every \
                 one of them without a contract-handler round trip"
            );
            // ABSOLUTE literal, not the constant that produced it: an
            // assertion written against its own constant moves with any
            // regression to it and can never fail.
            assert_eq!(
                entries.len(),
                128,
                "the walk must stop at MAX_SUMMARY_ENTRIES_PER_MESSAGE (2 x 64). \
                 Nothing here charges the summarize budget, so the ceiling is \
                 the only thing that ends the loop — change it and this is the \
                 test that notices, since every other fixture stops on the \
                 budget first"
            );
            assert_eq!(
                entries
                    .iter()
                    .filter(|e| e.summary_digest.is_some())
                    .count(),
                0,
                "premise: an all-free window advertises no summary at all"
            );
            assert_eq!(
                h.op_manager
                    .interest_manager
                    .peek_summary_cursor(&pk)
                    .as_ref(),
                Some(tracked[127].id()),
                "the cursor advances across the whole walked span, so the next \
                 round resumes at 256 rather than re-walking the same prefix"
            );
        }

        /// The RECEIVING leg is bounded independently of the sending one.
        ///
        /// One heartbeat round-trip pays two summarize-heavy loops, not one:
        /// the sender computes a summary per entry to build the digests, and
        /// the receiver computes its OWN summary per entry to compare against
        /// them. Bounding only the send side would halve the storm and leave
        /// the other half reachable from any peer that predates this release —
        /// which, during a rollout, is most of them.
        ///
        /// The old bound on this arm was `MAX_SUMMARY_HASHES_PER_MESSAGE`
        /// (4096), which bounds the message but is far above the point where
        /// the WORK matters.
        #[tokio::test]
        async fn digest_receive_leg_bounds_its_summarize_calls() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-digest-recv-bound", 17160, vec![7u8; 64]).await;
            let keys = host_many(&h, 933);
            let hashes = distinct_hashes(&keys);

            // A pre-#5238 sender: one entry per shared contract, no window.
            // Digests deliberately DISAGREE with ours, so nothing short-
            // circuits the comparison — this measures the loop, not the
            // agreement path.
            let entries: Vec<SummaryDigestEntry> = hashes
                .iter()
                .map(|&hash| SummaryDigestEntry {
                    hash,
                    summary_digest: Some(summary_digest(b"not our summary")),
                })
                .collect();

            let before = h.summary_queries.load(Ordering::Relaxed);
            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    entries,
                    emitter: crate::message::SummariesEmitter::InterestsReply,
                },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            assert!(
                fetches > 0,
                "premise: the fixture must actually reach the summarize path, \
                 or this test cannot fail"
            );
            assert!(
                fetches <= 64,
                "comparing an inbound digest message made {fetches} summarize \
                 round trips against {} entries. The receiving leg is the other \
                 half of the #5238 storm and needs its own bound — the sender's \
                 window does not constrain what an un-upgraded peer sends us",
                hashes.len()
            );
        }

        /// The full-bytes `Summaries` receive leg is bounded too.
        ///
        /// It is the twin of `digest_receive_leg_bounds_its_summarize_calls`:
        /// same per-entry summarize cost, different wire form, and this one has
        /// neither the digest arm's per-message memo nor its pair dedup, so an
        /// unbounded version is the cheaper of the two to drive.
        ///
        /// It cannot bind against a peer running #5155 or later, which is why
        /// the fixture builds the message by hand rather than provoking one.
        #[tokio::test]
        async fn summaries_receive_leg_bounds_its_summarize_calls() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-summaries-recv-bound", 17180, vec![7u8; 64]).await;
            let keys = host_many(&h, 933);
            let hashes = distinct_hashes(&keys);

            // Summaries that DISAGREE with ours, so nothing short-circuits.
            let entries: Vec<SummaryEntry> = hashes
                .iter()
                .map(|&hash| {
                    SummaryEntry::from_summary(hash, Some(&StateSummary::from(vec![9u8; 8])))
                })
                .collect();

            let before = h.summary_queries.load(Ordering::Relaxed);
            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Summaries {
                    entries,
                    emitter: crate::message::SummariesEmitter::InterestsReply,
                },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            assert!(
                fetches > 0,
                "premise: the fixture must actually reach the summarize path, \
                 or the bound below can never fail"
            );
            assert!(
                fetches <= 64,
                "comparing an inbound Summaries message made {fetches} summarize \
                 round trips against {} entries; this leg has no per-message \
                 memo, so an unbounded version is the cheapest path in the \
                 #5238 family",
                hashes.len()
            );
        }

        /// `ChangeInterests` deduplicates its peer-supplied hash list.
        ///
        /// This arm is deliberately not windowed — it is churn-driven, so a
        /// window could defer a newly-added interest indefinitely rather than
        /// by a bounded number of heartbeats. `added` is peer-supplied and long,
        /// and an entry can cost a `summary_if_hosted_or_in_use` round trip, up
        /// to the peer's allowance (`take_change_summary_token`).
        ///
        /// Dedup is the part that is free. A window can drop a real new
        /// interest; a repeated hash carries nothing the first copy did not,
        /// so collapsing it cannot lose anything. The assertion is therefore
        /// on REPETITION only.
        #[tokio::test]
        async fn change_interests_deduplicates_repeated_hashes() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-change-dedup", 17185, vec![7u8; 64]).await;
            let keys = host_many(&h, 1);
            let hashes = distinct_hashes(&keys);
            // NOT "the fixture hosts exactly one contract" — `build_harness`
            // already hosts and locally-registers its own `h.key` before
            // `host_many` adds this one, so the node hosts two. What matters is
            // narrower, and is what this asserts: `host_many(1)` yielded a
            // single hash, and that hash is the only thing we put in `added`.
            // `h.key`'s hash is never sent, so the arm never reaches it.
            //
            // Near-vacuous by construction (`host_many(1)` returns one key, so
            // `distinct_hashes` returns one hash barring a self-collision), and
            // kept as a guard on the FIXTURE rather than on the behaviour: if
            // someone grows `host_many`'s argument, the expected fetch count
            // below stops being 1, and this fires first with a clearer reason
            // than the equality would give.
            assert_eq!(hashes.len(), 1, "premise: exactly one hash is advertised");

            // 500 copies of ONE hash. Pre-dedup this is 500 sequential
            // summarize round trips for a single contract.
            let repeats = 500usize;
            let added: Vec<u32> = std::iter::repeat_n(hashes[0], repeats).collect();

            let before = h.summary_queries.load(Ordering::Relaxed);
            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::ChangeInterests {
                    added,
                    removed: Vec::new(),
                },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            assert!(
                fetches > 0,
                "premise: the fixture must actually reach the summarize path, \
                 or the bound below can never fail"
            );
            // Pin the EXACT value, not `< repeats`. The fixture hosts one
            // contract and `lookup_by_hash` resolves the single hash to it, so
            // correct dedup collapses the loop to exactly one round trip.
            //
            // `< repeats` was the first form and it is far too weak to be worth
            // having: an INVERTED condition (`if seen_added.insert(hash)`,
            // skipping only the FIRST occurrence) processes the other 499 and
            // still passes, as does any batched dedup collapsing to repeats/K.
            // That mutation removes ~1 round trip out of 500 — a dedup that is
            // essentially entirely broken — and only an equality assertion
            // separates it from the fix.
            assert_eq!(
                fetches, 1,
                "{repeats} copies of one hash made {fetches} summarize round \
                 trips, expected exactly 1. Each one uses up some of the peer's \
                 allowance, leaving less for the other contracts it names"
            );
        }

        /// The digest path RECORDS a rotation cursor, not just reads one.
        ///
        /// `digest_rotation_covers_the_whole_shared_set` covers this only
        /// indirectly, through the coverage it produces. Asserting the cursor
        /// directly is what the full-bytes sibling already does, and it is the
        /// single line that distinguishes "the window advances" from "the
        /// window happens to have been drawn differently each round".
        #[tokio::test]
        async fn digest_reply_records_the_rotation_cursor() {
            let h = build_harness("hf-digest-cursor", 17190, vec![7u8; 64]).await;
            let keys = host_many(&h, 200);
            let hashes = distinct_hashes(&keys);

            assert!(
                h.op_manager
                    .interest_manager
                    .peek_summary_cursor(&h.peer_key_of(h.new_peer))
                    .is_none(),
                "premise: no cursor before the first reply"
            );

            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Interests { hashes },
            )
            .await;

            assert!(
                h.op_manager
                    .interest_manager
                    .peek_summary_cursor(&h.peer_key_of(h.new_peer))
                    .is_some(),
                "a digest reply must record where it stopped, or the next round \
                 re-draws at random and the ceil(n / cap) coverage bound is lost \
                 — this was `if form == FullBytes` before #5238"
            );
        }

        /// The `SummaryRequest` reply is bounded too, because bounding
        /// `Interests` made this the cheapest remaining amplification path.
        ///
        /// The recorded reason for leaving this arm unbounded was that a peer
        /// could already force the same work by spamming `Interests`, which ran
        /// the same loop. That was true; it is not any more. With both forms of
        /// `Interests` windowed, an unbounded reply here would be strictly
        /// easier to abuse than the loop this change closes.
        ///
        /// It costs nothing against an upgraded peer: a requester running this
        /// release compares at most 64 entries per message, so it cannot ask
        /// for more hashes than the cap allows.
        #[tokio::test]
        async fn summary_request_reply_bounds_its_summarize_calls() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-request-bound", 17170, vec![7u8; 64]).await;
            let keys = host_many(&h, 933);
            let hashes = distinct_hashes(&keys);

            let before = h.summary_queries.load(Ordering::Relaxed);
            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryRequest {
                    hashes: hashes.clone(),
                },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            match reply {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    assert!(
                        !entries.is_empty(),
                        "a bounded reply must still answer the request"
                    );
                    assert!(entries.len() <= 64, "got {} entries", entries.len());
                }
                other => panic!("a SummaryRequest must be answered with full bytes, got {other:?}"),
            }
            assert!(
                fetches > 0,
                "premise: the fixture must actually reach the summarize path, \
                 or the bound below can never fail"
            );
            assert!(
                fetches <= 64,
                "answering a {}-hash SummaryRequest made {fetches} summarize \
                 round trips; the intended cap is 64",
                hashes.len()
            );
        }

        /// Successive fallback replies rotate, so the whole shared set is
        /// covered within `ceil(n / cap)` rounds rather than the same prefix
        /// being re-sent forever.
        ///
        /// A hard cap with no rotation would be simpler and strictly worse:
        /// everything past the first window would never be advertised to that
        /// peer at all, turning a bandwidth fix into permanent silent
        /// divergence.
        ///
        /// Cursor-seeded for the reason spelled out on
        /// `digest_rotation_covers_the_whole_shared_set`: this test carried the
        /// same ~1% cycle-boundary flake latently since #5155, and it is a
        /// latent flake rather than an observed one only because nothing had
        /// run it enough times to land on one of the three bad starts.
        #[tokio::test]
        async fn fallback_rotation_covers_the_whole_shared_set() {
            // Guarded — see the sibling rotation test for why.
            let _seed = crate::config::GlobalRng::seed_guard(0x5155_0704);
            let h = build_harness("hf-bound-rotate", 17140, vec![7u8; 64]).await;
            let keys = host_many(&h, 200);
            let hashes = distinct_hashes(&keys);
            let expected: HashSet<u32> = hashes.iter().copied().collect();
            let rounds = hashes.len().div_ceil(MAX_FALLBACK_SUMMARIES_PER_REPLY);

            let mut sorted = keys.clone();
            sorted.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
            h.op_manager.interest_manager.seed_summary_cursor(
                &h.peer_key_of(h.old_peer),
                *sorted[0].id(),
                1,
                sorted.len(),
            );

            let mut covered: HashSet<u32> = HashSet::new();
            for round in 0..rounds {
                let reply = handle_interest_sync_message(
                    &h.op_manager,
                    h.old_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                match reply {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        // Holds BY FIXTURE, not by the cap — same as the digest
                        // twin. Since #5338 a reply is bounded at 64 SUMMARIZE
                        // CALLS and at MAX_SUMMARY_ENTRIES_PER_MESSAGE entries,
                        // so a reply may legitimately carry more than 64
                        // entries. Every contract here is hosted, so every entry
                        // is costed and the summarize budget binds. Do not read
                        // this as "replies are capped at 64 entries".
                        assert!(entries.len() <= MAX_FALLBACK_SUMMARIES_PER_REPLY);
                        covered.extend(entries.iter().map(|e| e.hash));
                    }
                    other => panic!("round {round}: expected full bytes, got {other:?}"),
                }
            }

            assert_eq!(
                covered.len(),
                expected.len(),
                "after {rounds} rounds (ceil({}/{MAX_FALLBACK_SUMMARIES_PER_REPLY})) \
                 the rotation still had not advertised {} of the shared contracts",
                hashes.len(),
                expected.difference(&covered).count()
            );
        }

        /// When summaries are large the byte budget, not the entry cap, sets
        /// the cycle length — and the cycle is then FAR longer than
        /// `ceil(n / 64)` rounds.
        ///
        /// This test exists to stop the comfortable number being quoted. The
        /// PR-level claim is naturally read as "a divergence is noticed within
        /// ceil(266/64) ~= 5 heartbeats, about 25 minutes"; that holds only in
        /// the regime where entries are cheap. Here every summary is 5 KB, so
        /// a round carries two entries and covering 40 contracts takes ~20
        /// rounds, not 1. At a 5-minute heartbeat that is a bit over an hour,
        /// and for a set of River-sized summaries it is longer still.
        ///
        /// If someone later makes the budget adaptive, or reworks the bound so
        /// the entry cap governs again, this test SHOULD fail — and its failure
        /// means the cost story in the PR needs rewriting, not that the test
        /// needs relaxing.
        #[tokio::test]
        async fn heavy_summaries_make_the_cycle_far_longer_than_the_entry_cap_suggests() {
            let h = build_harness("hf-bound-cycle-cost", 17160, vec![4u8; 5000]).await;
            let keys = host_many(&h, 40);
            let hashes = distinct_hashes(&keys);
            let expected: HashSet<u32> = hashes.iter().copied().collect();

            // The optimistic reading: entry cap only.
            let optimistic_rounds = hashes.len().div_ceil(64);
            assert_eq!(
                optimistic_rounds, 1,
                "premise: 40 contracts is one round under the entry cap alone"
            );

            let mut covered: HashSet<u32> = HashSet::new();
            let mut rounds_taken = 0usize;
            for _ in 0..200 {
                rounds_taken += 1;
                let reply = handle_interest_sync_message(
                    &h.op_manager,
                    h.old_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                match reply {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        covered.extend(entries.iter().map(|e| e.hash));
                    }
                    other => panic!("expected full bytes, got {other:?}"),
                }
                if covered == expected {
                    break;
                }
            }

            assert_eq!(
                covered, expected,
                "the rotation must still reach every contract — slower is the \
                 accepted cost, never-covered is not"
            );
            assert!(
                rounds_taken > optimistic_rounds * 5,
                "premise of this test: with 5 KB summaries the byte budget must \
                 dominate, making the real cycle much longer than the \
                 {optimistic_rounds}-round entry-cap reading. It took \
                 {rounds_taken}. If this now passes quickly, the cost model in \
                 the PR and in MAX_FALLBACK_SUMMARY_BYTES_PER_REPLY is stale."
            );
        }

        /// Two `Interests` from the same peer handled concurrently cost at
        /// most one round of rotation progress, and cannot wedge or corrupt it.
        ///
        /// The handler reads the cursor, awaits up to 64 summary fetches, then
        /// writes the cursor back, so two overlapping invocations for one peer
        /// can both read the same start and build the same window. Inbound
        /// messages are dispatched one task per message, so this is reachable
        /// in production and a peer can provoke it deliberately. The comment at
        /// the cursor-advance site accepts that cost as "one round"; this test
        /// is that claim's evidence rather than its restatement.
        ///
        /// The load-bearing assertion is the progress floor: after `PAIRS`
        /// concurrent pairs run back to back with no sequential round between
        /// them, the union of what was advertised must be at least
        /// `PAIRS * 64` contracts — i.e. every pair advanced the rotation by at
        /// least one window even in the worst interleaving. Losing MORE than
        /// one round per pair, or losing the cursor entirely and re-sending the
        /// same window forever, both fail here. The bound holds for any
        /// interleaving, so the test does not depend on the scheduler
        /// reproducing a particular one: a genuinely concurrent run and a
        /// serialised run both satisfy it, and only a broken rotation does not.
        ///
        /// Multi-threaded flavour with `spawn` on purpose: an earlier version
        /// of this test used `join!` on a current-thread runtime and the two
        /// futures did NOT overlap — it passed while exercising nothing.
        ///
        /// # How that was caught, since the same trap is easy to re-enter
        ///
        /// A concurrency test that passes first time deserves suspicion,
        /// because the cheapest way to pass one is not to be concurrent. The
        /// check that separated "passes" from "is evidence" was to probe for
        /// the race's own signature rather than for the assertions: both
        /// handlers reading the same cursor must produce the SAME window, so
        /// **identical windows prove the overlap happened and different ones
        /// prove it did not**. The `join!` version produced different windows,
        /// which is what exposed it as vacuous.
        ///
        /// If you rewrite this test, re-run that probe rather than trusting a
        /// green result — and do not "simplify" it back to `join!` on the
        /// default runtime, which is where it started.
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn concurrent_interests_from_one_peer_cost_at_most_one_round() {
            const PAIRS: usize = 3;
            let h = build_harness("hf-bound-concurrent", 17170, vec![7u8; 64]).await;
            let keys = host_many(&h, 400);
            let hashes = distinct_hashes(&keys);
            let expected: HashSet<u32> = hashes.iter().copied().collect();
            let ids: HashSet<ContractInstanceId> = keys.iter().map(|k| *k.id()).collect();

            let mut covered: HashSet<u32> = HashSet::new();
            for pair in 0..PAIRS {
                let spawn_one = || {
                    let op_manager = Arc::clone(&h.op_manager);
                    let hashes = hashes.clone();
                    let peer = h.old_peer;
                    tokio::spawn(async move {
                        handle_interest_sync_message(
                            &op_manager,
                            peer,
                            InterestMessage::Interests { hashes },
                        )
                        .await
                    })
                };
                let (first, second) = tokio::join!(spawn_one(), spawn_one());

                for (which, joined) in [("first", first), ("second", second)] {
                    match joined.expect("handler task panicked") {
                        Some(InterestMessage::Summaries { entries, .. }) => {
                            assert!(
                                entries.len() <= 64,
                                "pair {pair} {which} reply carried {} entries; the \
                                 per-reply bound must hold regardless of overlap",
                                entries.len()
                            );
                            assert!(summary_bytes_of(&entries) <= 9 * 1024 + h.our_summary.len());
                            covered.extend(entries.iter().map(|e| e.hash));
                        }
                        other => panic!("pair {pair} {which} reply was {other:?}"),
                    }
                }

                // The cursor must still name a contract that exists, not a
                // value torn between the two writers.
                let cursor = h
                    .op_manager
                    .interest_manager
                    .peek_summary_cursor(&h.peer_key_of(h.old_peer))
                    .expect("a fallback reply must leave a cursor");
                assert!(
                    ids.contains(&cursor),
                    "after pair {pair} the cursor is no longer a member of the \
                     shared set — concurrent writers corrupted the rotation \
                     rather than merely duplicating a window"
                );
            }

            assert!(
                covered.len() >= PAIRS * 64,
                "{PAIRS} concurrent pairs advertised only {} distinct contracts; \
                 each pair must advance the rotation by at least one 64-entry \
                 window, so the overlap cost more than the one round the \
                 cursor-advance comment claims",
                covered.len()
            );

            // And the rotation still completes from there.
            for _ in 0..hashes.len().div_ceil(64) {
                match handle_interest_sync_message(
                    &h.op_manager,
                    h.old_peer,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await
                {
                    Some(InterestMessage::Summaries { entries, .. }) => {
                        covered.extend(entries.iter().map(|e| e.hash));
                    }
                    other => panic!("expected full bytes, got {other:?}"),
                }
            }
            assert_eq!(
                covered.len(),
                expected.len(),
                "{} contracts still unadvertised after the concurrent pairs plus \
                 a full sequential cycle",
                expected.difference(&covered).count()
            );
        }

        /// The rotation bounds what we ADVERTISE, never who we consider a
        /// broadcast target.
        ///
        /// Peer interest is registered for every shared contract, including the
        /// ones outside this round's window. Rotating that too would drop the
        /// peer out of the broadcast set for whatever fell outside, converting
        /// a bandwidth bound into missed updates — a correctness bug wearing a
        /// performance fix's clothes.
        ///
        /// This is the most load-bearing test in the change, because
        /// `INTEREST_TTL` is 20 minutes (4 heartbeats) while the new coverage
        /// cycle is ~40-75 minutes. Had the registration loop been moved inside
        /// the window, `sweep_expired_interests` would have started removing
        /// (contract, peer) pairs in steady state for any peer sharing more
        /// than 4 x 64 contracts — silent, and fatal to live fan-out.
        ///
        /// Be precise about what running BOTH forms buys, because it is easy to
        /// overstate: there is exactly ONE registration loop today, shared by
        /// both forms, so any move of it inside the window breaks BOTH cases
        /// and either alone would catch it. The second case is insurance
        /// against a FUTURE per-form split of that loop, not additional
        /// coverage of the code as it stands.
        #[tokio::test]
        async fn bounding_the_reply_does_not_bound_interest_registration() {
            // #5238: run against BOTH wire forms. Under #5155 only the
            // full-bytes reply was windowed, so `old_peer` was the only case
            // where a contract could be registered-but-unadvertised. Now that
            // both are windowed the invariant matters for every peer, and a
            // test that only covers one form would not notice if the
            // registration loop were moved inside the window for the other.
            for (label, peer) in [("full-bytes", 17150u16), ("digests", 17151)] {
                let h =
                    build_harness(&format!("hf-bound-interest-{label}"), peer, vec![7u8; 64]).await;
                let target = if label == "digests" {
                    h.new_peer
                } else {
                    h.old_peer
                };
                let keys = host_many(&h, 200);
                let hashes = distinct_hashes(&keys);

                let reply = handle_interest_sync_message(
                    &h.op_manager,
                    target,
                    InterestMessage::Interests {
                        hashes: hashes.clone(),
                    },
                )
                .await;
                let advertised: HashSet<u32> = match reply {
                    Some(InterestMessage::Summaries { ref entries, .. }) => {
                        entries.iter().map(|e| e.hash).collect()
                    }
                    Some(InterestMessage::SummaryDigests { ref entries, .. }) => {
                        entries.iter().map(|e| e.hash).collect()
                    }
                    other => panic!("{label}: unexpected reply {other:?}"),
                };
                assert!(
                    advertised.len() < hashes.len(),
                    "{label} premise: this round must NOT have advertised \
                     everything, or the test cannot distinguish \
                     registered-for-all from registered-for-the-window"
                );

                let pk = h.peer_key_of(target);
                let unadvertised: Vec<&ContractKey> = keys
                    .iter()
                    .filter(|k| !advertised.contains(&contract_hash(k)))
                    .collect();
                assert!(
                    !unadvertised.is_empty(),
                    "{label} premise: some contract was cut"
                );
                for key in unadvertised {
                    assert!(
                        h.op_manager
                            .interest_manager
                            .get_peer_interest(key, &pk)
                            .is_some(),
                        "{label}: peer interest must be registered for {key} \
                         even though this round's window did not advertise it"
                    );
                }
            }
        }

        /// Control for the test above: the same `Summaries` message, but
        /// carrying OUR bytes, must NOT heal.
        ///
        /// Without this pair, `mismatching_digest_requests_bytes_and_the_heal_
        /// still_fires` would also pass against a handler that healed
        /// unconditionally — which would be a broadcast storm, not a fix.
        #[tokio::test]
        async fn identical_summary_bytes_do_not_heal() {
            let mut h = build_harness("hf-agree-control", 17030, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::Summaries {
                    emitter: crate::message::SummariesEmitter::Other,
                    entries: vec![SummaryEntry {
                        hash,
                        summary_bytes: Some(h.our_summary.clone()),
                    }],
                },
            )
            .await;
            assert!(reply.is_none());
            assert!(
                h.drain_heals().is_empty(),
                "byte-identical summaries must never heal (that is the \
                 property the digest-agreement path inherits)"
            );
        }

        /// The check after a subscribe (#6841) sends one digest, and only to a
        /// peer known to decode it: an unknown version costs neither a message
        /// nor a summarize, and a shed summarize sends nothing rather than a
        /// false "no state".
        #[tokio::test]
        async fn subscribe_state_check_is_one_digest_to_a_capable_peer() {
            use std::sync::atomic::Ordering;

            async fn settle() {
                for _ in 0..50 {
                    tokio::task::yield_now().await;
                }
            }
            let mut h = build_harness("hf-subscribe-check", 17240, vec![5u8; 128]).await;

            spawn_subscribe_state_check(&h.op_manager, h.key, h.old_peer);
            settle().await;
            assert_eq!(h.summary_queries.load(Ordering::Relaxed), 0);

            h.shed_summary_keys.lock().insert(h.key);
            spawn_subscribe_state_check(&h.op_manager, h.key, h.new_peer);
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while h.summary_queries.load(Ordering::Relaxed) == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("premise: the shed summarize ran");
            settle().await;
            assert!(h.notifications.notifications_receiver.try_recv().is_err());

            h.shed_summary_keys.lock().clear();
            spawn_subscribe_state_check(&h.op_manager, h.key, h.new_peer);
            let event = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                h.notifications.notifications_receiver.recv(),
            )
            .await
            .expect("a check must be sent");
            let Some(Either::Right(NodeEvent::SendInterestMessage {
                target,
                message: InterestMessage::SummaryDigests { entries, emitter },
            })) = event
            else {
                panic!("expected a digest message");
            };
            assert_eq!(target, h.new_peer);
            assert_eq!(emitter, crate::message::SummariesEmitter::SubscribeCheck);
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].hash, contract_hash(&h.key));
            assert_eq!(
                entries[0].summary_digest,
                Some(crate::ring::interest::summary_digest(&h.our_summary))
            );
            settle().await;
            assert!(h.notifications.notifications_receiver.try_recv().is_err());
        }

        /// A peer that reports no state for a contract (`summary_digest: None`)
        /// must be handled exactly like a `SummaryEntry { summary_bytes: None }`
        /// — cached summary cleared, no bytes requested, no heal.
        ///
        /// Asking for bytes here would be pointless traffic (there are none),
        /// and healing would push state at a peer that should get it through
        /// the normal subscribe/GET flow.
        #[tokio::test]
        async fn peer_reporting_no_state_is_not_asked_for_bytes() {
            let mut h = build_harness("hf-none", 17040, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);
            let pk = h.peer_key_of(h.new_peer);

            // Seed a stale cached summary so the clear is observable.
            h.op_manager.interest_manager.upsert_peer_summary(
                &h.key,
                &pk,
                StateSummary::from(vec![9u8; 8]),
            );
            assert!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&h.key, &pk)
                    .is_some(),
                "precondition: a cached summary exists"
            );

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    emitter: crate::message::SummariesEmitter::Other,
                    entries: vec![SummaryDigestEntry {
                        hash,
                        summary_digest: None,
                    }],
                },
            )
            .await;

            assert!(
                reply.is_none(),
                "a peer with no state has no bytes to send; requesting them \
                 would be pure round-trip cost. Got {reply:?}"
            );
            assert!(
                h.op_manager
                    .interest_manager
                    .get_peer_summary(&h.key, &pk)
                    .is_none(),
                "a None report must clear our cached summary for the peer, \
                 same as SummaryEntry {{ summary_bytes: None }} does"
            );
            assert!(h.drain_heals().is_empty());
        }

        /// An unknown contract hash must not produce a request.
        ///
        /// Otherwise a peer could make us emit `SummaryRequest` messages for
        /// contracts we have never heard of, and each answer would be an empty
        /// `Summaries` — traffic amplification from nothing.
        #[tokio::test]
        async fn unknown_contract_hash_produces_no_request() {
            let mut h = build_harness("hf-unknown", 17050, vec![5u8; 128]).await;

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    emitter: crate::message::SummariesEmitter::Other,
                    entries: vec![SummaryDigestEntry {
                        hash: contract_hash(&h.key).wrapping_add(1),
                        summary_digest: Some(summary_digest(b"whatever")),
                    }],
                },
            )
            .await;

            assert!(
                reply.is_none(),
                "a hash that resolves to no locally-tracked contract must be \
                 ignored, not turned into a request. Got {reply:?}"
            );
            assert!(h.drain_heals().is_empty());
        }

        /// Two DISTINCT contracts whose 32-bit `contract_hash` collides must
        /// both be considered — dropping the second is permanent silent
        /// divergence.
        ///
        /// # The bug this pins (codex P2)
        ///
        /// The digest arm deduplicated on `entry.hash` alone, first-wins. The
        /// sender emits one entry per CONTRACT, so two contracts colliding on
        /// FNV-1a produce two entries with the SAME hash and different digests
        /// — and the second was silently dropped.
        ///
        /// That is not merely a missed optimisation. With both local summaries
        /// byte-identical (two freshly-seeded contracts, say), the FIRST
        /// entry's digest agrees against BOTH local contracts, so both are
        /// recorded as converged; the second entry, carrying the digest of the
        /// contract that actually diverged, never runs. No `SummaryRequest`
        /// fires, and every subsequent heartbeat repeats the same outcome:
        /// **permanent divergence, invisible**. That is the stale-copy class
        /// `hosting-invariants.md` invariant 1 forbids.
        ///
        /// It was also a REGRESSION rather than a pre-existing gap: the
        /// full-bytes `Summaries` arm has no such dedup and processes every
        /// entry, so this input class worked before hash-first.
        ///
        /// The fix deduplicates on the `(hash, digest)` PAIR, so a same-hash
        /// different-digest entry still runs. It then mismatches at least one
        /// local summary, which asks for the bytes; the full-bytes reply
        /// resolves ALL contracts for the hash and disambiguates.
        #[tokio::test]
        async fn colliding_contract_hashes_do_not_drop_the_second_entry() {
            use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
            use std::collections::HashMap;

            // Find ANY pair of instance ids colliding under FNV-1a.
            //
            // Two subtleties, both learned by getting them wrong:
            //
            // 1. Search for an ARBITRARY colliding pair, not a collision with a
            //    fixed key — the latter needs ~2^32 trials, the birthday bound
            //    for a pair is ~2^16.
            // 2. Vary MORE than 32 bits of the input. FNV-1a's per-byte step
            //    (xor then multiply by an odd prime mod 2^32) is invertible, so
            //    over fixed-length inputs differing only in a 4-byte window it
            //    is a BIJECTION — distinct 32-bit prefixes provably never
            //    collide, and a search over them runs forever finding nothing.
            //    Spreading a multiplied counter across 8 bytes puts the domain
            //    above 2^32 so collisions exist and appear at the birthday rate.
            let (id_a, id_b) = {
                let mut seen: HashMap<u32, [u8; 32]> = HashMap::new();
                let mut found = None;
                for i in 0u64..2_000_000 {
                    let mut raw = [7u8; 32];
                    // Golden-ratio multiply spreads the counter over 64 bits.
                    raw[..8].copy_from_slice(&i.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_le_bytes());
                    let key = ContractKey::from_id_and_code(
                        ContractInstanceId::new(raw),
                        CodeHash::new([1u8; 32]),
                    );
                    let h = contract_hash(&key);
                    if let Some(prev) = seen.insert(h, raw) {
                        if prev != raw {
                            found = Some((prev, raw));
                            break;
                        }
                    }
                }
                found.expect("an FNV-1a collision must exist within 2M candidates")
            };

            let key_a = ContractKey::from_id_and_code(
                ContractInstanceId::new(id_a),
                CodeHash::new([1; 32]),
            );
            let key_b = ContractKey::from_id_and_code(
                ContractInstanceId::new(id_b),
                CodeHash::new([1; 32]),
            );
            assert_ne!(key_a, key_b, "the two contracts must be distinct");
            assert_eq!(
                contract_hash(&key_a),
                contract_hash(&key_b),
                "premise: the two contracts must COLLIDE under contract_hash, \
                 or this test is not exercising the collision path at all"
            );
            let shared_hash = contract_hash(&key_a);

            // Host BOTH on the node. The stand-in handler answers every
            // GetSummaryQuery with the same bytes, so their local summaries are
            // byte-identical — which is what lets one digest agree against both
            // and makes the dropped entry invisible.
            let h = build_harness("hf-collision", 17080, vec![3u8; 64]).await;
            for k in [key_a, key_b] {
                let _ = h.op_manager.ring.host_contract(
                    k,
                    128,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::Other,
                );
                h.op_manager.interest_manager.register_local_hosting(&k);
            }

            let agreeing = summary_digest(&h.our_summary);
            let diverged = summary_digest(b"a genuinely different state");
            assert_ne!(agreeing, diverged);

            // Exactly what a peer hosting both contracts sends: one entry per
            // CONTRACT, both carrying the same (colliding) hash.
            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    emitter: crate::message::SummariesEmitter::Other,
                    entries: vec![
                        SummaryDigestEntry {
                            hash: shared_hash,
                            summary_digest: Some(agreeing),
                        },
                        SummaryDigestEntry {
                            hash: shared_hash,
                            summary_digest: Some(diverged),
                        },
                    ],
                },
            )
            .await;

            match reply {
                Some(InterestMessage::SummaryRequest { hashes }) => {
                    assert!(
                        hashes.contains(&shared_hash),
                        "the diverging entry must provoke a SummaryRequest for \
                         its hash, got {hashes:?}"
                    );
                    assert_eq!(
                        hashes.iter().filter(|x| **x == shared_hash).count(),
                        1,
                        "the hash must still appear at most ONCE — the \
                         collision-inflation bound is independent of the \
                         per-entry dedup and must survive the fix"
                    );
                }
                other => panic!(
                    "the second (diverging) entry was dropped: no SummaryRequest \
                     fired, so this node will report converged forever while the \
                     peer holds different state. Got {other:?}"
                ),
            }
        }

        /// A peer naming ONE hash with many distinct fabricated digests must
        /// not multiply the expensive work (codex P1 on the collision fix).
        ///
        /// # The amplification this bounds
        ///
        /// The collision fix had to dedup on `(hash, digest)` rather than on
        /// hash alone, which was correct — but hash-dedup had been
        /// *incidentally* bounding something else: how many times
        /// `summary_if_hosted_or_in_use` runs. That is a contract-handler round
        /// trip, sequential, on the loop the executor needs responsive. With
        /// pair-dedup and no further bound, one message could name a single
        /// known hash with up to `MAX_SUMMARY_COMPARISONS_PER_MESSAGE` distinct
        /// digests and force that many fetches per matching contract.
        ///
        /// Two mechanisms bound it:
        ///
        /// - a per-message summary cache, so a contract is fetched at most once
        ///   per message however many pairs name it;
        /// - skip-once-requested, so pairs arriving after the hash is already
        ///   on the request list are not processed at all.
        ///
        /// The skip cannot lose a heal: the full-bytes reply already on its way
        /// carries our summaries for ALL contracts matching that hash.
        ///
        /// # What this test does and does NOT discriminate
        ///
        /// Stated because the obvious reading is wrong. Mutation-tested three
        /// ways: removing the cache alone PASSES, removing the skip alone
        /// PASSES, removing BOTH fails at one fetch per pair. So this test
        /// bounds the CONJUNCTION, not either mechanism individually.
        ///
        /// The fixture was 512 pairs until #5238 lowered the per-message
        /// comparison cap to 64; it is now sized just under that cap, so the
        /// cap is still not what this test measures. The amplification factor
        /// it demonstrates shrank with the fixture, but its discrimination did
        /// not: removing both mechanisms still yields one fetch per pair
        /// against an assertion of at most one in total.
        ///
        /// That is not a defect in the test so much as a property of the fix:
        /// each mechanism is independently sufficient for this observable. Only
        /// one digest value can agree with a given local contract (the digest
        /// IS the hash of our summary bytes), so the first fabricated pair
        /// mismatches, arms the skip, and the hash goes inert — which holds the
        /// count to ~1 even with no cache; and the cache holds it to 1 even
        /// with no skip. They are deliberate defence in depth.
        ///
        /// A test that isolated one would need a scenario where the skip cannot
        /// arm (no request fires) yet many pairs still resolve — and pair-dedup
        /// makes that unconstructible, since all `None`-digest pairs for a hash
        /// collapse to one. If a future change makes them separable, split this
        /// test then.
        #[tokio::test]
        async fn many_digests_for_one_hash_do_not_multiply_summary_fetches() {
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-amp", 17090, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);

            // 63 distinct fabricated digests, all naming the ONE hash this
            // node tracks. Every one of them is a real, distinct pair, so
            // pair-dedup does not collapse them.
            let entries: Vec<SummaryDigestEntry> = (0..63u32)
                .map(|i| SummaryDigestEntry {
                    hash,
                    summary_digest: Some(summary_digest(&i.to_le_bytes())),
                })
                .collect();
            let pairs = entries.len();
            assert!(
                pairs < MAX_SUMMARY_COMPARISONS_PER_MESSAGE,
                "premise: stay under the cap so the CAP is not what bounds \
                 this — the cache and the skip must be doing the work"
            );

            let before = h.summary_queries.load(Ordering::Relaxed);
            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    entries,
                    emitter: crate::message::SummariesEmitter::Other,
                },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            // One contract matches this hash, so one fetch is the floor. The
            // bound is what matters: NOT proportional to the pair count.
            assert!(
                fetches <= 1,
                "{pairs} fabricated digests for one hash caused {fetches} \
                 summary fetches; the per-message cache should hold it to at \
                 most one per matching contract. A count near {pairs} means the \
                 cache is gone and a peer can monopolize the contract loop with \
                 a single message."
            );

            // And the divergence is still handled: the hash IS requested.
            match reply {
                Some(InterestMessage::SummaryRequest { hashes }) => {
                    assert_eq!(
                        hashes,
                        vec![hash],
                        "the hash must be requested exactly once — bounding the \
                         work must not cost the request, and must not let \
                         {pairs} pairs inflate it either"
                    );
                }
                other => panic!(
                    "fabricated digests all mismatch our summary, so the bytes \
                     must be requested; got {other:?}"
                ),
            }
        }

        /// Processing many DISTINCT locally-hosted hashes must not accumulate
        /// their summaries (codex P1, round 3).
        ///
        /// # The retention this bounds
        ///
        /// The local-summary cache holds OWNED `StateSummary` clones. Scoped to
        /// the MESSAGE, it retained one per matched contract until the whole
        /// message finished — so a peer naming many distinct hashes it knows we
        /// host accumulates (matched contracts x summary size). At the
        /// per-message cap with River-scale summaries (~33 KB) that is hundreds
        /// of MB from a single message: the large-value retention class
        /// `contract/executor.rs` byte-bounds its own summary cache for.
        ///
        /// Scoping the cache to the CURRENT hash bounds retention to one hash's
        /// contract set. This test asserts that directly through the peak cache
        /// size, rather than through a fetch count — fetches and retention are
        /// different quantities and only the latter is the OOM risk.
        ///
        /// Note the peak is asserted, not the final size: a cache that grew and
        /// was cleared only at the END of the message would leave a final size
        /// of ~0 while having held everything at once.
        #[tokio::test]
        async fn distinct_hashes_do_not_accumulate_cached_summaries() {
            use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

            let h = build_harness("hf-retain", 17100, vec![5u8; 128]).await;

            // 64 contracts this node hosts, each with its own distinct hash.
            let mut hashes = Vec::new();
            for i in 0u8..64 {
                let k = ContractKey::from_id_and_code(
                    ContractInstanceId::new([i.wrapping_add(100); 32]),
                    CodeHash::new([i; 32]),
                );
                let _ = h.op_manager.ring.host_contract(
                    k,
                    128,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::Other,
                );
                h.op_manager.interest_manager.register_local_hosting(&k);
                hashes.push(contract_hash(&k));
            }
            hashes.sort_unstable();
            hashes.dedup();
            assert!(
                hashes.len() >= 32,
                "premise: the fixture needs many DISTINCT hashes to accumulate, \
                 got {} — if they collided this tests the wrong thing",
                hashes.len()
            );

            crate::config::GlobalTestMetrics::reset();

            // One entry per hash, each digest divergent so every hash resolves
            // and caches its contract's summary.
            let entries: Vec<SummaryDigestEntry> = hashes
                .iter()
                .map(|hash| SummaryDigestEntry {
                    hash: *hash,
                    summary_digest: Some(summary_digest(b"divergent")),
                })
                .collect();

            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    entries,
                    emitter: crate::message::SummariesEmitter::Other,
                },
            )
            .await;

            let peak = crate::config::GlobalTestMetrics::summary_cache_peak();
            assert!(
                peak <= 4,
                "the local-summary cache peaked at {peak} entries across \
                 {} distinct hashes. It must be bounded by ONE hash's contract \
                 set (1 here), not by how many hashes a peer names — a peak \
                 tracking the hash count means owned summary clones accumulate \
                 for the whole message, which is hundreds of MB at the cap with \
                 real summaries.",
                hashes.len()
            );
        }

        /// INTERLEAVED hashes must cost the same as grouped ones — the
        /// receiver's work must not depend on the order the peer chose.
        ///
        /// # The finding this pins (codex P1, round 4)
        ///
        /// Three earlier findings on this arm were all the same root cause:
        /// with entries walked in WIRE ORDER, a peer choosing an interleaving
        /// (A, B, A, B, ...) forced the per-hash summary cache to clear and
        /// refetch on every revisit, reopening the CPU bound the cache was
        /// added to close.
        ///
        /// A prior comment argued this was impossible because "the skip arms
        /// after a hash's first mismatch, so the hash goes inert". **That
        /// argument was false.** `DigestVerdict::Agree` does not set
        /// `needs_bytes` — only the `NeedBytes` arm does — so a round of
        /// NON-ARMING entries (agreements, or a `None` digest) leaves every
        /// hash live and revisitable. The reasoning held for mismatching pairs
        /// and was wrongly generalised to all pairs.
        ///
        /// The fix groups entries by hash before any work, so ordering is not
        /// the peer's to choose. This test asserts that property directly: the
        /// same entries interleaved must cost ~one fetch per contract, not one
        /// per pair.
        #[tokio::test]
        async fn interleaved_hashes_cost_the_same_as_grouped_ones() {
            use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
            use std::sync::atomic::Ordering;

            let h = build_harness("hf-interleave", 17110, vec![5u8; 128]).await;

            // 21 hosted contracts, each its own hash. Sized so that the three
            // interleaved rounds below total 63 entries — just under #5238's
            // 64-entry per-message comparison cap, which must not be what
            // bounds this test (it was 32 contracts / 96 entries before that
            // cap existed).
            let mut hashes = Vec::new();
            for i in 0u8..21 {
                let k = ContractKey::from_id_and_code(
                    ContractInstanceId::new([i.wrapping_add(160); 32]),
                    CodeHash::new([i.wrapping_add(3); 32]),
                );
                let _ = h.op_manager.ring.host_contract(
                    k,
                    128,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::Other,
                );
                h.op_manager.interest_manager.register_local_hosting(&k);
                hashes.push(contract_hash(&k));
            }
            hashes.sort_unstable();
            hashes.dedup();
            let n = hashes.len();
            assert!(n >= 12, "premise: need many distinct hashes, got {n}");

            // Three INTERLEAVED rounds, and the SHAPES matter — this is where
            // a first attempt at this test went wrong. A round of MISMATCHING
            // digests arms the skip on its first visit, after which the hash is
            // inert and never revisited, so a fixture built only from
            // fabricated digests costs ~one visit per hash even in wire order
            // and cannot detect the bug at all.
            //
            // The revisitable rounds are the NON-ARMING ones: `Agree` (digest
            // equals our summary's) and `PeerHasNoState` (`None`). Neither sets
            // `needs_bytes`, so neither arms the skip. Pair dedup means there is
            // exactly ONE distinct non-arming pair of each kind per hash — the
            // agreeing digest has only one possible value, and so does `None` —
            // which also bounds the real-world amplification to ~3 visits per
            // hash rather than the pair count.
            let agreeing = summary_digest(&h.our_summary);
            let mut entries = Vec::new();
            for hash in &hashes {
                entries.push(SummaryDigestEntry {
                    hash: *hash,
                    summary_digest: Some(agreeing),
                });
            }
            for hash in &hashes {
                entries.push(SummaryDigestEntry {
                    hash: *hash,
                    summary_digest: None,
                });
            }
            for hash in &hashes {
                entries.push(SummaryDigestEntry {
                    hash: *hash,
                    summary_digest: Some(summary_digest(&hash.to_le_bytes())),
                });
            }
            assert!(
                entries.len() < MAX_SUMMARY_COMPARISONS_PER_MESSAGE,
                "premise: stay under the cap so the CAP is not what bounds this"
            );

            let before = h.summary_queries.load(Ordering::Relaxed);
            let _ = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    entries,
                    emitter: crate::message::SummariesEmitter::Other,
                },
            )
            .await;
            let fetches = h.summary_queries.load(Ordering::Relaxed) - before;

            // One contract per hash, so `n` fetches is the content-determined
            // floor. Without grouping this is ~4n (one per round per hash).
            assert!(
                fetches <= n,
                "interleaving {n} hashes over 3 non-arming rounds caused \
                 {fetches} summary \
                 fetches; grouping should hold it to at most {n} — one per \
                 contract. A count scaling with the ROUND COUNT means the peer's \
                 chosen ordering still drives our work."
            );
        }

        /// Repeated hashes must be free: a peer that names the same contract
        /// 20 times must provoke exactly ONE entry in the request.
        ///
        /// Entry count is deliberately kept UNDER
        /// [`MAX_SUMMARY_COMPARISONS_PER_MESSAGE`] so the handler's over-cap
        /// rotation is the identity and this test is deterministic. The
        /// over-cap behaviour is the sibling test below; separating them is
        /// what lets BOTH have hard assertions.
        ///
        /// History: this test previously mixed the two concerns — 5,064
        /// entries against a 256 cap — so its outcome depended on where the
        /// random rotation landed, and its `None` arm was an unconditional
        /// pass. It therefore asserted nothing in roughly 94% of runs, and
        /// `GlobalRng` is unseeded in a plain `#[tokio::test]`, so which runs
        /// those were varied per invocation.
        #[tokio::test]
        async fn repeated_digest_hashes_are_deduplicated() {
            let h = build_harness("hf-dedup", 17060, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);

            let mut entries = vec![
                SummaryDigestEntry {
                    hash,
                    summary_digest: Some(summary_digest(b"divergent")),
                };
                20
            ];
            // A short tail of unknown hashes, still under the cap. Sized to 63
            // entries in total: #5238 lowered the per-message comparison cap to
            // 64, and going over it would reintroduce exactly the
            // rotation-dependent flakiness the History note below describes.
            for i in 0..43u32 {
                entries.push(SummaryDigestEntry {
                    hash: hash.wrapping_add(i + 1),
                    summary_digest: Some(summary_digest(b"divergent")),
                });
            }
            assert!(
                entries.len() < MAX_SUMMARY_ENTRIES_PER_MESSAGE,
                "premise: the fixture must stay under the ENTRY ceiling so no \
                 rotation occurs and this test is deterministic. Anchored to the \
                 ceiling rather than to MAX_SUMMARY_COMPARISONS_PER_MESSAGE \
                 because since #5338 that is the constant the rotation triggers \
                 on — the two were the same number before, so the old anchor \
                 held for the wrong reason"
            );

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    entries,
                    emitter: crate::message::SummariesEmitter::Other,
                },
            )
            .await;

            match reply {
                Some(InterestMessage::SummaryRequest { hashes }) => {
                    assert_eq!(
                        hashes.iter().filter(|h| **h == hash).count(),
                        1,
                        "a hash repeated 20 times must appear in the request \
                         exactly once — repetition must buy the sender nothing"
                    );
                    assert_eq!(
                        hashes.len(),
                        1,
                        "only the one locally-tracked contract may be \
                         requested; the 43 unknown hashes resolve to nothing"
                    );
                }
                other => panic!(
                    "a divergent digest for a tracked contract must provoke a \
                     SummaryRequest, got {other:?}"
                ),
            }
        }

        /// A massively over-cap digest message must stay bounded and must not
        /// panic, and the request it provokes must never exceed the cap.
        ///
        /// `GlobalRng` is seeded explicitly: the handler rotates its processing
        /// window by a random offset when the cap binds, and an unseeded
        /// `#[tokio::test]` falls back to `rand::rng()` (config.rs), making the
        /// outcome vary per invocation. Any test that depends on rotation or
        /// sampling must seed.
        #[tokio::test]
        async fn over_cap_digest_message_stays_bounded() {
            // Guarded, like the two rotation tests. This was the last bare
            // `set_seed` in the file: it pins THREAD_SEED, THREAD_RNG and
            // THREAD_INDEX and never cleared them, on the success path as well
            // as on panic. That is the cross-test-interference class
            // `.claude/rules/bug-prevention-patterns.md` records from #5314,
            // which plain `cargo test` can see and `cargo nextest` structurally
            // cannot.
            let _seed = crate::config::GlobalRng::seed_guard(0x0496_5CA9);
            let h = build_harness("hf-cap", 17065, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);

            // #5238: the KNOWN hash is INTERLEAVED through the unknowns, once
            // every 32 entries, not appended as a block.
            //
            // Without a known hash at all, nothing resolves, the
            // `SummaryRequest` arm below is unreachable and this degenerates
            // into a no-panic smoke test — tolerable when the cap was 4,096 of
            // 6,096 entries, much less so now that only 64 are processed.
            //
            // Appending it as a block does not work either, and the reason is
            // worth recording because it is not the obvious probability
            // argument: pair dedup collapses every copy of the known hash to a
            // SINGLE pair, so a 2,000-entry block still contributes one, and
            // the scan stops after 64 DISTINCT pairs. A rotation landing
            // anywhere in the ~6,000 unknowns therefore fills its quota long
            // before reaching the block. Measured: it missed outright under the
            // seeded rotation. Interleaving at a period below the cap puts a
            // copy inside every possible 64-entry window, so inclusion is
            // structural rather than probabilistic.
            let mut entries = Vec::new();
            for i in 0..(MAX_SUMMARY_HASHES_PER_MESSAGE as u32 + 2_000) {
                entries.push(SummaryDigestEntry {
                    hash: hash.wrapping_add(i + 1),
                    summary_digest: Some(summary_digest(b"divergent")),
                });
                if i % 32 == 0 {
                    entries.push(SummaryDigestEntry {
                        hash,
                        summary_digest: Some(summary_digest(b"divergent")),
                    });
                }
            }
            assert!(
                entries.len() > MAX_SUMMARY_COMPARISONS_PER_MESSAGE,
                "premise: the fixture must EXCEED the cap, or the bound below \
                 is not being exercised"
            );

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryDigests {
                    entries,
                    emitter: crate::message::SummariesEmitter::Other,
                },
            )
            .await;

            // The known hash MUST come back, and it must come back alone.
            //
            // The interleaved shape is what makes this a real assertion rather
            // than a no-panic smoke test. The ~6,096 unknown hashes resolve to
            // nothing whatever the peer does, so before the known hash was
            // introduced this arm was unreachable and the bound assertion ran
            // against an empty set.
            //
            // Inclusion is STRUCTURAL, not probabilistic — see the fixture
            // construction above. The known hash is interleaved at a period
            // below the 64-distinct-pair scan, so a copy falls inside every
            // possible window and no rotation offset can miss it. The obvious
            // alternative, appending the copies as one contiguous block, does
            // NOT work: pair dedup collapses them to a single pair and the scan
            // stops after 64 DISTINCT pairs, so a rotation landing anywhere in
            // the unknowns fills its quota long before reaching the block. That
            // is a near-certainty rather than a low probability, and it failed
            // on the first run rather than flaking.
            //
            // Pair dedup still does the other half of the work: all copies of
            // the known hash share one (hash, digest) pair, so the reply can
            // name it at most once however the rotation lands.
            //
            // What this test is NOT: a regression pin for #5238. Under a full
            // revert to the 4,096 cap the fixture still exceeds it, the known
            // hash is still found by the same gap argument, and the reply is
            // still `vec![hash]` — so it passes either way. It is a repair of a
            // previously VACUOUS test, which is worth having on its own terms,
            // but the bound on this change is pinned by the five tests that do
            // fail on a targeted revert. Do not count this one among them.
            match reply {
                Some(InterestMessage::SummaryRequest { hashes }) => {
                    assert!(
                        hashes.len() <= MAX_SUMMARY_COMPARISONS_PER_MESSAGE,
                        "the request must stay bounded by \
                         MAX_SUMMARY_COMPARISONS_PER_MESSAGE, got {}",
                        hashes.len()
                    );
                    assert_eq!(
                        hashes,
                        vec![hash],
                        "an over-cap message must still answer for the one \
                         contract this node tracks, and must not let 6,096 \
                         unknown hashes inflate the reply"
                    );
                }
                other => panic!(
                    "the known hash must provoke a bounded SummaryRequest; got \
                     {other:?}"
                ),
            }
        }

        /// A `SummaryRequest` naming a huge hash list must not produce an
        /// unbounded reply, and must only ever name contracts we already
        /// track.
        #[tokio::test]
        async fn summary_request_reply_is_bounded_and_scoped_to_known_contracts() {
            let h = build_harness("hf-req-bound", 17070, vec![5u8; 128]).await;
            let hash = contract_hash(&h.key);
            let mut hashes: Vec<u32> = (0..10_000u32).map(|i| hash.wrapping_add(i + 1)).collect();
            hashes.insert(0, hash);

            let reply = handle_interest_sync_message(
                &h.op_manager,
                h.new_peer,
                InterestMessage::SummaryRequest { hashes },
            )
            .await;

            match reply {
                Some(InterestMessage::Summaries { entries, .. }) => {
                    assert_eq!(
                        entries.len(),
                        1,
                        "only the one contract this node actually tracks may be \
                         answered — a peer must not be able to enumerate or \
                         inflate the reply with hashes we know nothing about"
                    );
                    assert_eq!(entries[0].hash, hash);
                }
                other => panic!("expected Summaries for the one known hash, got {other:?}"),
            }
        }

        /// Source pin: production code must never construct
        /// `InterestMessage::Summaries` directly — only through
        /// [`full_summaries_message`], which records the summary bytes it puts
        /// on the wire.
        ///
        /// The whole #4965 falsifier is the reading "`summary_full_bytes() == 0`
        /// means not one summary byte was sent". A construction site that
        /// bypassed the constructor would not make that reading untested — it
        /// would make it FALSE, while every test in this PR stayed green. The
        /// counter is the only thing standing between "we measured the win" and
        /// "we assumed it".
        ///
        /// Scoped to the production halves of the two files that build these
        /// messages, cut at their test modules so the test fixtures below
        /// (which legitimately build `Summaries` by hand to feed the handler)
        /// do not trip it.
        #[test]
        fn no_uninstrumented_full_summaries_construction() {
            // `node.rs`'s FIRST `#[cfg(test)]` is near the top of the file, so
            // cutting there would truncate the production code this pin exists
            // to scan and pass vacuously. Cut at the outer `mod tests` instead.
            let node_src = include_str!("node.rs");
            let node_prod = &node_src[..node_src
                .find("\n#[cfg(test)]\nmod tests {")
                .expect("node.rs outer test module not found")];
            assert!(
                node_prod.contains("fn handle_interest_sync_message("),
                "the production slice must actually contain the handler — if \
                 this fails the cut point moved and the scan below is vacuous"
            );

            let update_src = include_str!("operations/update.rs");
            let update_prod = &update_src[..update_src
                .find("\n#[cfg(test)]")
                .unwrap_or(update_src.len())];

            // The constructor itself is the one legitimate construction site.
            let ctor = node_prod
                .find("pub(crate) fn full_summaries_message(")
                .expect("full_summaries_message constructor not found");
            let ctor_end = ctor
                + node_prod[ctor..]
                    .find("\n}\n")
                    .expect("constructor body end not found");

            for (name, src, allowed) in [
                ("node.rs", node_prod, Some((ctor, ctor_end))),
                ("operations/update.rs", update_prod, None),
            ] {
                let needle = concat!("InterestMessage::Summaries", " {");
                let mut from = 0usize;
                let mut constructions = 0usize;
                while let Some(off) = src[from..].find(needle) {
                    let at = from + off;
                    from = at + needle.len();

                    // Skip MATCH PATTERNS. `InterestMessage::Summaries { .. }`
                    // reads identically whether it destructures or constructs,
                    // and the handler necessarily matches on it. A pattern is
                    // followed by `=>` after its closing brace; a construction
                    // is not.
                    let Some(close) = src[at..].find('}') else {
                        continue;
                    };
                    let after = src[at + close + 1..].trim_start();
                    if after.starts_with("=>") {
                        continue;
                    }

                    constructions += 1;
                    let inside_ctor = allowed.is_some_and(|(a, b)| at >= a && at <= b);
                    assert!(
                        inside_ctor,
                        "{name} constructs `InterestMessage::Summaries` outside \
                         `full_summaries_message` (byte offset {at}). Route it \
                         through the constructor: an uninstrumented site makes \
                         `summary_full_bytes() == 0` mean nothing, silently."
                    );
                }

                // Positive control: node.rs MUST contain the one legitimate
                // construction. Without this the scan passes vacuously if the
                // needle or the pattern-skip ever stops matching anything.
                if allowed.is_some() {
                    assert_eq!(
                        constructions, 1,
                        "expected exactly one `InterestMessage::Summaries` \
                         construction in {name} (inside full_summaries_message); \
                         found {constructions}. Zero means this scan is vacuous."
                    );
                }
            }
        }

        /// Source pin: the `SummaryRequest` arm must build its reply as a plain
        /// `InterestMessage::Summaries`, NEVER through
        /// `summaries_reply_for_peer`.
        ///
        /// Routing it through the encoding chooser would answer a request FOR
        /// BYTES with more digests, and the two sides would ping-pong
        /// (digests → request → digests → …) forever. Behavioural coverage
        /// exists above, but only for the one shape a test can construct; this
        /// pins the decision itself.
        #[test]
        fn summary_request_reply_is_always_full_bytes() {
            let src = include_str!("node.rs");
            let arm = src
                .find("InterestMessage::SummaryRequest { hashes } => {")
                .expect("SummaryRequest arm not found");
            // End at the NEXT arm, not at a later one: the arms between
            // would drag their own `summaries_reply_for_peer` into the window
            // and make the negative assertion below fire on innocent code.
            let end = src[arm..]
                .find("InterestMessage::ChangeInterests { added, removed } => {")
                .expect("end of SummaryRequest arm not found");
            let body = &code_only(&src[arm..arm + end]);
            assert!(
                body.contains("get_matching_contracts"),
                "window extraction is off — the SummaryRequest arm body should \
                 contain its get_matching_contracts lookup"
            );
            assert!(
                body.contains("full_summaries_message("),
                "the SummaryRequest arm must reply through \
                 full_summaries_message — the instrumented full-bytes \
                 constructor"
            );
            // Every entry point to the encoding CHOICE, not just the original
            // one. #5155 split `summaries_reply_for_peer` into
            // `summary_reply_form` + `summaries_reply_in_form`, and neither new
            // name is a substring of the old one — so a future edit routing
            // this arm through the split pair would reintroduce the
            // digests → request → digests loop with this pin still green.
            for banned in [
                "summaries_reply_for_peer",
                "summary_reply_form",
                "summaries_reply_in_form",
            ] {
                assert!(
                    !body.contains(banned),
                    "the SummaryRequest arm must NOT route through {banned}: \
                     answering a request for bytes with digests loops the \
                     exchange (digests → request → digests → …)"
                );
            }
        }

        /// Source pin: the `SummaryDigests` arm must reach the heal through the
        /// SHARED `emit_stale_peer_syncs`, and must not grow its own emission.
        ///
        /// A second copy of the heal path is how "hash-first traded bandwidth
        /// for convergence" happens: the copies drift, the digest arm loses a
        /// guard (the ban check, the budget, the targeting), and nothing fails
        /// until production.
        #[test]
        fn digest_arm_shares_the_single_heal_path() {
            let src = include_str!("node.rs");
            let arm = src
                .find("InterestMessage::SummaryDigests { entries, .. } => {")
                .expect("SummaryDigests arm not found");
            let end = src[arm..]
                .find("InterestMessage::SummaryRequest { hashes } => {")
                .expect("end of SummaryDigests arm not found");
            let body = &code_only(&src[arm..arm + end]);
            assert!(
                body.contains(
                    "emit_stale_peer_syncs(op_manager, source, peer_key.as_ref(), stale_contracts)"
                ),
                "the SummaryDigests arm must delegate healing to the shared \
                 emit_stale_peer_syncs"
            );
            assert!(
                !body.contains("stale_peer_sync_event("),
                "the SummaryDigests arm must not construct heal events itself \
                 — a second emission path drifts from the shared one and \
                 loses its ban check / budget / targeting guards"
            );
            assert!(
                !body.contains("NodeEvent::BroadcastStateChange"),
                "a heal from the digest arm must never become an \
                 all-subscriber fan-out (#3791/#3796)"
            );
            assert!(
                body.contains("summary_indicates_stale_peer"),
                "the SummaryDigests arm must RUN the staleness predicate on \
                 agreement rather than assume its answer — the assumption \
                 ('identical summaries are never stale') is a property of the \
                 predicate, and baking it in here is how a digest match would \
                 come to short-circuit a real heal"
            );
            assert!(
                body.contains("record_summary_comparison"),
                "the digest-agreement path must still record the #4965 \
                 identical/differing comparison, or the telemetry that \
                 justifies this change stops being able to measure it"
            );
        }

        /// The R4b agreement-rate instrument (#5153), driven through the REAL
        /// receive arm.
        ///
        /// R4b would swap the proactive summary notification's full summary
        /// bytes for a 21-byte digest, and that trade wins or loses entirely on
        /// `p`, the agreement rate ON THAT LEG. The fleet-wide rate cannot
        /// answer it: comparisons are per ENTRY, and a notification carries
        /// 1.000 entries/message against the heartbeat's 222.97, so a 99.73%
        /// aggregate is essentially the heartbeat's population.
        ///
        /// The measurement is possible today only because a notification
        /// already arrives here as a single-entry FULL-BYTES `Summaries` and
        /// this arm already performs the comparison a digest would have made.
        /// These tests live at the handler level rather than on `OutboundMix`
        /// because a unit test on the counter cannot tell a live discriminator
        /// from a constant: only driving the real arm can, and what it asserts
        /// on is the rollup body production telemetry would actually ship.
        mod r4b_single_entry_instrument {
            use super::*;

            /// Feed one full-bytes `Summaries` message and return the rollup
            /// body the node would emit for the window.
            async fn report(
                h: &Harness,
                peer: SocketAddr,
                entries: Vec<SummaryEntry>,
            ) -> serde_json::Value {
                handle_interest_sync_message(
                    &h.op_manager,
                    peer,
                    InterestMessage::Summaries {
                        emitter: crate::message::SummariesEmitter::Other,
                        entries,
                    },
                )
                .await;
                h.op_manager.outbound_mix.rollup_body_for_test()
            }

            fn count(body: &serde_json::Value, key: &str) -> u64 {
                body.get(key)
                    .and_then(|v| v.as_u64())
                    .unwrap_or_else(|| panic!("rollup body must carry `{key}`"))
            }

            /// A summary entry for `key` carrying `summary`.
            fn entry_for(key: &ContractKey, summary: &[u8]) -> SummaryEntry {
                SummaryEntry {
                    hash: contract_hash(key),
                    summary_bytes: Some(summary.to_vec()),
                }
            }

            /// A SINGLE-entry message's comparison lands in both the total and
            /// the single-entry bucket; a MULTI-entry one lands in the total
            /// only.
            ///
            /// The two halves are the whole instrument. Only the second can
            /// fail if the discriminator is replaced by a constant `true`, and
            /// only the first if it is replaced by `false` — the realistic
            /// mutations, since either is one token. Asserting the multi-entry
            /// message adds EXACTLY nothing to the single bucket (rather than
            /// merely less) is what stops that bucket from quietly measuring
            /// something other than message shape.
            #[tokio::test]
            async fn message_shape_decides_which_bucket_an_agreement_lands_in() {
                let ours = vec![4u8; 64];
                let h = build_harness("r4b-shape", 17300, ours.clone()).await;
                // A second locally-hosted, summarizable contract, so the
                // multi-entry message is genuinely multi-CONTRACT rather than a
                // repeat the per-message dedup would collapse.
                let second = host_many(&h, 1);
                let hashes = distinct_hashes(&[h.key, second[0]]);
                assert_eq!(hashes.len(), 2, "premise: two distinct advertised hashes");

                // SINGLE entry, agreeing.
                let body = report(&h, h.new_peer, vec![entry_for(&h.key, &ours)]).await;
                assert_eq!(
                    count(&body, "summary_entries_identical"),
                    1,
                    "premise: the fixture must produce a real two-sided \
                     agreement, or neither bucket is under test"
                );
                assert_eq!(
                    count(&body, "summary_entries_identical_single"),
                    1,
                    "a single-entry `Summaries` IS the notification leg's shape \
                     — its agreement must reach the single-entry bucket, or \
                     `p` reads as zero and R4b looks unbuildable"
                );

                // MULTI entry, both agreeing. Counters are cumulative over the
                // window, so the deltas are what matter.
                let body = report(
                    &h,
                    h.new_peer,
                    vec![entry_for(&h.key, &ours), entry_for(&second[0], &ours)],
                )
                .await;
                assert_eq!(
                    count(&body, "summary_entries_identical"),
                    3,
                    "premise: both entries of the multi-entry message must \
                     resolve to a locally-interested, summarizable contract, \
                     or the multi-entry case is not actually exercised"
                );
                assert_eq!(
                    count(&body, "summary_entries_identical_single"),
                    1,
                    "a MULTI-entry message is heartbeat-shaped and must add \
                     nothing to the single-entry bucket — a bucket that grows \
                     here is counting comparisons, not message shape, and `p` \
                     silently becomes the fleet-wide rate the instrument \
                     exists because it cannot use"
                );
            }

            /// The same split applies to DISAGREEMENT, which is `p`'s
            /// denominator.
            ///
            /// Without it a low single-entry agreement COUNT and a low
            /// single-entry comparison VOLUME are indistinguishable — the ratio
            /// would have a numerator and no denominator.
            #[tokio::test]
            async fn message_shape_decides_which_bucket_a_disagreement_lands_in() {
                let ours = vec![4u8; 64];
                let theirs = vec![9u8; 64];
                let h = build_harness("r4b-shape-diff", 17310, ours.clone()).await;
                let second = host_many(&h, 1);

                let body = report(&h, h.new_peer, vec![entry_for(&h.key, &theirs)]).await;
                assert_eq!(count(&body, "summary_entries_differing"), 1);
                assert_eq!(
                    count(&body, "summary_entries_differing_single"),
                    1,
                    "the notification leg's disagreements are `p`'s denominator"
                );

                let body = report(
                    &h,
                    h.new_peer,
                    vec![entry_for(&h.key, &theirs), entry_for(&second[0], &theirs)],
                )
                .await;
                assert_eq!(count(&body, "summary_entries_differing"), 3);
                assert_eq!(
                    count(&body, "summary_entries_differing_single"),
                    1,
                    "a multi-entry message must add nothing to the \
                     single-entry denominator"
                );

                // The per-contract attribution carries the subset too, which is
                // what separates "a few non-converging contracts" (structural
                // `p` = 0) from "the leg disagrees in general".
                let listed = body
                    .get("summary_differing_contracts")
                    .and_then(|v| v.as_array())
                    .expect("summary_differing_contracts must be an array");
                let mine = listed
                    .iter()
                    .find(|e| {
                        e.get("contract").and_then(|v| v.as_str())
                            == Some(h.key.id().to_string().as_str())
                    })
                    .expect("the diverging contract must be named");
                assert_eq!(mine.get("count").and_then(|v| v.as_u64()), Some(2));
                assert_eq!(
                    mine.get("single_count").and_then(|v| v.as_u64()),
                    Some(1),
                    "per-contract attribution must carry the notification-leg \
                     subset, not just the total"
                );
            }

            /// Every `OutboundMix` summary-observation call in this file passes
            /// the message-shape discriminator, and there are exactly as many
            /// such call sites as this pin knows about.
            ///
            /// The behavioural tests above cover the two-sided sites. They
            /// cannot reach the ONE-SIDED sites, which need a contract this node
            /// is interested in but cannot summarize — so a future edit could
            /// hard-code `false` there and stay green. This pin closes that gap,
            /// and fails on a NEW call site too, which is the case that would
            /// otherwise silently under-count.
            ///
            /// Two scoping rules make it non-vacuous, and both were needed:
            ///
            /// * Comments are stripped (`code_only`) — the prose around these
            ///   call sites names `single_entry` repeatedly, so a
            ///   comment-inclusive scan would pass with the argument deleted.
            /// * The scan stops at the test module — otherwise the needles below
            ///   match THEMSELVES (string literals survive `code_only`), which
            ///   is how a self-matching pin comes to count its own text as
            ///   evidence. Confirmed by observation: the unscoped version found
            ///   6 sites, not 4.
            #[test]
            fn every_summary_observation_passes_the_message_shape() {
                const TEST_MOD: &str = "\n#[cfg(test)]\nmod tests {";
                let whole = include_str!("node.rs");
                let production_end = whole
                    .find(TEST_MOD)
                    .expect("the test module anchor must still exist — update this pin");
                let src = code_only(&whole[..production_end]);
                let sites: Vec<usize> = [
                    "outbound_mix.record_summary_comparison(",
                    "outbound_mix.record_summary_one_sided(",
                ]
                .iter()
                .flat_map(|needle| {
                    src.match_indices(needle)
                        .map(|(i, m)| i + m.len())
                        .collect::<Vec<_>>()
                })
                .collect();
                // THREE, not four: the `Summaries` arm's two (comparison +
                // one-sided) and the `SummaryDigests` arm's one (comparison
                // only). The digest arm's one-sided recording was REMOVED as a
                // double count (#5153 review F2), and this count is what will
                // notice if it comes back — it did notice when the fix landed.
                assert_eq!(
                    sites.len(),
                    3,
                    "expected 3 summary-observation call sites (two on the \
                     full-bytes `Summaries` arm, one on `SummaryDigests`); found \
                     {}. A NEW site must pass the message-shape discriminator \
                     too, and a new one-sided recording on the digest arm is the \
                     #5153 F2 double count returning",
                    sites.len()
                );
                let mut full_bytes_legs = 0;
                let mut digest_legs = 0;
                for start in sites {
                    // Bound the window at the call's closing `);` so a match
                    // cannot come from the NEXT call site's arguments.
                    let end = src[start..]
                        .find(");")
                        .map(|off| start + off)
                        .expect("a call site must have a closing `);`");
                    let args = &src[start..end];
                    assert!(
                        args.contains("single_entry"),
                        "a summary-observation call site does not pass the \
                         message-shape discriminator; its args were: {args}"
                    );
                    // The LEG matters as much as the shape: a digest-leg
                    // observation labelled full-bytes silently merges churn
                    // traffic into the R4b population (#5153 review F1), and
                    // both spellings contain `single_entry`, so the assertion
                    // above cannot tell them apart.
                    if args.contains("SummaryObservation::full_bytes(") {
                        full_bytes_legs += 1;
                    } else if args.contains("SummaryObservation::digest(") {
                        digest_legs += 1;
                    } else {
                        panic!(
                            "a summary-observation call site names neither leg \
                             constructor, so which population it lands in is \
                             unpinned; its args were: {args}"
                        );
                    }
                }
                assert_eq!(
                    (full_bytes_legs, digest_legs),
                    (2, 1),
                    "expected 2 full-bytes-leg sites and 1 digest-leg site; a \
                     digest observation recorded as full-bytes would fold \
                     churn-leg traffic into the notification population `p` is \
                     computed over"
                );
            }

            /// THE TWO PROPERTIES THIS WHOLE INSTRUMENT RESTS ON (#5153 review F4).
            ///
            /// `p` is read off single-entry FULL-BYTES `Summaries`, and that is a
            /// proxy for "this is a notification" only while both of these hold:
            ///
            /// 1. A notification ships **full bytes unconditionally** — it must
            ///    not consult the hash-first version gate. If it did, the
            ///    pre-R4b full-bytes buckets would silently go quiet AND the
            ///    claim "a digest single is provably not a notification" would
            ///    INVERT, with every test still green.
            /// 2. A notification is **single-entry** — one contract per send. If
            ///    notifications were ever batched (plausible: coalescing work is
            ///    already in this tree), they would leave the single-entry
            ///    population entirely and `p` would silently become the
            ///    agreement rate of whatever failed to batch.
            ///
            /// Both are true today, verified from code and field: the emitter
            /// calls `full_summaries_message(vec![...], Notification)` with no
            /// reference to the gate, and the field shows mean 41,642 B/msg with
            /// entries exactly equal to msgs and **no rollup anywhere reporting
            /// `max_entries > 1`**. So multi-entry false negatives are impossible
            /// today rather than merely unobserved.
            ///
            /// Neither was pinned. This mirrors
            /// `summary_request_reply_is_always_full_bytes`, which pins exactly
            /// this shape for the request-reply arm — and note that
            /// `no_uninstrumented_full_summaries_construction` does NOT cover it:
            /// that forces `Summaries` through the instrumented constructor but
            /// says nothing about a site switching to the digest gate.
            #[test]
            fn notification_leg_is_always_full_bytes_and_single_entry() {
                let src = include_str!("operations/update.rs");
                let f = src
                    .find("pub(crate) async fn send_proactive_summary_notification(")
                    .expect("notification emitter not found — update this pin");
                // Bound at the next top-level `pub(crate)` item so a sibling's
                // gate usage cannot satisfy or trip the assertions below.
                let end = src[f..]
                    .find("\npub(crate) ")
                    .map(|off| f + off)
                    .unwrap_or(src.len());
                let body = code_only(&src[f..end]);

                assert!(
                    body.contains("full_summaries_message("),
                    "the notification leg must build its message through \
                     full_summaries_message — the instrumented FULL-BYTES \
                     constructor. Window extraction may also be off; check that \
                     first."
                );
                assert!(
                    body.contains("SummariesEmitter::Notification"),
                    "window extraction is off — the notification emitter body \
                     should tag its own emitter"
                );
                // Property 1. Every entry point to the encoding CHOICE, matching
                // the sibling pin: #5155 split `summaries_reply_for_peer` into
                // two names, neither a substring of the old one.
                for banned in [
                    "summaries_reply_for_peer",
                    "summary_reply_form",
                    "summaries_reply_in_form",
                ] {
                    assert!(
                        !body.contains(banned),
                        "the notification leg now consults `{banned}`, i.e. the \
                         hash-first version gate. That moves notifications onto \
                         the digest leg, so the R4b full-bytes single-entry \
                         buckets go quiet AND `SummaryObservation::SingleEntryDigest`'s \
                         'not a notification' premise inverts — silently, with \
                         every other test green (#5153 review F4)"
                    );
                }
                // Property 2. One contract per send. `vec![` with a single
                // element is the shape; a batched send would collect or extend.
                assert!(
                    body.contains("vec![full_entry.clone()]"),
                    "the notification leg no longer sends exactly one entry. If \
                     notifications are now batched they leave the single-entry \
                     population, and `p` becomes the agreement rate of whatever \
                     failed to batch (#5153 review F4). Re-derive the proxy \
                     before changing this."
                );
            }

            /// The `SummaryDigests` arm must NOT record a one-sided observation
            /// (#5153 review F2 — it double-counted).
            ///
            /// It used to: on a digest mismatch with no local summary it recorded
            /// one-sided AND set `needs_bytes`, so the full-bytes reply observed
            /// the same contract again on its `(None, Some(_))` branch. Two
            /// messages, two per-message dedup sets, nothing suppressing the
            /// repeat — one divergence counted twice, inflating a field that is
            /// presented as an R4b cost input.
            ///
            /// Pinned at the source because the property is an ABSENCE, and the
            /// behavioural fixture for it would need a contract this node is
            /// interested in but cannot summarize. The complementary behavioural
            /// half lives in `outbound_message_mix`:
            /// `digest_leg_single_entry_observations_stay_out_of_the_full_bytes_bucket`
            /// asserts a digest-leg observation reaches no single bucket even if
            /// one did arrive.
            ///
            /// Scoped to production code and comment-stripped for the same two
            /// reasons as the pin above; the count assertion is what makes it
            /// non-vacuous, since a needle that matched nothing at all would
            /// otherwise look like a pass.
            #[test]
            fn digest_arm_records_no_one_sided_observation() {
                const TEST_MOD: &str = "\n#[cfg(test)]\nmod tests {";
                let whole = include_str!("node.rs");
                let production_end = whole
                    .find(TEST_MOD)
                    .expect("the test module anchor must still exist — update this pin");
                let src = code_only(&whole[..production_end]);

                let digest_arm = src
                    .find("InterestMessage::SummaryDigests { entries, .. } => {")
                    .expect("SummaryDigests arm not found — update this pin");
                let arm_end = src[digest_arm..]
                    .find("InterestMessage::SummaryRequest { hashes } => {")
                    .map(|off| digest_arm + off)
                    .expect("end of SummaryDigests arm not found — update this pin");
                let arm = &src[digest_arm..arm_end];

                assert!(
                    !arm.contains("record_summary_one_sided"),
                    "the SummaryDigests arm records a one-sided observation \
                     again. The full-bytes `Summaries` arm ALSO records it once \
                     the requested bytes arrive, so this counts one divergence \
                     twice and inflates summary_entries_one_sided(_single) \
                     (#5153 review F2)"
                );
                // Non-vacuity: the arm must still be the arm, and must still
                // contain the sibling observation the instrument depends on.
                assert!(
                    arm.contains("record_summary_comparison"),
                    "window no longer covers the digest arm's observation site — \
                     this pin would pass against unrelated text"
                );
                // And the full-bytes arm must still be the one that records it,
                // or the deferral loses the observation entirely.
                let full_bytes_arm = src
                    .find("InterestMessage::Summaries { entries, .. } => {")
                    .expect("Summaries arm not found — update this pin");
                let full_bytes = &src[full_bytes_arm..digest_arm];
                assert!(
                    full_bytes.contains("record_summary_one_sided"),
                    "nothing records one-sided any more: the digest arm defers to \
                     the full-bytes arm, so the full-bytes arm must still count it"
                );
            }
        }

        /// End-to-end wiring for the futile-repair detector and quarantine
        /// (`crate::ring::futile_repair`, `#5153`).
        ///
        /// The detector's whole claim is that it measures an OUTCOME (whether
        /// this node's repair actually made the edge converge) rather than how
        /// much repair traffic there is. These tests drive the REAL
        /// `handle_interest_sync_message` and verify quarantine activation,
        /// exponential cooldown backoff, live-convergence recovery,
        /// `verify_soon` forced-heal bypass, and position-independent probe
        /// priority defeating 32-filler padding evasion.
        mod futile_repair_shadow {
            use super::*;
            use crate::ring::futile_repair::{QUARANTINE_INITIAL_COOLDOWN, QUARANTINE_THRESHOLD};

            /// Feed one full-bytes `Summaries` report from `peer` and return
            /// the heals it produced.
            async fn report_summary(
                h: &mut Harness,
                peer: SocketAddr,
                summary: &[u8],
            ) -> Vec<(ContractKey, SocketAddr)> {
                let hash = contract_hash(&h.key);
                handle_interest_sync_message(
                    &h.op_manager,
                    peer,
                    InterestMessage::Summaries {
                        emitter: crate::message::SummariesEmitter::Other,
                        entries: vec![SummaryEntry {
                            hash,
                            summary_bytes: Some(summary.to_vec()),
                        }],
                    },
                )
                .await;
                h.drain_heals()
            }

            /// #6574, through the real `Summaries` handler: a peer stays stale
            /// because our heals never left the broadcast queue (the per-contract
            /// byte budget was pacing a multi-MB contract). Every heartbeat must
            /// keep emitting the heal, and none may count as futile. Before the
            /// fix the edge was quarantined at `QUARANTINE_THRESHOLD` rounds,
            /// as the issue's node logged 25 minutes in.
            #[tokio::test]
            async fn heals_still_queued_never_quarantine_the_edge() {
                let ours = vec![5u8; 128];
                let theirs = vec![6u8; 128];
                let mut h = build_harness("futile-undelivered", 17140, ours).await;
                let (peer, key) = (h.new_peer, h.key);
                let hash = contract_hash(&key);

                for round in 0..QUARANTINE_THRESHOLD * 3 {
                    handle_interest_sync_message(
                        &h.op_manager,
                        peer,
                        InterestMessage::Summaries {
                            emitter: crate::message::SummariesEmitter::Other,
                            entries: vec![SummaryEntry {
                                hash,
                                summary_bytes: Some(theirs.clone()),
                            }],
                        },
                    )
                    .await;
                    let heals = h.drain_heals_undelivered();
                    assert_eq!(
                        heals,
                        vec![(key, peer)],
                        "round {round}: a stale edge whose heals were never \
                         delivered must keep getting heals"
                    );
                }

                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(snap.futile, 0, "no heal reached the peer: {snap:?}");
                assert_eq!(snap.would_quarantine, 0, "{snap:?}");
                assert_eq!(snap.quarantine_suppressed, 0, "{snap:?}");
                assert!(
                    snap.outcomes_undelivered > 0,
                    "the deferred judgements must be counted: {snap:?}"
                );
            }

            /// THE test for this feature. Two peers, the SAME number of
            /// repairs emitted to each. The only difference is what the next
            /// summary exchange said: one peer stays diverged forever (the
            /// non-commutative-merge signature), the other converges after
            /// every heal.
            ///
            /// Once the stuck edge records `QUARANTINE_THRESHOLD` consecutive
            /// futile repairs, its anti-entropy heals are suppressed while the
            /// converging peer continues receiving heals normally.
            #[tokio::test]
            async fn a_stuck_edge_is_separated_from_a_converging_one() {
                let ours = vec![5u8; 128];
                let theirs = vec![6u8; 128];
                let mut h = build_harness("futile-shadow", 17100, ours.clone()).await;
                let (stuck_peer, healthy_peer, key) = (h.new_peer, h.old_peer, h.key);

                // STUCK edge: rounds 0..QUARANTINE_THRESHOLD emit targeted
                // heals; the round at QUARANTINE_THRESHOLD settles the 5th
                // futile repair, activates quarantine, and suppresses the heal.
                for round in 0..QUARANTINE_THRESHOLD {
                    let heals = report_summary(&mut h, stuck_peer, &theirs).await;
                    assert_eq!(
                        heals.len(),
                        1,
                        "round {round}: edge below quarantine threshold must still emit one targeted heal"
                    );
                    assert_eq!(heals[0], (key, stuck_peer), "the heal must stay targeted");
                }
                let quarantined_heals = report_summary(&mut h, stuck_peer, &theirs).await;
                assert!(
                    quarantined_heals.is_empty(),
                    "crossing QUARANTINE_THRESHOLD must suppress the anti-entropy heal"
                );
                let second_suppressed = report_summary(&mut h, stuck_peer, &theirs).await;
                assert!(
                    second_suppressed.is_empty(),
                    "subsequent diverged heartbeats during cooldown must remain suppressed"
                );

                // CONVERGING edge: same number of heals emitted, but each one
                // lands, so the following round reports OUR summary back.
                for _ in 0..QUARANTINE_THRESHOLD {
                    let heals = report_summary(&mut h, healthy_peer, &theirs).await;
                    assert_eq!(heals.len(), 1, "a diverged round emits one heal");
                    let healed = report_summary(&mut h, healthy_peer, &ours).await;
                    assert!(healed.is_empty(), "a converged round must not emit a heal");
                }

                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(
                    snap.attempts,
                    u64::from(QUARANTINE_THRESHOLD) * 2,
                    "both edges emitted exactly QUARANTINE_THRESHOLD heals"
                );
                assert_eq!(
                    snap.futile,
                    u64::from(QUARANTINE_THRESHOLD),
                    "only the stuck edge's repairs left the summaries differing"
                );
                assert_eq!(
                    snap.productive,
                    u64::from(QUARANTINE_THRESHOLD),
                    "every repair to the converging edge landed"
                );
                assert_eq!(
                    snap.would_quarantine, 1,
                    "exactly ONE edge reached the quarantine threshold"
                );
                assert_eq!(
                    snap.edges_at_threshold, 1,
                    "the converging edge must never be at the threshold"
                );
                assert_eq!(
                    snap.quarantine_suppressed, 2,
                    "both post-threshold diverged heartbeats must be suppressed"
                );
                assert_eq!(snap.evictions, 0, "two edges cannot overflow the LRU");
            }

            // Quarantine suppresses heals for an exponential cooldown, allows
            // a re-probe when cooldown expires, doubles cooldown on continued
            // futility, lifts immediately on live convergence (on BOTH
            // `Summaries` and `SummaryDigests`), and never blocks `verify_soon`
            // forced heals for our own originated writes.
            #[tokio::test(start_paused = true)]
            async fn quarantine_cooldown_reprobe_backoff_recovery_and_verify_soon_bypass() {
                let ours = vec![5u8; 128];
                let theirs = vec![6u8; 128];
                let mut h = build_harness("futile-quarantine-e2e", 17105, ours.clone()).await;
                // Park background `run_verify_soon` so this test drives
                // `verify_soon` rounds deterministically under paused time.
                h.op_manager.ring.shutdown_token().cancel();
                tokio::task::yield_now().await;

                let (peer, key) = (h.new_peer, h.key);
                let peer_key = h.peer_key_of(peer);
                let hash = contract_hash(&key);

                // Reach QUARANTINE_THRESHOLD -> quarantine activates (15m).
                for _ in 0..QUARANTINE_THRESHOLD {
                    assert_eq!(report_summary(&mut h, peer, &theirs).await.len(), 1);
                }
                assert!(
                    report_summary(&mut h, peer, &theirs).await.is_empty(),
                    "quarantine must suppress immediately at threshold"
                );

                // Even while quarantined, a verify-soon forced heal for our own
                // originated write must bypass quarantine.
                let now = h.op_manager.ring.time_source.now();
                h.op_manager.verify_soon.note_originated(key, now);
                tokio::time::advance(Duration::from_secs(60)).await;
                let due1 = h
                    .op_manager
                    .verify_soon
                    .take_due(h.op_manager.ring.time_source.now());
                assert!(
                    due1.rounds.iter().any(|r| r.key == key),
                    "first verify_soon round must be due"
                );
                h.op_manager.verify_soon.record_sent(
                    &key,
                    vec![peer_key.clone()],
                    h.op_manager.ring.time_source.now(),
                );
                // First verify_soon round reports stale (still quarantined so
                // anti-entropy heal is suppressed, but verify_soon schedules Confirm).
                assert!(report_summary(&mut h, peer, &theirs).await.is_empty());
                tokio::time::advance(Duration::from_secs(60)).await;
                let due2 = h
                    .op_manager
                    .verify_soon
                    .take_due(h.op_manager.ring.time_source.now());
                assert!(
                    due2.rounds.iter().any(|r| r.key == key),
                    "confirm verify_soon round must be due"
                );
                h.op_manager.verify_soon.record_sent(
                    &key,
                    vec![peer_key.clone()],
                    h.op_manager.ring.time_source.now(),
                );
                // Confirm round sets verify_soon force mark -> bypasses quarantine!
                let forced_heals = report_summary(&mut h, peer, &theirs).await;
                assert_eq!(
                    forced_heals,
                    vec![(key, peer)],
                    "verify_soon forced heal for our own originated write must bypass quarantine"
                );
                // Consume and settle the force mark as broadcast_to_single_peer would.
                let taken_at = h
                    .op_manager
                    .verify_soon
                    .take_forced(&key, &peer_key, h.op_manager.ring.time_source.now())
                    .expect("verify_soon force mark must be active");
                h.op_manager.verify_soon.forced_outcome(
                    taken_at,
                    true,
                    h.op_manager.ring.time_source.now(),
                );

                // Without a force mark, the next diverged round settles that
                // attempt (streak=6 -> 30m base, [24m..=36m] with +/-20% jitter)
                // and is suppressed.
                assert!(report_summary(&mut h, peer, &theirs).await.is_empty());
                // After 15m (well inside the 24m lower bound), still suppressed!
                tokio::time::advance(QUARANTINE_INITIAL_COOLDOWN).await;
                assert!(
                    report_summary(&mut h, peer, &theirs).await.is_empty(),
                    "streak=6 must back off to 30m base (>= 24m with jitter), not 15m"
                );
                // After the full 36m (+20% upper bound of 30m), re-probe heal IS emitted.
                tokio::time::advance(Duration::from_secs(21 * 60)).await;
                assert_eq!(
                    report_summary(&mut h, peer, &theirs).await,
                    vec![(key, peer)],
                    "expired cooldown must allow a re-probe heal"
                );
                // Diverged again -> streak=7 -> re-quarantined (60m).
                assert!(report_summary(&mut h, peer, &theirs).await.is_empty());

                // Live convergence via `Summaries` while quarantined immediately lifts quarantine.
                assert!(report_summary(&mut h, peer, &ours).await.is_empty());
                assert_eq!(
                    h.op_manager
                        .interest_manager
                        .futile_repair_snapshot()
                        .edges_at_threshold,
                    0,
                    "converged `Summaries` while quarantined must clear edges_at_threshold"
                );
                // Re-enter quarantine, then verify `SummaryDigests` agreement ALSO lifts quarantine.
                for _ in 0..QUARANTINE_THRESHOLD {
                    assert_eq!(
                        report_summary(&mut h, peer, &theirs).await,
                        vec![(key, peer)]
                    );
                }
                assert!(report_summary(&mut h, peer, &theirs).await.is_empty());
                assert_eq!(
                    h.op_manager
                        .interest_manager
                        .futile_repair_snapshot()
                        .edges_at_threshold,
                    1
                );
                handle_interest_sync_message(
                    &h.op_manager,
                    peer,
                    InterestMessage::SummaryDigests {
                        emitter: crate::message::SummariesEmitter::Other,
                        entries: vec![SummaryDigestEntry {
                            hash,
                            summary_digest: Some(summary_digest(&ours)),
                        }],
                    },
                )
                .await;
                assert!(h.drain_heals().is_empty());
                assert_eq!(
                    h.op_manager
                        .interest_manager
                        .futile_repair_snapshot()
                        .edges_at_threshold,
                    0,
                    "converged `SummaryDigests` agreement must lift quarantine immediately"
                );
                // Subsequent divergence heals immediately without waiting for cooldown.
                assert_eq!(
                    report_summary(&mut h, peer, &theirs).await,
                    vec![(key, peer)],
                    "edge cleared by digest convergence must heal immediately on new divergence"
                );
            }

            /// A repair that lands resets the streak, so an edge that recovers
            /// one round before the threshold never crosses it. This is what
            /// stops a busy-but-healthy contract from being flagged.
            #[tokio::test]
            async fn a_late_recovery_clears_the_streak() {
                let ours = vec![9u8; 64];
                let theirs = vec![8u8; 64];
                let mut h = build_harness("futile-recover", 17110, ours.clone()).await;
                let peer = h.new_peer;

                // Diverge for one round short of the threshold...
                for _ in 0..QUARANTINE_THRESHOLD {
                    report_summary(&mut h, peer, &theirs).await;
                }
                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(snap.futile, u64::from(QUARANTINE_THRESHOLD) - 1);
                assert_eq!(snap.would_quarantine, 0, "not yet at the threshold");

                // ...then the heal finally lands.
                report_summary(&mut h, peer, &ours).await;
                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(snap.productive, 1);
                assert_eq!(
                    snap.would_quarantine, 0,
                    "one landed repair clears the streak"
                );
                assert_eq!(snap.edges_at_threshold, 0);
            }

            /// A peer that agrees from the outset produces no attempts and no
            /// futility — the detector must not manufacture a signal out of
            /// ordinary anti-entropy traffic. Covers BOTH wire forms, since
            /// the `SummaryDigests` agreement arm is a second observation site
            /// that could drift from the `Summaries` one.
            #[tokio::test]
            async fn an_agreeing_peer_produces_no_futility_on_either_wire_form() {
                let ours = vec![3u8; 32];
                let mut h = build_harness("futile-agree", 17120, ours.clone()).await;
                let hash = contract_hash(&h.key);
                let peer = h.new_peer;

                for _ in 0..QUARANTINE_THRESHOLD {
                    assert!(report_summary(&mut h, peer, &ours).await.is_empty());
                    handle_interest_sync_message(
                        &h.op_manager,
                        peer,
                        InterestMessage::SummaryDigests {
                            emitter: crate::message::SummariesEmitter::Other,
                            entries: vec![SummaryDigestEntry {
                                hash,
                                summary_digest: Some(summary_digest(&ours)),
                            }],
                        },
                    )
                    .await;
                    assert!(h.drain_heals().is_empty());
                }

                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(
                    snap.attempts, 0,
                    "nothing was healed, so nothing was attempted"
                );
                assert_eq!(snap.futile, 0);
                assert_eq!(snap.would_quarantine, 0);
                assert_eq!(
                    snap.observations_unpaired,
                    u64::from(QUARANTINE_THRESHOLD) * 2,
                    "both wire forms must reach the detector as observations — \
                     a zero here on either arm means that observation site is \
                     not wired at all"
                );
            }

            /// HIGH-2 + Prerequisite 2 (#5153): probe-budget exhaustion is never
            /// counted as futility, AND once an over-budget contract receives a
            /// conservative heal, pending-attempt priority probes it on the
            /// next round so a logically converged contract stops healing
            /// instead of looping forever.
            #[tokio::test]
            async fn probe_budget_exhaustion_is_not_counted_as_futility() {
                let ours = vec![5u8; 128];
                let mut h =
                    build_harness_with("futile-budget", 17130, ours.clone(), DeltaBehavior::Empty)
                        .await;
                let peer = h.new_peer;

                // A second hosted contract, purely to burn the probe budget.
                // The one from the harness (`h.key`) is the one we track.
                let filler = ContractKey::from_id_and_code(
                    ContractInstanceId::new([77u8; 32]),
                    CodeHash::new([78u8; 32]),
                );
                let _ = h.op_manager.ring.host_contract(
                    filler,
                    128,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::Other,
                );
                h.op_manager
                    .interest_manager
                    .register_local_hosting(&filler);

                let filler_hash = contract_hash(&filler);
                let tracked_hash = contract_hash(&h.key);
                let mut nonce = 0u16;
                let mut novel = |len: usize| {
                    nonce += 1;
                    let mut bytes = vec![0u8; len];
                    bytes[0] = (nonce & 0xff) as u8;
                    bytes[1] = (nonce >> 8) as u8;
                    bytes
                };

                // Round 0: h.key has no pending attempt yet, so 32 filler
                // entries exhaust the probe budget; h.key falls back to
                // conservative byte-compare and emits one heal without being
                // charged futility.
                let mut entries: Vec<SummaryEntry> = (0..MAX_STALENESS_PROBES_PER_SUMMARIES)
                    .map(|_| SummaryEntry {
                        hash: filler_hash,
                        summary_bytes: Some(novel(64)),
                    })
                    .collect();
                entries.push(SummaryEntry {
                    hash: tracked_hash,
                    summary_bytes: Some(novel(64)),
                });
                handle_interest_sync_message(
                    &h.op_manager,
                    peer,
                    InterestMessage::Summaries {
                        emitter: crate::message::SummariesEmitter::Other,
                        entries,
                    },
                )
                .await;
                assert_eq!(h.drain_heals(), vec![(h.key, peer)]);
                let snap0 = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(snap0.outcomes_probe_budget_exhausted, 1);
                assert_eq!(snap0.futile, 0);
                assert_eq!(snap0.would_quarantine, 0);

                // Round 1: h.key now has an unsettled repair attempt, so
                // pending-attempt priority puts it ahead of the 32 filler
                // entries, probes it, sees DeltaBehavior::Empty (converged),
                // scores it productive, and emits ZERO unnecessary heals.
                let mut entries1: Vec<SummaryEntry> = (0..MAX_STALENESS_PROBES_PER_SUMMARIES)
                    .map(|_| SummaryEntry {
                        hash: filler_hash,
                        summary_bytes: Some(novel(64)),
                    })
                    .collect();
                entries1.push(SummaryEntry {
                    hash: tracked_hash,
                    summary_bytes: Some(novel(64)),
                });
                handle_interest_sync_message(
                    &h.op_manager,
                    peer,
                    InterestMessage::Summaries {
                        emitter: crate::message::SummariesEmitter::Other,
                        entries: entries1,
                    },
                )
                .await;
                // Only one filler entry past the 32-probe cap (after h.key took
                // slot 1) falls back; h.key itself is NOT healed again.
                let round1_heals = h.drain_heals();
                assert!(
                    !round1_heals.iter().any(|(k, _)| *k == h.key),
                    "logically converged tracked contract must be probed and not healed again: {round1_heals:?}"
                );
                let snap1 = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(snap1.futile, 0);
                assert_eq!(snap1.would_quarantine, 0);
                assert_eq!(snap1.productive, 1);
                assert_eq!(snap1.edges_at_threshold, 0);
                assert!(snap1.outcomes_probe_budget_exhausted >= 2);
            }

            /// Prerequisite 2 (#5153): padding a `Summaries` message with 32
            /// novel-byte filler entries (even for a filler contract that also
            /// has a pending repair attempt) cannot hide a genuinely stuck
            /// contract behind `OutcomeEvidence::ProbeBudgetExhausted`.
            #[tokio::test]
            async fn pending_attempt_probe_priority_defeats_filler_padding_evasion() {
                let ours = vec![5u8; 128];
                let mut h = build_harness_with(
                    "futile-evasion",
                    17135,
                    ours.clone(),
                    DeltaBehavior::NonEmpty,
                )
                .await;
                let peer = h.new_peer;

                let filler = ContractKey::from_id_and_code(
                    ContractInstanceId::new([79u8; 32]),
                    CodeHash::new([80u8; 32]),
                );
                let _ = h.op_manager.ring.host_contract(
                    filler,
                    128,
                    crate::ring::AccessType::Put,
                    crate::ring::HostingCause::Other,
                );
                h.op_manager
                    .interest_manager
                    .register_local_hosting(&filler);

                let filler_hash = contract_hash(&filler);
                let stuck_hash = contract_hash(&h.key);
                let mut nonce = 0u16;
                let mut novel = |len: usize| {
                    nonce += 1;
                    let mut bytes = vec![0u8; len];
                    bytes[0] = (nonce & 0xff) as u8;
                    bytes[1] = (nonce >> 8) as u8;
                    bytes
                };

                // Round 0 seeds pending attempts for both `filler` and `h.key`
                // (with `h.key` behind 32 fillers). Rounds 1..=QUARANTINE_THRESHOLD
                // then stuff 127 duplicate novel-byte filler entries ahead of
                // `h.key` (hitting MAX_SUMMARY_ENTRIES_PER_MESSAGE = 128).
                // Per-hash deduplication admits only 1 filler entry + 1 `h.key`
                // entry into `pending_entries`, so BOTH are probed ahead of the
                // 126 duplicate fillers and reach quarantine on schedule.
                for round in 0..=QUARANTINE_THRESHOLD {
                    let filler_count = if round == 0 {
                        MAX_STALENESS_PROBES_PER_SUMMARIES
                    } else {
                        MAX_SUMMARY_ENTRIES_PER_MESSAGE - 1
                    };
                    let mut entries: Vec<SummaryEntry> = (0..filler_count)
                        .map(|_| SummaryEntry {
                            hash: filler_hash,
                            summary_bytes: Some(novel(64)),
                        })
                        .collect();
                    entries.push(SummaryEntry {
                        hash: stuck_hash,
                        summary_bytes: Some(novel(64)),
                    });
                    handle_interest_sync_message(
                        &h.op_manager,
                        peer,
                        InterestMessage::Summaries {
                            emitter: crate::message::SummariesEmitter::Other,
                            entries,
                        },
                    )
                    .await;
                    let heals = h.drain_heals();
                    let healed_stuck = heals.iter().any(|(k, _)| *k == h.key);
                    if round < QUARANTINE_THRESHOLD {
                        assert!(
                            healed_stuck,
                            "round {round}: stuck contract below threshold should still heal"
                        );
                    } else {
                        assert!(
                            !healed_stuck,
                            "round {round}: stuck contract padded behind 127 fillers must still be quarantined"
                        );
                    }
                }

                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(
                    snap.would_quarantine, 2,
                    "both filler and padded stuck contract must reach quarantine: {snap:?}"
                );
                assert_eq!(
                    snap.quarantine_suppressed, 2,
                    "both filler and padded stuck contract must be suppressed at threshold: {snap:?}"
                );
            }

            /// When >32 distinct contracts all hold pending repair attempts at
            /// once, `pending_entries` rotates randomly across rounds so the
            /// per-message 32-probe cap stays fair AND over-budget pending
            /// contracts hit `ProbeBudgetExhausted` without accruing futility.
            #[tokio::test]
            async fn more_than_32_pending_contracts_rotates_and_does_not_count_budget_exhaustion_as_futility()
             {
                let _seed = crate::config::GlobalRng::seed_guard(0x5153_0037);
                let ours = vec![5u8; 64];
                let mut h = build_harness_with(
                    "futile-many-pending",
                    17138,
                    ours.clone(),
                    DeltaBehavior::Empty,
                )
                .await;
                let peer = h.new_peer;
                let peer_key = h.peer_key_of(peer);
                let extras = host_many(&h, (MAX_STALENESS_PROBES_PER_SUMMARIES + 4) as u32);
                let mut all_keys = vec![h.key];
                all_keys.extend(extras);
                let tail_key = *all_keys.last().expect("37 contracts present");
                let mut nonce = 0u16;
                let mut tail_settled = false;

                // Across multiple rounds where all 37 contracts are pending and
                // `tail_key` is always placed at wire index 36 (past the 32-probe
                // cap), rotation must settle `tail_key` while over-budget entries
                // record ProbeBudgetExhausted without accruing futility.
                for round in 0..8 {
                    for key in &all_keys {
                        h.op_manager
                            .interest_manager
                            .record_repair_attempt(key, &peer_key);
                    }
                    let entries: Vec<SummaryEntry> = all_keys
                        .iter()
                        .map(|k| {
                            nonce += 1;
                            let mut bytes = vec![0u8; 64];
                            bytes[0] = (nonce & 0xff) as u8;
                            bytes[1] = (nonce >> 8) as u8;
                            SummaryEntry {
                                hash: contract_hash(k),
                                summary_bytes: Some(bytes),
                            }
                        })
                        .collect();
                    handle_interest_sync_message(
                        &h.op_manager,
                        peer,
                        InterestMessage::Summaries {
                            emitter: crate::message::SummariesEmitter::Other,
                            entries,
                        },
                    )
                    .await;
                    let _ = h.drain_heals();
                    if round == 0 {
                        let snap0 = h.op_manager.interest_manager.futile_repair_snapshot();
                        assert_eq!(
                            snap0.productive, MAX_STALENESS_PROBES_PER_SUMMARIES as u64,
                            "round 0: exactly 32 pending contracts must be probed and settled productive: {snap0:?}"
                        );
                        assert_eq!(
                            snap0.outcomes_probe_budget_exhausted, 5,
                            "round 0: the 5 over-budget pending contracts must record ProbeBudgetExhausted: {snap0:?}"
                        );
                    }
                    if !h
                        .op_manager
                        .interest_manager
                        .pending_repair_contracts(&peer_key)
                        .contains(&tail_key)
                    {
                        tail_settled = true;
                    }
                }

                assert!(
                    tail_settled,
                    "pending-entry rotation must settle wire-index-36 tail contract across rounds"
                );
                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(snap.futile, 0);
                assert_eq!(snap.would_quarantine, 0);
            }

            /// The other evidence-free provenance: the probe RAN and produced
            /// no verdict (delta error / timeout). `summary_indicates_stale_peer`
            /// falls back to the byte compare and reports stale, so without the
            /// evidence split a contract-side or runtime-side fault would
            /// manufacture a full futility streak on a healthy edge.
            ///
            /// Mutation that must fail this test: as above, pass
            /// `OutcomeEvidence::Verdict` unconditionally — `would_quarantine`
            /// goes to 1 and `futile` to `QUARANTINE_THRESHOLD`.
            #[tokio::test]
            async fn a_failed_delta_probe_is_not_counted_as_futility() {
                let ours = vec![5u8; 128];
                let mut h = build_harness_with(
                    "futile-probe-fail",
                    17140,
                    ours.clone(),
                    DeltaBehavior::Failing,
                )
                .await;
                let peer = h.new_peer;

                let mut rounds = 0u64;
                for round in 0..=QUARANTINE_THRESHOLD {
                    // Novel bytes each round: a repeated pair would be served
                    // from the delta cache rather than re-probed.
                    let theirs = vec![(round as u8).wrapping_add(1); 64];
                    let heals = report_summary(&mut h, peer, &theirs).await;
                    assert_eq!(
                        heals.len(),
                        1,
                        "a failed probe still falls back to the byte compare \
                         and still heals — behaviour is unchanged"
                    );
                    rounds += 1;
                }

                // The harm first, so a regression names it rather than naming
                // a bookkeeping row.
                let snap = h.op_manager.interest_manager.futile_repair_snapshot();
                assert_eq!(
                    snap.would_quarantine, 0,
                    "a contract-side or runtime-side probe fault manufactured a \
                     quarantine candidate on a healthy edge: {snap:?}"
                );
                assert_eq!(
                    snap.futile, 0,
                    "a probe that produced no verdict is not evidence that a \
                     repair failed"
                );
                assert_eq!(
                    snap.outcomes_probe_unavailable, rounds,
                    "each round's unanswerable probe must be recorded as its \
                     own class, separate from budget exhaustion"
                );
                assert_eq!(
                    snap.attempts, rounds,
                    "every round still emitted (and charged) its heal"
                );
            }
        }
    }

    /// The pure digest classifier — the one comparison the whole exchange rests
    /// on. Every arm is asserted, because each maps to a different wire
    /// outcome and getting any of them backwards is silent.
    #[test]
    fn classify_summary_digest_covers_every_case() {
        use freenet_stdlib::prelude::StateSummary;

        let ours = StateSummary::from(vec![1u8, 2, 3]);
        let matching = crate::ring::interest::summary_digest(&[1u8, 2, 3]);
        let differing = crate::ring::interest::summary_digest(&[9u8, 9, 9]);

        assert_eq!(
            classify_summary_digest(Some(&ours), Some(&matching)),
            DigestVerdict::Agree,
            "equal digests mean the peer holds our summary — the 98.1% case"
        );
        assert_eq!(
            classify_summary_digest(Some(&ours), Some(&differing)),
            DigestVerdict::NeedBytes,
            "differing digests must fetch the bytes so the semantic staleness \
             probe (and the heal) can run on real data"
        );
        assert_eq!(
            classify_summary_digest(None, Some(&matching)),
            DigestVerdict::NeedBytes,
            "we hold no summary but the peer does: we still need their bytes \
             to seed the peer-summary cache (#4952), or they stay a full-state \
             broadcast target forever"
        );
        assert_eq!(
            classify_summary_digest(Some(&ours), None),
            DigestVerdict::PeerHasNoState,
            "a peer with no state is not a divergence"
        );
        assert_eq!(
            classify_summary_digest(None, None),
            DigestVerdict::PeerHasNoState,
            "neither side holds state: nothing to exchange, nothing to heal"
        );
    }

    /// The unreachable-gateway warning is wired into `NodeConfig::new` and fed
    /// the resolved gateway addresses (#5798): the predicate alone being right
    /// says nothing about whether startup ever calls it.
    mod loopback_listener_warning_wiring {
        use super::*;
        use crate::config::{Address, GatewayConfig};
        use crate::contract::OperationMode;

        async fn warnings_for(listener: IpAddr) -> Vec<String> {
            let temp_dir = tempfile::tempdir().unwrap();
            let dir = temp_dir.path();
            let mut config = crate::config::event_log_test_args(dir, OperationMode::Network)
                .build()
                .await
                .expect("build Config");
            let key_path = dir.join("remote_gw.pub");
            std::fs::write(&key_path, hex::encode([7u8; 32])).unwrap();
            config.gateways = vec![GatewayConfig {
                address: Address::HostAddress("5.9.111.215:31337".parse().unwrap()),
                public_key_path: key_path,
                location: None,
                native: false,
                ipv6: None,
            }];
            config.network_api.address = listener;

            let (logs, guard) = crate::util::test_log_capture::install();
            NodeConfig::new(config).await.expect("build NodeConfig");
            drop(guard);
            let captured = logs.lock().unwrap().clone();
            captured
                .into_iter()
                .filter(|l| l.starts_with("WARN") && l.contains("is a loopback address"))
                .collect()
        }

        #[tokio::test]
        async fn loopback_listener_with_a_remote_gateway_warns() {
            let warnings = warnings_for(IpAddr::V6(Ipv6Addr::LOCALHOST)).await;
            assert_eq!(warnings.len(), 1, "captured: {warnings:?}");
        }

        #[tokio::test]
        async fn wildcard_listener_does_not_warn() {
            let warnings = warnings_for(IpAddr::V6(Ipv6Addr::UNSPECIFIED)).await;
            assert!(warnings.is_empty(), "captured: {warnings:?}");
        }
    }

    /// #5035: the orphaned-`_EVENT_LOG`-segment reclaim must actually be wired
    /// into node startup, and must respect the enabled/disabled decision there.
    ///
    /// These drive the real startup entry point (`NodeConfig::new`, what
    /// `freenet network` calls) rather than the reclaim helper directly, so
    /// deleting the call from `NodeConfig::new` turns them red. Six PRs in this
    /// disk-usage series shipped tests that passed with the production call
    /// site removed; this is the check that catches that.
    mod event_log_reclaim_wiring {
        use super::*;
        use crate::contract::OperationMode;

        fn seed_segments(dir: &std::path::Path) {
            for name in ["_EVENT_LOG.0000000000", "_EVENT_LOG.0000000001"] {
                std::fs::write(dir.join(name), vec![b'x'; 4_096]).expect("seed segment");
            }
        }

        fn segments_present(dir: &std::path::Path) -> usize {
            ["_EVENT_LOG.0000000000", "_EVENT_LOG.0000000001"]
                .iter()
                .filter(|name| dir.join(name).exists())
                .count()
        }

        #[tokio::test]
        async fn node_startup_reclaims_orphaned_segments_when_log_disabled() {
            let temp_dir = tempfile::tempdir().unwrap();
            let dir = temp_dir.path();
            let config = crate::config::event_log_test_args(dir, OperationMode::Network)
                .build()
                .await
                .expect("build Config");
            assert!(
                !config.event_log_enabled(),
                "precondition: network mode defaults the event log OFF (#4968)"
            );
            // Seeded after `build()` because that is what creates the data dir.
            seed_segments(dir);
            assert_eq!(segments_present(dir), 2, "precondition: segments on disk");

            NodeConfig::new(config).await.expect("build NodeConfig");

            assert_eq!(
                segments_present(dir),
                0,
                "node startup must reclaim orphaned `_EVENT_LOG` segments when the \
                 event log is disabled (#5035) — if this fails, the reclaim is no \
                 longer wired into `NodeConfig::new`"
            );
        }

        #[tokio::test]
        async fn node_startup_keeps_segments_when_log_enabled() {
            let temp_dir = tempfile::tempdir().unwrap();
            let dir = temp_dir.path();
            let mut args = crate::config::event_log_test_args(dir, OperationMode::Network);
            args.enable_event_log = Some(true);
            let config = args.build().await.expect("build Config");
            assert!(config.event_log_enabled(), "precondition: log is ON");
            seed_segments(dir);

            NodeConfig::new(config).await.expect("build NodeConfig");

            assert_eq!(
                segments_present(dir),
                2,
                "an operator who enabled the event log must keep every segment \
                 across restarts (#5035)"
            );
        }
    }

    mod configured_location_validation {
        use super::*;
        use crate::config::{Address, GatewayConfig};
        use crate::contract::OperationMode;

        #[tokio::test]
        async fn node_config_rejects_invalid_configured_node_location_at_startup() {
            for bad in [1.5, -0.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
                let temp_dir = tempfile::tempdir().expect("tempdir");
                let mut config =
                    crate::config::event_log_test_args(temp_dir.path(), OperationMode::Network)
                        .build()
                        .await
                        .expect("build Config");
                config.is_gateway = true;
                config.gateways.clear();
                config.location = Some(bad);

                let err = NodeConfig::new(config)
                    .await
                    .expect_err("invalid configured node location must fail startup");
                assert!(
                    err.to_string().contains("invalid configured node location"),
                    "unexpected error for {bad}: {err:#}"
                );
            }

            let temp_dir = tempfile::tempdir().expect("tempdir");
            let mut config =
                crate::config::event_log_test_args(temp_dir.path(), OperationMode::Network)
                    .build()
                    .await
                    .expect("build Config");
            config.is_gateway = true;
            config.gateways.clear();
            config.location = Some(0.5);

            let node_config = NodeConfig::new(config)
                .await
                .expect("valid configured node location must succeed");
            assert_eq!(node_config.location, Some(Location::new(0.5)));
        }

        #[tokio::test]
        async fn node_config_skips_remote_gateway_with_invalid_configured_location() {
            let temp_dir = tempfile::tempdir().expect("tempdir");
            let dir = temp_dir.path();
            let mut config = crate::config::event_log_test_args(dir, OperationMode::Network)
                .build()
                .await
                .expect("build Config");
            config.is_gateway = false;
            let key_path = dir.join("bad_loc_gw.pub");
            std::fs::write(&key_path, hex::encode([9u8; 32])).expect("write pubkey");
            config.gateways = vec![GatewayConfig {
                address: Address::HostAddress("5.9.111.215:31337".parse().expect("addr")),
                public_key_path: key_path,
                location: Some(1.5),
                native: false,
                ipv6: None,
            }];

            let err = NodeConfig::new(config)
                .await
                .expect_err("sole gateway with invalid location must fail startup");
            assert!(
                err.to_string()
                    .contains("invalid configured gateway location"),
                "unexpected error: {err:#}"
            );

            // When a valid gateway is also configured alongside an invalid one,
            // startup skips only the invalid gateway and preserves the valid
            // gateway's explicit configured location.
            let mut mixed_config = crate::config::event_log_test_args(dir, OperationMode::Network)
                .build()
                .await
                .expect("build Config");
            mixed_config.is_gateway = false;
            let good_key_path = dir.join("good_loc_gw.pub");
            std::fs::write(&good_key_path, hex::encode([10u8; 32])).expect("write good pubkey");
            mixed_config.gateways = vec![
                GatewayConfig {
                    address: Address::HostAddress("5.9.111.215:31337".parse().expect("addr")),
                    public_key_path: dir.join("bad_loc_gw.pub"),
                    location: Some(1.5),
                    native: false,
                    ipv6: None,
                },
                GatewayConfig {
                    address: Address::HostAddress("5.9.111.216:31337".parse().expect("addr")),
                    public_key_path: good_key_path,
                    location: Some(0.42),
                    native: false,
                    ipv6: None,
                },
            ];
            let node_config = NodeConfig::new(mixed_config)
                .await
                .expect("valid gateway alongside skipped invalid gateway must succeed");
            assert_eq!(node_config.gateways.len(), 1);
            assert_eq!(node_config.gateways[0].location, Location::new(0.42));
        }
    }
}
