use freenet_stdlib::prelude::*;
use serde::{Deserialize, Serialize};

use crate::{
    message::Transaction,
    node::PeerId,
    ring::{Location, PeerKeyLocation},
    router::RouteEvent,
};

/// Inclusive upper bounds for the fixed contract-state size histogram used by
/// the large-state diagnostics (#5090). The final bucket contains values above
/// the current 50 MiB hard limit, making a persisted over-limit state visible
/// without introducing a contract-key dimension.
pub(crate) const STATE_SIZE_BUCKET_UPPER_BOUNDS: [u64; 8] = [
    64 * 1024,
    500 * 1024,
    1024 * 1024,
    3 * 1024 * 1024,
    10 * 1024 * 1024,
    25 * 1024 * 1024,
    40 * 1024 * 1024,
    50 * 1024 * 1024,
];

/// Number of fixed contract-state size buckets, including the unbounded final
/// bucket above the largest inclusive upper bound.
pub(crate) const STATE_SIZE_BUCKET_COUNT: usize = STATE_SIZE_BUCKET_UPPER_BOUNDS.len() + 1;

/// Return the fixed histogram bucket for `size_bytes`.
pub(crate) fn state_size_bucket(size_bytes: u64) -> usize {
    STATE_SIZE_BUCKET_UPPER_BOUNDS
        .iter()
        .position(|upper| size_bytes <= *upper)
        .unwrap_or(STATE_SIZE_BUCKET_UPPER_BOUNDS.len())
}

/// Summary of hosting decision telemetry extracted from a `RouterSnapshot` event.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RouterSnapshotHostingDecision {
    pub contract_count: Option<u64>,
    pub tier0_contract_count: Option<u64>,
    pub tier0_count_cap: Option<u64>,
    pub tier0_count_evictions_total: Option<u64>,
    pub offer_declined_total: Option<u64>,
    pub refused_growth_total: Option<u64>,
    pub refused_growth_hosted_total: Option<u64>,
    pub evictions_tier0_total: Option<u64>,
    pub evictions_tier1_total: Option<u64>,
    pub evictions_tier2_total: Option<u64>,
    pub subscribed_evictions_total: Option<u64>,
    pub shadow_price_disk: Option<f64>,
    pub shadow_price_mem: Option<f64>,
    pub shadow_price_cpu: Option<f64>,
    pub shadow_price_bw: Option<f64>,
    pub shadow_price_msgs: Option<f64>,
    pub shadow_price_tier0_count: Option<f64>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
#[non_exhaustive]
#[allow(private_interfaces)]
// todo: make this take by ref instead, probably will need an owned version
pub enum EventKind {
    Connect(ConnectEvent),
    Put(PutEvent),
    Get(GetEvent),
    Subscribe(SubscribeEvent),
    Route(RouteEvent),
    Update(UpdateEvent),
    /// Data transfer events for stream-level transfers.
    Transfer(TransferEvent),
    /// Peer lifecycle events (startup, shutdown).
    Lifecycle(PeerLifecycleEvent),
    Ignored,
    Disconnected {
        from: PeerId,
        /// Structured reason for disconnection.
        reason: DisconnectReason,
        /// How long the connection was open before disconnecting (milliseconds).
        /// None if duration tracking is unavailable.
        connection_duration_ms: Option<u64>,
        /// Bytes sent to this peer during the connection.
        /// None if byte tracking is unavailable.
        bytes_sent: Option<u64>,
        /// Bytes received from this peer during the connection.
        /// None if byte tracking is unavailable.
        bytes_received: Option<u64>,
    },
    /// A transaction timed out without completing.
    Timeout {
        /// The transaction that timed out.
        id: Transaction,
        timestamp: u64,
        /// The operation type (e.g. "connect", "put", "get", "subscribe", "update").
        op_type: String,
        /// The target peer for the operation, if known from routing info.
        target_peer: Option<String>,
    },
    /// Periodic transport layer metrics snapshot.
    ///
    /// Emitted every N seconds (default 30s) with aggregate transport statistics.
    /// This is more efficient than per-transfer events and provides trend data.
    ///
    /// Boxed for the same reason as `RouterSnapshot`: the snapshot is a few
    /// hundred bytes of counters, and inlining it makes every `EventKind` that
    /// large (`clippy::large_enum_variant`). `Box` serializes transparently, so
    /// the AOF/OTLP wire format is unchanged.
    TransportSnapshot(Box<crate::transport::TransportSnapshot>),
    /// Interest sync events for delta-based state synchronization.
    ///
    /// Tracks ResyncRequests and ResyncResponses which indicate delta application
    /// failures. Useful for monitoring the health of the delta sync protocol.
    InterestSync(InterestSyncEvent),
    /// A routing decision snapshot: which peers were considered and why one was selected.
    ///
    /// Currently emitted via `tracing::debug!` at call sites (sync context prevents
    /// async event registration). This variant is available for future async callers
    /// that want to emit routing decisions through OTLP with sampling.
    RoutingDecision(crate::router::RoutingDecisionInfo),
    /// Periodic snapshot of the router model (isotonic regression curves, event counts).
    ///
    /// Boxed because `RouterSnapshotInfo` is by far the largest `EventKind`
    /// payload (regression curves + per-op maps + the #4440 node-health gauges);
    /// inlining it would bloat every other variant (`clippy::large_enum_variant`).
    /// `Box` serializes transparently, so the AOF/OTLP wire format is unchanged.
    RouterSnapshot(Box<crate::router::RouterSnapshotInfo>),
}

impl EventKind {
    pub(crate) const CONNECT: u8 = 0;
    pub(crate) const PUT: u8 = 1;
    pub(crate) const GET: u8 = 2;
    pub(crate) const ROUTE: u8 = 3;
    pub(crate) const SUBSCRIBE: u8 = 4;
    pub(crate) const IGNORED: u8 = 5;
    pub(crate) const DISCONNECTED: u8 = 6;
    pub(crate) const UPDATE: u8 = 7;
    pub(crate) const TIMEOUT: u8 = 8;
    pub(crate) const TRANSFER: u8 = 9;
    pub(crate) const LIFECYCLE: u8 = 10;
    pub(crate) const TRANSPORT_SNAPSHOT: u8 = 11;
    pub(crate) const INTEREST_SYNC: u8 = 12;
    pub(crate) const ROUTING_DECISION: u8 = 13;
    pub(crate) const ROUTER_SNAPSHOT: u8 = 14;

    pub(crate) const fn varint_id(&self) -> u8 {
        match self {
            EventKind::Connect(_) => Self::CONNECT,
            EventKind::Put(_) => Self::PUT,
            EventKind::Get(_) => Self::GET,
            EventKind::Route(_) => Self::ROUTE,
            EventKind::Subscribe(_) => Self::SUBSCRIBE,
            EventKind::Ignored => Self::IGNORED,
            EventKind::Disconnected { .. } => Self::DISCONNECTED,
            EventKind::Update(_) => Self::UPDATE,
            EventKind::Timeout { .. } => Self::TIMEOUT,
            EventKind::Transfer(_) => Self::TRANSFER,
            EventKind::Lifecycle(_) => Self::LIFECYCLE,
            EventKind::TransportSnapshot(_) => Self::TRANSPORT_SNAPSHOT,
            EventKind::InterestSync(_) => Self::INTEREST_SYNC,
            EventKind::RoutingDecision(_) => Self::ROUTING_DECISION,
            EventKind::RouterSnapshot(_) => Self::ROUTER_SNAPSHOT,
        }
    }

    /// Extracts the contract key from this event, if applicable.
    ///
    /// Returns the key for Put, Get, Subscribe, and Update events.
    pub fn contract_key(&self) -> Option<freenet_stdlib::prelude::ContractKey> {
        match self {
            EventKind::Put(put) => Some(put.contract_key()),
            EventKind::Get(get) => get.contract_key(),
            EventKind::Subscribe(sub) => sub.contract_key(),
            EventKind::Update(upd) => Some(upd.contract_key()),
            EventKind::Connect(_)
            | EventKind::Route(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::RoutingDecision(_)
            | EventKind::RouterSnapshot(_) => None,
            EventKind::InterestSync(InterestSyncEvent::StateConfirmed { key, .. }) => Some(*key),
            EventKind::InterestSync(_) => None,
        }
    }

    /// Extracts the state hash from this event, if applicable.
    ///
    /// Returns the hash for Put and Update success/broadcast events.
    pub fn state_hash(&self) -> Option<&str> {
        match self {
            EventKind::Put(put) => put.state_hash(),
            EventKind::Update(upd) => upd.state_hash(),
            EventKind::Connect(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Route(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::InterestSync(_)
            | EventKind::RoutingDecision(_)
            | EventKind::RouterSnapshot(_) => None,
        }
    }

    /// Returns the state hash only for events representing stored state changes.
    ///
    /// This is critical for convergence checking - it only returns hashes for events
    /// where state was actually stored locally:
    /// - PutSuccess: State was stored after PUT operation
    /// - UpdateSuccess: State was updated locally
    /// - BroadcastApplied: State was stored after applying received broadcast
    ///
    /// Does NOT return hashes for:
    /// - BroadcastReceived: Incoming state that may not have been applied yet
    /// - BroadcastEmitted: Outgoing state being sent to others
    ///
    /// Using `state_hash()` for convergence checking would include BroadcastReceived
    /// events, which record the incoming state hash before application, not the
    /// actual stored state after merge/application.
    pub fn stored_state_hash(&self) -> Option<&str> {
        match self {
            EventKind::Put(put) => put.stored_state_hash(),
            EventKind::Update(upd) => upd.stored_state_hash(),
            EventKind::Connect(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Route(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::RoutingDecision(_)
            | EventKind::RouterSnapshot(_) => None,
            EventKind::InterestSync(InterestSyncEvent::StateConfirmed { state_hash, .. }) => {
                Some(state_hash.as_str())
            }
            EventKind::InterestSync(_) => None,
        }
    }

    /// Returns true if this is an Update Request event: a full-state
    /// `RequestUpdate` sent or relayed by this peer.
    pub fn is_update_request(&self) -> bool {
        matches!(self, EventKind::Update(UpdateEvent::Request { .. }))
    }

    /// Returns true if this is an Update BroadcastEmitted event.
    pub fn is_update_broadcast_emitted(&self) -> bool {
        matches!(
            self,
            EventKind::Update(UpdateEvent::BroadcastEmitted { .. })
        )
    }

    /// Returns router snapshot summary data for `RouterSnapshot` events.
    ///
    /// Returns `(failure_events, success_events, prediction_active)`.
    /// `failure_events` counts all events in the failure estimator (successes scored 0.0,
    /// failures scored 1.0). `success_events` counts only timed GET successes.
    /// `prediction_active` is true when `failure_events >= 50`.
    pub fn router_snapshot_summary(&self) -> Option<(usize, usize, bool)> {
        match self {
            EventKind::RouterSnapshot(info) => Some((
                info.failure_events,
                info.success_events,
                info.prediction_active,
            )),
            EventKind::Connect(_)
            | EventKind::Put(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Route(_)
            | EventKind::Update(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::InterestSync(_)
            | EventKind::RoutingDecision(_) => None,
        }
    }

    /// Extract hosting decision telemetry from a `RouterSnapshot` event for
    /// simulation tests.
    pub fn router_snapshot_hosting_decision(&self) -> Option<RouterSnapshotHostingDecision> {
        match self {
            EventKind::RouterSnapshot(info) => Some(RouterSnapshotHostingDecision {
                contract_count: info.hosting_contract_count,
                tier0_contract_count: info.hosting_tier0_contract_count,
                tier0_count_cap: info.hosting_tier0_count_cap,
                tier0_count_evictions_total: info.hosting_tier0_count_evictions_total,
                offer_declined_total: info.hosting_offer_declined_total,
                refused_growth_total: info.hosting_refused_growth_total,
                refused_growth_hosted_total: info.hosting_refused_growth_hosted_total,
                evictions_tier0_total: info.hosting_evictions_tier0_total,
                evictions_tier1_total: info.hosting_evictions_tier1_total,
                evictions_tier2_total: info.hosting_evictions_tier2_total,
                subscribed_evictions_total: info.hosting_subscribed_evictions_total,
                shadow_price_disk: info.hosting_shadow_price_disk,
                shadow_price_mem: info.hosting_shadow_price_mem,
                shadow_price_cpu: info.hosting_shadow_price_cpu,
                shadow_price_bw: info.hosting_shadow_price_bw,
                shadow_price_msgs: info.hosting_shadow_price_msgs,
                shadow_price_tier0_count: info.hosting_shadow_price_tier0_count,
            }),
            EventKind::Connect(_)
            | EventKind::Put(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Route(_)
            | EventKind::Update(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::InterestSync(_)
            | EventKind::RoutingDecision(_) => None,
        }
    }

    /// Returns whether this is a route outcome event, and if so, whether it succeeded.
    ///
    /// Returns `Some(true)` for `RouteOutcome::Success` or `SuccessUntimed`,
    /// `Some(false)` for `RouteOutcome::Failure`, `None` for non-Route events.
    pub fn route_outcome_is_success(&self) -> Option<bool> {
        match self {
            EventKind::Route(re) => Some(match re.outcome {
                crate::router::RouteOutcome::Success { .. }
                | crate::router::RouteOutcome::SuccessUntimed => true,
                crate::router::RouteOutcome::Failure => false,
            }),
            EventKind::Connect(_)
            | EventKind::Put(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Update(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::InterestSync(_)
            | EventKind::RoutingDecision(_)
            | EventKind::RouterSnapshot(_) => None,
        }
    }

    /// Returns the outcome of a GET operation event.
    ///
    /// Returns `Some(true)` for `GetSuccess`, `Some(false)` for `GetNotFound` or `GetFailure`,
    /// `None` for all other events (including GET requests and responses).
    pub fn get_outcome(&self) -> Option<bool> {
        match self {
            EventKind::Get(GetEvent::GetSuccess { .. }) => Some(true),
            EventKind::Get(GetEvent::GetNotFound { .. } | GetEvent::GetFailure { .. }) => {
                Some(false)
            }
            EventKind::Connect(_)
            | EventKind::Put(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Route(_)
            | EventKind::Update(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::InterestSync(_)
            | EventKind::RoutingDecision(_)
            | EventKind::RouterSnapshot(_) => None,
        }
    }

    /// Returns the elapsed time in milliseconds for a completed GET operation.
    ///
    /// Returns `Some(ms)` for `GetSuccess`, `GetNotFound`, or `GetFailure`,
    /// `None` for all other events.
    pub fn get_elapsed_ms(&self) -> Option<u64> {
        match self {
            EventKind::Get(GetEvent::GetSuccess { elapsed_ms, .. })
            | EventKind::Get(GetEvent::GetNotFound { elapsed_ms, .. })
            | EventKind::Get(GetEvent::GetFailure { elapsed_ms, .. }) => Some(*elapsed_ms),
            EventKind::Connect(_)
            | EventKind::Put(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Route(_)
            | EventKind::Update(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::InterestSync(_)
            | EventKind::RoutingDecision(_)
            | EventKind::RouterSnapshot(_) => None,
        }
    }

    /// Returns `true` if this is a ForwardingAck received event.
    pub fn is_forwarding_ack_received(&self) -> bool {
        matches!(self, EventKind::Get(GetEvent::ForwardingAckReceived { .. }))
    }

    /// Returns `true` if this is a GET response sent event (contract found and response dispatched).
    pub fn is_get_response_sent(&self) -> bool {
        matches!(self, EventKind::Get(GetEvent::ResponseSent { .. }))
    }

    /// Returns `true` if this is a CONNECT rejected event (a peer sent a
    /// `Rejected` upstream for a connect request).
    ///
    /// Used by the bootstrap-acceptance regression test (#4362) to count how
    /// many connect attempts were terminus-rejected during a cold-start sim.
    pub fn is_connect_rejected(&self) -> bool {
        matches!(self, EventKind::Connect(ConnectEvent::Rejected { .. }))
    }

    /// Returns `true` if this is a GET request event.
    pub fn is_get_request(&self) -> bool {
        matches!(self, EventKind::Get(GetEvent::Request { .. }))
    }

    /// Returns the HTL carried by a GET request event, `None` for all
    /// other events.
    ///
    /// Useful for distinguishing originator-side dispatch from relay
    /// hops in test analysis: the client driver's loopback Request is
    /// registered at the originating node with `htl == max_hops_to_live`,
    /// while every relay-received Request has already been decremented
    /// (#4361 — dispatched-vs-scheduled accounting).
    // Wildcard is deliberate, mirroring `hop_count`: this accessor cares
    // about exactly one variant; new variants should not require updates.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn get_request_htl(&self) -> Option<usize> {
        match self {
            EventKind::Get(GetEvent::Request { htl, .. }) => Some(*htl),
            _ => None,
        }
    }

    /// Returns whether this is a subscribe outcome event (success or failure).
    ///
    /// Returns `Some(true)` for `SubscribeSuccess`, `Some(false)` for the
    /// failure outcomes `SubscribeNotFound` and `SubscribeTimeout` (#3445),
    /// `None` for all other events (including subscribe requests/responses).
    pub fn subscribe_outcome(&self) -> Option<bool> {
        match self {
            EventKind::Subscribe(SubscribeEvent::SubscribeSuccess { .. }) => Some(true),
            EventKind::Subscribe(SubscribeEvent::SubscribeNotFound { .. })
            | EventKind::Subscribe(SubscribeEvent::SubscribeTimeout { .. }) => Some(false),
            EventKind::Connect(_)
            | EventKind::Put(_)
            | EventKind::Get(_)
            | EventKind::Subscribe(_)
            | EventKind::Route(_)
            | EventKind::Update(_)
            | EventKind::Transfer(_)
            | EventKind::Lifecycle(_)
            | EventKind::Ignored
            | EventKind::Disconnected { .. }
            | EventKind::Timeout { .. }
            | EventKind::TransportSnapshot(_)
            | EventKind::InterestSync(_)
            | EventKind::RoutingDecision(_)
            | EventKind::RouterSnapshot(_) => None,
        }
    }

    /// Returns `true` if this event is an update broadcast received by a peer.
    ///
    /// Matches `UpdateEvent::BroadcastReceived` — the moment a peer receives
    /// an update broadcast (before application). Used to verify that subscription
    /// interest is maintained across lease cycles.
    pub fn is_update_broadcast_received(&self) -> bool {
        matches!(
            self,
            EventKind::Update(UpdateEvent::BroadcastReceived { .. })
        )
    }

    /// Returns true if this is a Connect event.
    pub fn is_connect(&self) -> bool {
        matches!(self, EventKind::Connect(_))
    }

    /// Returns true if this is a Disconnected event.
    pub fn is_disconnected(&self) -> bool {
        matches!(self, EventKind::Disconnected { .. })
    }

    /// Returns true if this is a ConnectEvent::RequestReceived where accepted=true.
    pub fn is_connect_accepted(&self) -> bool {
        matches!(
            self,
            EventKind::Connect(ConnectEvent::RequestReceived { accepted: true, .. })
        )
    }

    /// Returns true if this is a ConnectEvent::RequestReceived where accepted=false.
    pub fn is_connect_not_accepted(&self) -> bool {
        matches!(
            self,
            EventKind::Connect(ConnectEvent::RequestReceived {
                accepted: false,
                ..
            })
        )
    }

    /// Returns true if this is a ConnectEvent::Connected.
    pub fn is_connect_connected(&self) -> bool {
        matches!(self, EventKind::Connect(ConnectEvent::Connected { .. }))
    }

    /// Returns true if this is a ConnectEvent::RequestSent with is_initial=true.
    pub fn is_connect_initiated(&self) -> bool {
        matches!(
            self,
            EventKind::Connect(ConnectEvent::RequestSent {
                is_initial: true,
                ..
            })
        )
    }

    /// Returns true if this is a terminus acceptance (accepted=true, forwarded_to=None).
    pub fn is_connect_terminus_accepted(&self) -> bool {
        matches!(
            self,
            EventKind::Connect(ConnectEvent::RequestReceived {
                accepted: true,
                forwarded_to: None,
                ..
            })
        )
    }

    /// Returns true if this is a terminus rejection (accepted=false, forwarded_to=None).
    pub fn is_connect_terminus_rejected(&self) -> bool {
        matches!(
            self,
            EventKind::Connect(ConnectEvent::RequestReceived {
                accepted: false,
                forwarded_to: None,
                ..
            })
        )
    }

    /// Returns true if this is a forwarded request (forwarded_to=Some).
    pub fn is_connect_forwarded(&self) -> bool {
        matches!(
            self,
            EventKind::Connect(ConnectEvent::RequestReceived {
                forwarded_to: Some(_),
                ..
            })
        )
    }

    /// Returns the open-connection count a peer had immediately after a
    /// `ConnectEvent::Connected` event (`this_peer_connection_count`), `None`
    /// for all other events.
    ///
    /// Used by the bootstrap-acceptance regression test (#4362) to chart how
    /// quickly nodes climb toward `min_connections` during cold start.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn connect_peer_connection_count(&self) -> Option<usize> {
        match self {
            EventKind::Connect(ConnectEvent::Connected {
                this_peer_connection_count,
                ..
            }) => Some(*this_peer_connection_count),
            _ => None,
        }
    }

    /// The two peers' addresses, `(this, connected)`, if this is a
    /// `ConnectEvent::Connected` event with both known; `None` otherwise.
    /// Lets a simulation test compare the mesh two runs formed.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn connect_connected_addrs(&self) -> Option<(std::net::SocketAddr, std::net::SocketAddr)> {
        match self {
            EventKind::Connect(ConnectEvent::Connected {
                this, connected, ..
            }) => Some((this.socket_addr()?, connected.socket_addr()?)),
            _ => None,
        }
    }

    /// The acceptor's address if this is a `ConnectEvent::ResponseReceived`
    /// event with a known acceptor address; `None` otherwise.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn connect_response_received_acceptor_addr(&self) -> Option<std::net::SocketAddr> {
        match self {
            EventKind::Connect(ConnectEvent::ResponseReceived { acceptor, .. }) => {
                acceptor.socket_addr()
            }
            _ => None,
        }
    }

    /// `(is_gateway, elapsed_ms)` if this is a `ConnectEvent::Connected` event;
    /// `None` otherwise.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn connect_connected_meta(&self) -> Option<(bool, Option<u64>)> {
        match self {
            EventKind::Connect(ConnectEvent::Connected {
                connection_type,
                elapsed_ms,
                ..
            }) => Some((
                matches!(connection_type, ConnectionType::Gateway),
                *elapsed_ms,
            )),
            _ => None,
        }
    }

    /// Returns the contract instance id if this is an UnsubscribeReceived event.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn unsubscribe_received_instance_id(&self) -> Option<&ContractInstanceId> {
        match self {
            EventKind::Subscribe(SubscribeEvent::UnsubscribeReceived { instance_id, .. }) => {
                Some(instance_id)
            }
            _ => None,
        }
    }

    /// Returns the contract instance id if this is an UnsubscribeSent event.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn unsubscribe_sent_instance_id(&self) -> Option<&ContractInstanceId> {
        match self {
            EventKind::Subscribe(SubscribeEvent::UnsubscribeSent { instance_id, .. }) => {
                Some(instance_id)
            }
            _ => None,
        }
    }

    /// Returns the `hop_count` recorded in this event, if any.
    ///
    /// Populated for terminal GET events (`GetSuccess`, `GetNotFound`,
    /// `GetFailure`) since PR #4245, and for terminal PUT/SUBSCRIBE
    /// events (`PutSuccess`, `SubscribeSuccess`, `SubscribeNotFound`)
    /// since PR #4248.  The value is the number of forward hops the
    /// originating request traversed before reaching its terminal state.
    /// Returns `None` for non-terminal events (e.g. `Request`) and for
    /// events that don't carry a hop_count field.
    #[allow(clippy::wildcard_enum_match_arm)]
    pub fn hop_count(&self) -> Option<usize> {
        match self {
            EventKind::Get(GetEvent::GetSuccess { hop_count, .. })
            | EventKind::Get(GetEvent::GetNotFound { hop_count, .. })
            | EventKind::Get(GetEvent::GetFailure { hop_count, .. })
            | EventKind::Put(PutEvent::PutSuccess { hop_count, .. })
            | EventKind::Subscribe(SubscribeEvent::SubscribeSuccess { hop_count, .. })
            | EventKind::Subscribe(SubscribeEvent::SubscribeNotFound { hop_count, .. }) => {
                *hop_count
            }
            _ => None,
        }
    }

    /// Returns the variant name of this event kind.
    pub fn variant_name(&self) -> &'static str {
        match self {
            EventKind::Connect(_) => "Connect",
            EventKind::Put(_) => "Put",
            EventKind::Get(_) => "Get",
            EventKind::Subscribe(_) => "Subscribe",
            EventKind::Route(_) => "Route",
            EventKind::Update(_) => "Update",
            EventKind::Transfer(_) => "Transfer",
            EventKind::Lifecycle(_) => "Lifecycle",
            EventKind::Ignored => "Ignored",
            EventKind::Disconnected { .. } => "Disconnected",
            EventKind::Timeout { .. } => "Timeout",
            EventKind::TransportSnapshot(_) => "TransportSnapshot",
            EventKind::InterestSync(_) => "InterestSync",
            EventKind::RoutingDecision(_) => "RoutingDecision",
            EventKind::RouterSnapshot(_) => "RouterSnapshot",
        }
    }
}

/// The type of connection between peers.
///
/// This helps understand network topology and debug connectivity issues.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum ConnectionType {
    /// Direct UDP connection between peers.
    Direct,
    /// Connection relayed through a gateway or other peer.
    Relayed,
    /// Connection to/from a gateway node.
    Gateway,
    /// Unknown connection type (for backwards compatibility or when detection fails).
    #[default]
    Unknown,
}

/// Reason for a peer disconnection.
///
/// Understanding disconnect reasons is critical for debugging network stability.
///
/// What production emits (via `Ring::prune_connection`):
/// - `Timeout`: nothing received for the transport idle timeout.
/// - `NetworkError("transport_closed")`: any other transport `recv` failure.
/// - `NetworkError("outbound_command_failed")`: a non-transient error while
///   executing an outbound command (message send, stream send/pipe).
/// - `NetworkError("undecodable_message")`: an inbound message failed to
///   deserialize.
/// - `Pruned`: local topology management (topology adjustment, deferred swap
///   drop).
/// - `Explicit(..)`: `unhealthy_peer`, `replaced_by_new_connection`,
///   `stale_gateway_link`, `suspend_resume`, `shutdown`,
///   `listener_channel_closed`, `unpromoted_transport`.
///
/// `ConnectionLimitReached` is passed for a connection refused at the cap,
/// but that connection never joined the ring, so no `disconnect` event is
/// emitted for it. `RemoteDropped` is only produced by
/// `P2pBridge::drop_connection` (test callers), and `Unresponsive` is not
/// produced at all: the transport has no close message, so a remote close
/// surfaces as `Timeout`.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum DisconnectReason {
    /// Connection was explicitly closed by local node.
    Explicit(String),
    /// Connection pruned due to topology optimization.
    Pruned,
    /// Connection timed out (no response within timeout period).
    Timeout,
    /// Network error (transport layer failure).
    NetworkError(String),
    /// Peer was unresponsive to keep-alive pings.
    Unresponsive,
    /// Connection dropped by the remote peer.
    RemoteDropped,
    /// Maximum connection limit reached.
    ConnectionLimitReached,
    /// Unknown reason (for backwards compatibility).
    #[default]
    Unknown,
}

impl DisconnectReason {
    /// Whether the connection ended because the peer went silent: the UDP
    /// idle timeout or keep-alive, or a QUIC path closed by the
    /// acknowledgement watch (the dark-path rule) or its stall count. Not a
    /// peer that closed, a reset, or a drop this node decided (#6637).
    pub(crate) fn is_peer_silence(&self) -> bool {
        use crate::transport::QuicPathEnd;
        match self {
            Self::Timeout | Self::Unresponsive => true,
            Self::Explicit(label) => QuicPathEnd::ALL
                .iter()
                .any(|end| end.label() == label && end.is_peer_silence()),
            Self::Pruned
            | Self::NetworkError(_)
            | Self::RemoteDropped
            | Self::ConnectionLimitReached
            | Self::Unknown => false,
        }
    }
}

/// **Deprecated**: This conversion uses fragile substring matching which can break
/// if error message formats change. Use DisconnectReason enum variants directly instead.
///
/// This impl exists only for backwards compatibility with the `disconnected()` helper.
/// New code should construct DisconnectReason variants directly.
impl From<Option<String>> for DisconnectReason {
    fn from(reason: Option<String>) -> Self {
        match reason {
            Some(s) if s.contains("pruned") => DisconnectReason::Pruned,
            Some(s) if s.contains("timeout") => DisconnectReason::Timeout,
            Some(s) if s.contains("unresponsive") => DisconnectReason::Unresponsive,
            Some(s) if s.contains("limit") => DisconnectReason::ConnectionLimitReached,
            Some(s) => DisconnectReason::Explicit(s),
            None => DisconnectReason::Unknown,
        }
    }
}

/// Connection lifecycle events.
///
/// Note on event format versioning: New variants are added at the end of enums
/// to maintain backwards compatibility with persisted AOF logs within a session.
/// AOF logs are session-scoped and cleared on restart, so cross-version
/// compatibility is not required.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
#[allow(clippy::large_enum_variant)] // Connected variant needs PeerKeyLocation for observability
pub(crate) enum ConnectEvent {
    /// Initial connection start (legacy event - see RequestSent/RequestReceived for detailed tracking).
    StartConnection {
        from: PeerId,
        /// Whether this is a connection to a gateway node.
        is_gateway: bool,
    },
    Connected {
        this: PeerKeyLocation,
        connected: PeerKeyLocation,
        /// Time elapsed since connection started (milliseconds).
        /// None when timing information is unavailable (e.g., connection events
        /// without transaction context).
        elapsed_ms: Option<u64>,
        /// Type of connection (direct, relayed, gateway).
        connection_type: ConnectionType,
        /// Smoothed RTT to the peer in milliseconds, if available.
        /// Currently `None` on ring-add emissions (`NetEventLog::connected`).
        latency_ms: Option<u64>,
        /// Number of open connections this peer has after this connection.
        /// Helps identify if a peer is having widespread connectivity issues.
        this_peer_connection_count: usize,
        /// The peer that initiated the connection (joiner), when known.
        /// Currently `None` on ring-add emissions (`NetEventLog::connected`).
        initiated_by: Option<PeerId>,
    },
    /// Connection process finished (legacy event - see RequestSent/RequestReceived/ResponseReceived for detailed tracking).
    Finished {
        initiator: PeerId,
        location: Location,
        /// Time elapsed since connection started (milliseconds).
        elapsed_ms: Option<u64>,
    },

    // === Protocol Message Events ===
    // These track the actual ConnectRequest/Response messages flowing through the network,
    // enabling visualization of message routing paths in the dashboard.
    /// A ConnectRequest message was sent (by joiner or forwarded by relay).
    RequestSent {
        /// The target ring location this request is routing toward.
        desired_location: Location,
        /// The joiner's identity and location.
        joiner: PeerKeyLocation,
        /// The peer we're sending this request to.
        target: PeerKeyLocation,
        /// Remaining hops-to-live.
        ttl: u8,
        /// True if this is the initial send from the joiner (not a forward).
        is_initial: bool,
    },
    /// A ConnectRequest message was received.
    RequestReceived {
        /// The target ring location this request is routing toward.
        desired_location: Location,
        /// The joiner's identity and location.
        joiner: PeerKeyLocation,
        /// The socket address of the peer that sent us this request.
        from_addr: std::net::SocketAddr,
        /// The peer that sent us this request (if we have them in our connection table).
        /// None when receiving from a new joiner who isn't connected yet.
        from_peer: Option<PeerKeyLocation>,
        /// Where we're forwarding to (None if we're at terminus).
        forwarded_to: Option<PeerKeyLocation>,
        /// Whether we accepted this connection request.
        accepted: bool,
        /// Remaining hops-to-live when received.
        ttl: u8,
    },
    /// A ConnectResponse message was sent (acceptor sending back to joiner).
    ResponseSent {
        /// The acceptor (us) who is accepting the connection.
        acceptor: PeerKeyLocation,
        /// The joiner we're accepting.
        joiner: PeerKeyLocation,
    },
    /// A ConnectResponse message was received (joiner receiving from acceptor).
    ResponseReceived {
        /// The acceptor who accepted our connection request.
        acceptor: PeerKeyLocation,
        /// Time elapsed since we sent the original request (milliseconds).
        elapsed_ms: u64,
    },
    /// A ConnectRequest was rejected (sent back to upstream).
    Rejected {
        /// The target ring location that was being requested.
        desired_location: Location,
        /// Reason for rejection.
        reason: String,
    },
}

/// Reason for operation failure.
///
/// Understanding failure reasons helps debug network and contract issues.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum OperationFailure {
    /// Connection to peer dropped during operation.
    ConnectionDropped,
    /// Operation exceeded maximum retries.
    MaxRetriesExceeded { retries: usize },
    /// HTL (hops to live) exhausted before finding result.
    HtlExhausted,
    /// No peers available in the ring to route to.
    NoPeersAvailable,
    /// Contract handler returned an error.
    ContractError(String),
    /// Operation timed out.
    Timeout,
    /// Other failure with description.
    Other(String),
}

impl std::fmt::Display for ConnectionType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ConnectionType::Direct => write!(f, "direct"),
            ConnectionType::Relayed => write!(f, "relayed"),
            ConnectionType::Gateway => write!(f, "gateway"),
            ConnectionType::Unknown => write!(f, "unknown"),
        }
    }
}

impl std::fmt::Display for DisconnectReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DisconnectReason::Explicit(reason) => write!(f, "explicit: {}", reason),
            DisconnectReason::Pruned => write!(f, "pruned"),
            DisconnectReason::Timeout => write!(f, "timeout"),
            DisconnectReason::NetworkError(err) => write!(f, "network_error: {}", err),
            DisconnectReason::Unresponsive => write!(f, "unresponsive"),
            DisconnectReason::RemoteDropped => write!(f, "remote_dropped"),
            DisconnectReason::ConnectionLimitReached => write!(f, "connection_limit_reached"),
            DisconnectReason::Unknown => write!(f, "unknown"),
        }
    }
}

impl std::fmt::Display for OperationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OperationFailure::ConnectionDropped => write!(f, "connection_dropped"),
            OperationFailure::MaxRetriesExceeded { retries } => {
                write!(f, "max_retries_exceeded: {}", retries)
            }
            OperationFailure::HtlExhausted => write!(f, "htl_exhausted"),
            OperationFailure::NoPeersAvailable => write!(f, "no_peers_available"),
            OperationFailure::ContractError(err) => write!(f, "contract_error: {}", err),
            OperationFailure::Timeout => write!(f, "timeout"),
            OperationFailure::Other(reason) => write!(f, "other: {}", reason),
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub(crate) enum PutEvent {
    Request {
        id: Transaction,
        requester: PeerKeyLocation,
        key: ContractKey,
        target: PeerKeyLocation,
        /// Hops to live - remaining hops before request fails.
        htl: usize,
        timestamp: u64,
    },
    PutSuccess {
        id: Transaction,
        requester: PeerKeyLocation,
        target: PeerKeyLocation,
        key: ContractKey,
        /// Number of hops the request traversed (initial HTL - remaining HTL).
        hop_count: Option<usize>,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
        /// Short hash of the stored state (first 4 bytes of Blake3, 8 hex chars).
        state_hash: Option<String>,
        /// Size of the stored state in bytes.
        state_size: Option<usize>,
    },
    /// Put operation failed.
    PutFailure {
        id: Transaction,
        requester: PeerKeyLocation,
        target: PeerKeyLocation,
        key: ContractKey,
        /// Number of hops the request traversed before failure.
        hop_count: Option<usize>,
        /// Reason for the failure.
        reason: OperationFailure,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
    },
    /// Put response being sent back to the requester.
    ///
    /// Tracks when this peer sends a successful put response to an upstream peer.
    /// This provides sender-side visibility for debugging message routing.
    ResponseSent {
        id: Transaction,
        /// The peer sending the response.
        from: PeerKeyLocation,
        /// The peer receiving the response.
        to: PeerKeyLocation,
        key: ContractKey,
        timestamp: u64,
    },
    BroadcastEmitted {
        id: Transaction,
        upstream: PeerKeyLocation,
        /// subscribed peers
        broadcast_to: Vec<PeerKeyLocation>,
        broadcasted_to: usize,
        /// key of the contract which value was being updated
        key: ContractKey,
        /// value that was put
        value: WrappedState,
        sender: PeerKeyLocation,
        timestamp: u64,
        /// Short hash of the broadcast state (first 4 bytes of Blake3, 8 hex chars).
        state_hash: Option<String>,
    },
    BroadcastReceived {
        id: Transaction,
        /// peer who started the broadcast op
        requester: PeerKeyLocation,
        /// key of the contract which value was being updated
        key: ContractKey,
        /// value that was put
        value: WrappedState,
        /// target peer
        target: PeerKeyLocation,
        timestamp: u64,
        /// Short hash of the received state (first 4 bytes of Blake3, 8 hex chars).
        state_hash: Option<String>,
    },
}

impl PutEvent {
    /// Returns the contract key for this event.
    fn contract_key(&self) -> ContractKey {
        match self {
            PutEvent::Request { key, .. }
            | PutEvent::PutSuccess { key, .. }
            | PutEvent::PutFailure { key, .. }
            | PutEvent::ResponseSent { key, .. }
            | PutEvent::BroadcastEmitted { key, .. }
            | PutEvent::BroadcastReceived { key, .. } => *key,
        }
    }

    /// Returns the state hash if available.
    fn state_hash(&self) -> Option<&str> {
        match self {
            PutEvent::PutSuccess { state_hash, .. }
            | PutEvent::BroadcastEmitted { state_hash, .. }
            | PutEvent::BroadcastReceived { state_hash, .. } => state_hash.as_deref(),
            PutEvent::Request { .. }
            | PutEvent::PutFailure { .. }
            | PutEvent::ResponseSent { .. } => None,
        }
    }

    /// Returns the state hash only for events representing stored state.
    ///
    /// Only returns hash for PutSuccess (state actually stored locally).
    /// Does NOT return hash for BroadcastEmitted/BroadcastReceived (state in transit).
    fn stored_state_hash(&self) -> Option<&str> {
        match self {
            PutEvent::PutSuccess { state_hash, .. } => state_hash.as_deref(),
            PutEvent::Request { .. }
            | PutEvent::PutFailure { .. }
            | PutEvent::ResponseSent { .. }
            | PutEvent::BroadcastEmitted { .. }
            | PutEvent::BroadcastReceived { .. } => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub(crate) enum UpdateEvent {
    Request {
        id: Transaction,
        requester: PeerKeyLocation,
        key: ContractKey,
        target: PeerKeyLocation,
        timestamp: u64,
    },
    UpdateSuccess {
        id: Transaction,
        requester: PeerKeyLocation,
        target: PeerKeyLocation,
        key: ContractKey,
        timestamp: u64,
        /// Short hash of state before update (first 4 bytes of Blake3, 8 hex chars).
        state_hash_before: Option<String>,
        /// Short hash of state after update (first 4 bytes of Blake3, 8 hex chars).
        state_hash_after: Option<String>,
        /// Size of the state after update in bytes.
        state_size: Option<usize>,
    },
    BroadcastEmitted {
        id: Transaction,
        upstream: PeerKeyLocation,
        /// subscribed peers
        broadcast_to: Vec<PeerKeyLocation>,
        broadcasted_to: usize,
        /// key of the contract which value was being updated
        key: ContractKey,
        /// value that was updated
        value: WrappedState,
        sender: PeerKeyLocation,
        timestamp: u64,
        /// Short hash of the broadcast state (first 4 bytes of Blake3, 8 hex chars).
        state_hash: Option<String>,
    },
    /// Update operation failed.
    UpdateFailure {
        id: Transaction,
        requester: PeerKeyLocation,
        target: PeerKeyLocation,
        key: ContractKey,
        /// Reason for the failure.
        reason: OperationFailure,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
    },
    /// Emitted after broadcasting completes with delta sync statistics.
    /// This provides telemetry for monitoring delta sync effectiveness.
    BroadcastComplete {
        id: Transaction,
        key: ContractKey,
        /// Number of peers that received a delta update.
        delta_sends: usize,
        /// Number of peers that received full state (no cached summary or delta failed).
        full_state_sends: usize,
        /// Total bytes saved by sending deltas instead of full state.
        /// Calculated as sum of (state_size - delta_size) for each delta send.
        bytes_saved: u64,
        /// Size of the full state in bytes.
        state_size: usize,
        timestamp: u64,
    },
    BroadcastReceived {
        id: Transaction,
        /// peer who started the broadcast op
        requester: PeerKeyLocation,
        /// key of the contract which value was being updated
        key: ContractKey,
        /// value that was updated
        value: WrappedState,
        /// target peer
        target: PeerKeyLocation,
        timestamp: u64,
        /// Short hash of the received state (first 4 bytes of Blake3, 8 hex chars).
        state_hash: Option<String>,
    },
    /// Emitted after a broadcast update has been applied locally.
    /// This captures the resulting state after the delta/merge operation,
    /// enabling state convergence monitoring across the network.
    BroadcastApplied {
        id: Transaction,
        /// key of the contract which value was updated
        key: ContractKey,
        /// this peer (where the update was applied)
        target: PeerKeyLocation,
        timestamp: u64,
        /// Short hash of the incoming broadcast state (before merge).
        state_hash_before: Option<String>,
        /// Short hash of the resulting state (after merge).
        state_hash_after: Option<String>,
        /// Whether the local state actually changed after applying the update.
        changed: bool,
        /// Size of the state after applying the update in bytes.
        state_size: usize,
    },
    /// Emitted after handle_broadcast_state_change() completes with a full
    /// breakdown of why each potential peer was or was not sent the broadcast.
    /// This enables diagnosing missed broadcast deliveries (issue #3046).
    BroadcastDeliverySummary {
        key: ContractKey,
        proximity_found: usize,
        proximity_resolve_failed: usize,
        interest_found: usize,
        interest_resolve_failed: usize,
        skipped_self: usize,
        skipped_sender: usize,
        skipped_summary_match: usize,
        targets_sent: usize,
        send_failed: usize,
        timestamp: u64,
    },
}

impl UpdateEvent {
    /// Returns the contract key for this event.
    fn contract_key(&self) -> ContractKey {
        match self {
            UpdateEvent::Request { key, .. }
            | UpdateEvent::UpdateSuccess { key, .. }
            | UpdateEvent::BroadcastEmitted { key, .. }
            | UpdateEvent::BroadcastComplete { key, .. }
            | UpdateEvent::BroadcastReceived { key, .. }
            | UpdateEvent::BroadcastApplied { key, .. }
            | UpdateEvent::UpdateFailure { key, .. }
            | UpdateEvent::BroadcastDeliverySummary { key, .. } => *key,
        }
    }

    /// Returns the state hash if available (uses state_hash_after for success/applied events).
    fn state_hash(&self) -> Option<&str> {
        match self {
            UpdateEvent::UpdateSuccess {
                state_hash_after, ..
            }
            | UpdateEvent::BroadcastApplied {
                state_hash_after, ..
            } => state_hash_after.as_deref(),
            UpdateEvent::BroadcastEmitted { state_hash, .. }
            | UpdateEvent::BroadcastReceived { state_hash, .. } => state_hash.as_deref(),
            UpdateEvent::Request { .. }
            | UpdateEvent::UpdateFailure { .. }
            | UpdateEvent::BroadcastComplete { .. }
            | UpdateEvent::BroadcastDeliverySummary { .. } => None,
        }
    }

    /// Returns the state hash only for events representing stored state.
    ///
    /// Only returns hash for:
    /// - UpdateSuccess: State was updated locally
    /// - BroadcastApplied: State was stored after applying received broadcast
    ///
    /// Does NOT return hash for:
    /// - BroadcastReceived: Incoming state not yet applied
    /// - BroadcastEmitted: Outgoing state being sent
    fn stored_state_hash(&self) -> Option<&str> {
        match self {
            UpdateEvent::UpdateSuccess {
                state_hash_after, ..
            }
            | UpdateEvent::BroadcastApplied {
                state_hash_after, ..
            } => state_hash_after.as_deref(),
            UpdateEvent::Request { .. }
            | UpdateEvent::UpdateFailure { .. }
            | UpdateEvent::BroadcastEmitted { .. }
            | UpdateEvent::BroadcastComplete { .. }
            | UpdateEvent::BroadcastReceived { .. }
            | UpdateEvent::BroadcastDeliverySummary { .. } => None,
        }
    }
}

/// Client-visible outcome of a completed GET operation, carried by
/// [`GetEvent::ClientTerminal`].
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub(crate) enum GetTerminalOutcome {
    /// State was delivered to the client.
    Success,
    /// At least one reachable peer returned a definitive NotFound — the
    /// contract was not located in the network.
    NotFound,
    /// The retry budget was exhausted by timeouts / unroutable attempts
    /// without a definitive NotFound. Previously this returned NotFound to
    /// the client with NO telemetry event at all.
    TimeoutExhausted,
}

impl GetTerminalOutcome {
    /// Stable string form used in the OTLP `outcome` field.
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            GetTerminalOutcome::Success => "success",
            GetTerminalOutcome::NotFound => "not_found",
            GetTerminalOutcome::TimeoutExhausted => "timeout_exhausted",
        }
    }
}

/// Why the client GET retry loop gave up advancing to a new peer, carried by
/// [`GetEvent::ClientTerminal`] on the `RetryLoopOutcome::Exhausted` path
/// only (`None` on a terminal reply). This is the discriminator #5252 asked
/// for: separating "we asked peers and none had it" from "we ran out of
/// distinct peers to ask" was previously only a `debug!` log line
/// (`crates/core/src/operations/get/op_ctx_task.rs`), which never runs in a
/// release build (`release_max_level_info`) and was never wired to reach the
/// telemetry collector even if it had.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub(crate) enum GetExhaustionReason {
    /// `advance_to_next_peer` hit `MAX_RETRIES` peer advancements — the
    /// retry budget, not candidate supply, ended the search.
    RetryBudget,
    /// `advance_to_next_peer` had budget remaining but neither
    /// `k_closest_potentially_hosting` nor the bootstrap-gateway fallback
    /// produced a candidate — the search ran out of distinct peers to ask
    /// before it ran out of retries. A TOPOLOGY signal: this node has no
    /// (further) usable routing option for the key.
    NoRoutingCandidates,
    /// The ring returned a candidate that carried no socket address, so it
    /// was unusable as a wire target.
    ///
    /// **Expect zero of these. No current production path can produce one.**
    /// This is defence-in-depth against a future regression, NOT an observed
    /// condition — do not wait for a spike here as a ring-health signal, and
    /// do not read its absence as evidence that anything was measured.
    ///
    /// The reason it cannot fire is upstream of this crate's GET code:
    /// `k_closest_potentially_hosting` sources candidates only from
    /// `ConnectionManager::get_connections_by_location`, and every production
    /// write to `connections_by_location` stores a `PeerAddr::Known` —
    /// `add_connection` takes a `SocketAddr`, and `prune_connection` only
    /// removes. The getter hands back a clone, so
    /// no caller can mutate a stored entry back to `PeerAddr::Unknown`
    /// either. `socket_addr()` is therefore always `Some`, which makes
    /// `k_closest_potentially_hosting`'s addressless branch — and this
    /// variant with it — unreachable today.
    ///
    /// It is kept, and kept SEPARATE from `NoRoutingCandidates`, because the
    /// two would need different investigations if the invariant ever broke:
    /// an empty candidate set is a topology dead-end, whereas a malformed
    /// entry in a non-empty set is a local ring defect. Should a sibling of
    /// `add_connection` ever admit an addressless peer, this fires (with a
    /// `warn!` at the return site in
    /// `get::op_ctx_task::advance_to_next_peer`) instead of being silently
    /// miscounted as a topology problem.
    ///
    /// Sequencing note for whoever revisits this: `k_closest_potentially_`
    /// `hosting` deliberately ADMITS addressless candidates past its
    /// addr-keyed filters (skip list, dedup, transient, readiness), so the
    /// ring layer would pass one through. It is the router that then decides
    /// their fate, and only above `MIN_EVENTS_FOR_PREDICTION`: below that
    /// threshold it `filter_map`s on `peer.location()` and DROPS them, while
    /// above it they survive with a default distance. So fixing the
    /// insertion-side invariant is what would make this variant live —
    /// nothing on the GET side needs to change.
    AddresslessCandidate,
    /// The search ended with this node having no connection at all, and the
    /// client was told so (`ErrorKind::EmptyRing`) rather than `NotFound`
    /// (#4166). A LOCAL connectivity signal: it says nothing about the key.
    NotConnected,
}

impl GetExhaustionReason {
    /// Stable snake_case string for the OTLP/json export.
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            GetExhaustionReason::RetryBudget => "retry_budget",
            GetExhaustionReason::NoRoutingCandidates => "no_routing_candidates",
            GetExhaustionReason::AddresslessCandidate => "addressless_candidate",
            GetExhaustionReason::NotConnected => "not_connected",
        }
    }
}

/// Why a streamed (> 64 KB `streaming_threshold`) GET transfer aborted before
/// its state could be assembled and cached. Telemetry-only; carried on
/// [`GetEvent::ClientTerminal`] so analysts can see WHERE large fetches fail
/// (~50% of large fetches were failing with only a stringified cause). `None`
/// on success and on non-streaming terminals.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub(crate) enum StreamAbortCause {
    /// No inbound stream was ever claimed (claim timed out / errored); zero
    /// fragments observed.
    ClaimTimeout,
    /// A claimed stream stalled — no fragment arrived within the inactivity
    /// window.
    InactivityTimeout,
    /// The stream was cancelled / the connection closed mid-transfer.
    Cancelled,
    /// All fragments arrived but the assembled bytes failed to deserialize into
    /// a GET streaming payload.
    Deserialize,
    /// The assembled payload was structurally invalid (key mismatch, missing
    /// state, or a bad fragment reported by the transport).
    PayloadInvalid,
    /// A claimed stream's bytes arrived below its minimum progress rate.
    BelowMinimumRate,
}

impl StreamAbortCause {
    /// Stable snake_case string for the OTLP/json export.
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            StreamAbortCause::ClaimTimeout => "claim_timeout",
            StreamAbortCause::InactivityTimeout => "inactivity_timeout",
            StreamAbortCause::Cancelled => "cancelled",
            StreamAbortCause::Deserialize => "deserialize",
            StreamAbortCause::PayloadInvalid => "payload_invalid",
            StreamAbortCause::BelowMinimumRate => "below_minimum_rate",
        }
    }
}

/// GET operation events for tracking the lifecycle of contract retrieval.
///
/// Similar to `PutEvent`, this enum captures the full sequence of a Get operation:
/// - Request initiation
/// - Success when contract is found
/// - NotFound when contract doesn't exist after search
/// - Failure when operation fails due to network/system errors
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub(crate) enum GetEvent {
    /// A Get request was initiated or received.
    Request {
        id: Transaction,
        /// The peer initiating or receiving the request.
        requester: PeerKeyLocation,
        /// Contract instance being requested (full key may not be known yet).
        instance_id: ContractInstanceId,
        /// Target peer (with hop-by-hop routing, this is the current node).
        target: PeerKeyLocation,
        /// Hops remaining before giving up.
        htl: usize,
        timestamp: u64,
        /// Peer this node received the request from (the hop edge into this
        /// node). `None` on the originator or when the sender is not a known
        /// connection. Together with `target` on the forward event this lets
        /// per-tx hop chains be reconstructed.
        upstream: Option<PeerKeyLocation>,
        /// Ring location of the requested contract instance (a float in
        /// [0, 1)); derived from `instance_id`, which is already emitted.
        key_location: Option<Location>,
    },
    /// Contract was successfully retrieved.
    GetSuccess {
        id: Transaction,
        requester: PeerKeyLocation,
        target: PeerKeyLocation,
        /// Full contract key (only available after successful retrieval).
        key: ContractKey,
        /// Number of hops the request traversed.
        hop_count: Option<usize>,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
        /// Short hash of the retrieved state (first 4 bytes of Blake3, 8 hex chars).
        state_hash: Option<String>,
    },
    /// Contract was not found after exhaustive search.
    GetNotFound {
        id: Transaction,
        requester: PeerKeyLocation,
        /// Contract instance that was searched for.
        instance_id: ContractInstanceId,
        target: PeerKeyLocation,
        /// Number of hops the request traversed before exhaustion.
        hop_count: Option<usize>,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
        /// Ring location of the searched contract instance.
        key_location: Option<Location>,
        /// Relay hops only: total milliseconds this relay spent waiting on
        /// downstream peers (replies, timeouts and send failures) before
        /// giving up. `None` when no downstream wait applies (HTL exhausted).
        downstream_wait_ms: Option<u64>,
        /// Relay hops only: how many downstream attempts hit the per-attempt
        /// deadline (`OPERATION_TTL`) with no reply. Send errors and
        /// disconnects are NOT counted here; they still add to
        /// `downstream_wait_ms`.
        downstream_timeout_attempts: Option<u32>,
    },
    /// Get operation failed due to network or system error.
    GetFailure {
        id: Transaction,
        requester: PeerKeyLocation,
        /// Contract instance that was searched for.
        instance_id: ContractInstanceId,
        target: PeerKeyLocation,
        /// Number of hops the request traversed before failure.
        hop_count: Option<usize>,
        /// Reason for the failure.
        reason: OperationFailure,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
    },
    /// Get response being sent back to the requester.
    ///
    /// Tracks when this peer sends a get response (success or not found) to an upstream peer.
    /// This provides sender-side visibility for debugging message routing and understanding
    /// how search results propagate back through the network.
    ResponseSent {
        id: Transaction,
        /// The peer sending the response.
        from: PeerKeyLocation,
        /// The peer receiving the response.
        to: PeerKeyLocation,
        key: Option<ContractKey>,
        timestamp: u64,
        /// `Some(true)` for a Found response (inline or the streaming
        /// header), `Some(false)` for NotFound.
        found: Option<bool>,
        /// Ring location of the requested contract instance.
        key_location: Option<Location>,
    },
    /// A relay peer sent a ForwardingAck to its upstream peer.
    ///
    /// Emitted when a relay peer forwards a GET request deeper and ACKs the upstream
    /// to signal "I'm working on it". This prevents the upstream's GC task from treating
    /// the relay as dead — but also disables speculative retry (#3570).
    ForwardingAckSent {
        id: Transaction,
        /// The relay peer sending the ACK.
        from: PeerKeyLocation,
        /// The upstream peer receiving the ACK.
        to: PeerKeyLocation,
        instance_id: ContractInstanceId,
        timestamp: u64,
    },
    /// An upstream peer received a ForwardingAck from a downstream relay.
    ///
    /// When received, `ack_received` is set to `true`, which prevents the GC task
    /// from launching speculative retries. If the downstream chain then stalls
    /// (downstream peer never formally disconnects), the originator waits the full
    /// OPERATION_TTL with no recovery (#3570). Formal disconnect of the immediate
    /// downstream peer now wakes the parked driver sub-ms via
    /// `handle_orphaned_transactions` (#4154); the no-recovery window remains for
    /// silent stalls / slow-loris where no disconnect signal arrives.
    ForwardingAckReceived {
        id: Transaction,
        /// The peer that received the ACK (originator or intermediate relay).
        receiver: PeerKeyLocation,
        instance_id: ContractInstanceId,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
    },
    /// Authoritative client-visible terminal outcome of a GET operation,
    /// emitted exactly ONCE per client GET op (and once per sub-op GET,
    /// tagged `is_sub_op`) from the originator / sub-op driver at completion.
    ///
    /// Unlike [`GetEvent::GetSuccess`] — which `register.rs` synthesizes
    /// inline from a `GetMsg::Response{Found}` header and therefore MISSES
    /// every streaming (> 64 KB `streaming_threshold`) success delivered as
    /// `GetMsg::ResponseStreaming` (which falls through to `_ => Ignored`) —
    /// this fires from the driver's terminal arm, so it captures ALL
    /// client-visible outcomes including streaming successes. It is the
    /// authoritative findability signal; `is_sub_op = true` marks
    /// repair / renewal / related sub-op GETs so analysts can exclude them
    /// from client-findability metrics.
    ClientTerminal {
        id: Transaction,
        requester: PeerKeyLocation,
        instance_id: ContractInstanceId,
        /// Full contract key on the success path; `None` for
        /// not-found / timeout-exhausted (the key is only known once a
        /// terminal Found / streaming reply arrives).
        key: Option<ContractKey>,
        outcome: GetTerminalOutcome,
        /// Payload delivered via `ResponseStreaming` (> 64 KB) rather than
        /// inline — the class of success the inline `GetSuccess` path
        /// could not observe.
        streamed: bool,
        /// Sub-operation GET (phantom-repair, renewal, related-fetch);
        /// excluded from client-findability metrics.
        is_sub_op: bool,
        /// GET requests actually SENT before this terminal outcome — one per
        /// `build_request`, taken from `driver.requests_sent`. `1` means the
        /// terminal arrived on the first request sent; `0` is the convention
        /// for a client GET served from a LOCAL copy that never entered the
        /// driver at all (see `emit_local_get_terminal_event`), which is the
        /// only way a `ClientTerminal` carries `0`.
        ///
        /// **Do not use `attempts` to split network from local successes.**
        /// This comment used to recommend exactly that (`attempts >= 1` =
        /// "network GET findability"); #4852 P2 abandoned the split in the
        /// code but left the comment stale, and the stale advice then produced
        /// a published GET success rate an order of magnitude off (#5248). It
        /// is wrong because a loopback `LocalCompletion` — the driver's own
        /// Request echoed back when the originator itself holds the contract —
        /// increments `requests_sent` with no network round-trip, so
        /// `attempts >= 1` counts those local completions as network
        /// successes. The split the node uses is `hop_count` (see below and
        /// [`crate::tracing::summarize_client_get_outcomes`], pinned by
        /// `client_loopback_completion_counts_as_local`).
        attempts: usize,
        /// Forward-path hop count when carried by the terminal reply, which in
        /// practice means only the inline-`Found` terminal: `GetMsg::Response`
        /// carries `hop_count`, `GetMsg::ResponseStreaming` does not. `None`
        /// on the streaming, loopback-`LocalCompletion`, local-hit and
        /// retry-exhausted paths; `Some(0)` when the reply reported no forward
        /// hop (an originator loopback). `None` therefore does NOT mean "the
        /// GET is known to have traversed zero hops", only that no hop count
        /// was reported.
        ///
        /// `hop_count >= 1` is the network-vs-local test
        /// [`crate::tracing::summarize_client_get_outcomes`] applies, and the
        /// field is exported verbatim in the OTLP event body (`null` for
        /// `None`), so a downstream consumer applying the same test computes
        /// exactly what the node computes. Know its bias before quoting it as
        /// a findability rate: because a streamed reply carries no hop count,
        /// **every streaming (> 64 KB `streaming_threshold`) network success
        /// is classified LOCAL**, so `hop_count >= 1` UNDER-counts network
        /// successes wherever large contracts dominate (#5471). Neither field
        /// gives an exact split — `attempts >= 1` over-counts by including
        /// loopback completions, `hop_count >= 1` under-counts by excluding
        /// streamed ones.
        hop_count: Option<usize>,
        /// Fragments received on the streaming path. `None` for non-streaming
        /// terminals and where no stream was ever claimed. On the streaming
        /// SUCCESS path it is the total fragments received; on the streaming
        /// FAILURE path it is the last assembly attempt's count. Isolates WHERE
        /// a large fetch died (paired with `total_fragments`).
        fragments_received: Option<u32>,
        /// Total fragments the streamed payload expected. `None` for
        /// non-streaming terminals or when no stream was ever claimed.
        total_fragments: Option<u32>,
        /// Why a streamed GET aborted; `None` on success and on non-streaming
        /// terminals. Streaming outcomes flow EXCLUSIVELY through this event
        /// (the inline `GetSuccess`/`GetFailure` paths miss them — see #4796),
        /// so this is the only terminal that can carry the abort cause.
        stream_abort_cause: Option<StreamAbortCause>,
        /// Why the retry loop gave up advancing to a new peer (#5252):
        /// `Some` only on the `RetryLoopOutcome::Exhausted` path (`outcome`
        /// is `NotFound` or `TimeoutExhausted`); `None` when a terminal reply
        /// was actually received (`outcome = Success`, or a streaming
        /// failure that still reached a terminal header). See
        /// [`GetExhaustionReason`].
        ///
        /// **This event carries NO distinct-peer count, and `attempts` is not
        /// one.** `attempts` is `driver.requests_sent` — REQUESTS SENT, one
        /// per `build_request` — and two mechanisms send more than one
        /// request to the SAME peer without an intervening peer advance:
        /// the infra-retry arm in `operations::op_ctx` (`OpError::`
        /// `NotificationError`) `continue`s WITHOUT calling
        /// `driver.advance()`, and `drive_get_with_assembly_retry` re-enters
        /// the loop after a streaming-assembly failure.
        ///
        /// Concretely: `infra_retries` is declared ONCE outside the retry
        /// loop and never reset, so it is a whole-loop cap of
        /// `MAX_INFRA_RETRIES` = 3 same-peer resends — not 3 per peer — and
        /// production's own arithmetic is
        /// `attempt_count.saturating_sub(infra_retries)`. So `attempts = 6`
        /// can mean as few as THREE distinct peers were contacted, and fewer
        /// still once `drive_get_with_assembly_retry` re-enters the loop with
        /// a fresh `infra_retries` budget. The shortfall is not derivable
        /// from this event. Do not quote `attempts` as a peer count; the
        /// per-peer breakdown lives in the node's route events, not here.
        ///
        /// (An earlier revision did carry a `peer_advancements` field taken
        /// from `advance_to_next_peer`'s `retries` counter, but `retries`
        /// increments BEFORE the candidate lookup, so it overcounted by one
        /// whenever the search ended without a candidate — review caught
        /// this and the field was dropped rather than shipped with a
        /// footnote. Mis-stating a peer count is the exact error #5252
        /// exists to prevent.)
        exhaustion_reason: Option<GetExhaustionReason>,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
    },
}

impl GetEvent {
    /// Returns the contract key for this event if available.
    /// Only GetSuccess, ResponseSent, and ClientTerminal may have the full
    /// key; other variants have instance_id.
    fn contract_key(&self) -> Option<ContractKey> {
        match self {
            GetEvent::GetSuccess { key, .. } => Some(*key),
            GetEvent::ResponseSent { key, .. } => *key,
            GetEvent::ClientTerminal { key, .. } => *key,
            GetEvent::Request { .. }
            | GetEvent::GetNotFound { .. }
            | GetEvent::GetFailure { .. }
            | GetEvent::ForwardingAckSent { .. }
            | GetEvent::ForwardingAckReceived { .. } => None,
        }
    }
}

/// SUBSCRIBE operation events for tracking the lifecycle of contract subscriptions.
///
/// Similar to `GetEvent` and `PutEvent`, this enum captures the full sequence of a Subscribe operation:
/// - Request initiation
/// - Success when subscription is established
/// - NotFound when contract doesn't exist after search
/// - Hosting state changes (local client subscriptions)
///
/// # Serialization Compatibility
///
/// Discriminants 6-10 are reserved for removed variants (2026-01 lease-based refactor).
/// New variants should be added after `_Reserved10` (discriminant 11+).
#[derive(Debug, PartialEq, Clone, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub(crate) enum SubscribeEvent {
    /// A Subscribe request was initiated or received.
    Request {
        id: Transaction,
        /// The peer initiating or receiving the request.
        requester: PeerKeyLocation,
        /// Contract instance being subscribed to (full key may not be known yet).
        instance_id: ContractInstanceId,
        /// Target peer (with hop-by-hop routing, this is the current node).
        target: PeerKeyLocation,
        /// Hops remaining before giving up.
        htl: usize,
        timestamp: u64,
    },
    /// Subscription was successfully established.
    SubscribeSuccess {
        id: Transaction,
        /// Full contract key (only available after successful subscription).
        key: ContractKey,
        /// Location where subscription was established.
        at: PeerKeyLocation,
        /// Number of hops the request traversed.
        hop_count: Option<usize>,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
        requester: PeerKeyLocation,
    },
    /// Contract was not found after exhaustive search.
    SubscribeNotFound {
        id: Transaction,
        requester: PeerKeyLocation,
        /// Contract instance that was searched for.
        instance_id: ContractInstanceId,
        target: PeerKeyLocation,
        /// Number of hops the request traversed before exhaustion.
        hop_count: Option<usize>,
        /// Time elapsed since operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
    },
    /// Subscribe response being sent back to the requester.
    ///
    /// Tracks when this peer sends a subscribe response (success or not found) to an upstream peer.
    /// This provides sender-side visibility for debugging subscription propagation.
    ResponseSent {
        id: Transaction,
        /// The peer sending the response.
        from: PeerKeyLocation,
        /// The peer receiving the response.
        to: PeerKeyLocation,
        key: Option<ContractKey>,
        timestamp: u64,
    },
    /// A local client started hosting a contract (via WebSocket subscription).
    ///
    /// This event fires when a local application subscribes to a contract,
    /// indicating this peer is now interested in receiving updates for the contract.
    HostingStarted {
        /// Contract instance being hosted.
        instance_id: ContractInstanceId,
        timestamp: u64,
    },
    /// A local client stopped hosting a contract (last WebSocket client unsubscribed).
    ///
    /// This event fires when the last local client unsubscribes from a contract,
    /// indicating this peer no longer has local interest in the contract.
    HostingStopped {
        /// Contract instance that is no longer being hosted locally.
        instance_id: ContractInstanceId,
        /// Reason for stopping hosting.
        reason: HostingStoppedReason,
        timestamp: u64,
    },
    // Reserved discriminants 6-10 for removed variants (2026-01 lease-based refactor).
    // These placeholders ensure old stored events with these discriminants fail
    // deserialization cleanly rather than being misinterpreted as new variants.
    // New variants should be added after _Reserved10.
    #[doc(hidden)]
    _Reserved6,
    #[doc(hidden)]
    _Reserved7,
    #[doc(hidden)]
    _Reserved8,
    #[doc(hidden)]
    _Reserved9,
    #[doc(hidden)]
    _Reserved10,
    /// An explicit Unsubscribe message was sent upstream for fast cleanup.
    UnsubscribeSent {
        id: Transaction,
        /// Contract instance being unsubscribed from.
        instance_id: ContractInstanceId,
        /// The peer sending the unsubscribe.
        from: PeerKeyLocation,
        /// The upstream peer receiving the unsubscribe.
        to: PeerKeyLocation,
        timestamp: u64,
    },
    /// An explicit Unsubscribe message was received from a downstream peer.
    UnsubscribeReceived {
        id: Transaction,
        /// Contract instance being unsubscribed from.
        instance_id: ContractInstanceId,
        /// The downstream peer that sent the unsubscribe.
        from: PeerKeyLocation,
        /// This peer (the upstream that received it).
        at: PeerKeyLocation,
        timestamp: u64,
    },
    /// A client-initiated Subscribe operation gave up without a terminal
    /// reply (every candidate peer timed out / errored before any of them
    /// returned Subscribed or NotFound). This is a terminal outcome, like
    /// `SubscribeSuccess`/`SubscribeNotFound`, but distinct because the
    /// originator never heard back from the network at all.
    ///
    /// Issue #3445: without this event a timed-out subscribe left a
    /// `subscribe_request` on the dashboard with no paired outcome, making
    /// the failure invisible (the River container contract showed 196
    /// requests and 0 outcomes — all silent timeouts).
    SubscribeTimeout {
        id: Transaction,
        /// The peer that initiated the subscribe (this node).
        requester: PeerKeyLocation,
        /// Contract instance that was being subscribed to (the full key is
        /// not known on the originator until a successful Subscribed reply).
        instance_id: ContractInstanceId,
        /// Number of routing rounds attempted before giving up.
        retries: usize,
        /// Time elapsed since the operation started (milliseconds).
        elapsed_ms: u64,
        timestamp: u64,
    },
}

impl SubscribeEvent {
    /// Returns the contract key for this event if available.
    /// Only some variants have the full key; Request and some others have instance_id.
    fn contract_key(&self) -> Option<ContractKey> {
        match self {
            SubscribeEvent::SubscribeSuccess { key, .. } => Some(*key),
            SubscribeEvent::ResponseSent { key, .. } => *key,
            SubscribeEvent::Request { .. }
            | SubscribeEvent::SubscribeNotFound { .. }
            | SubscribeEvent::HostingStarted { .. }
            | SubscribeEvent::HostingStopped { .. }
            | SubscribeEvent::_Reserved6
            | SubscribeEvent::_Reserved7
            | SubscribeEvent::_Reserved8
            | SubscribeEvent::_Reserved9
            | SubscribeEvent::_Reserved10
            | SubscribeEvent::UnsubscribeSent { .. }
            | SubscribeEvent::UnsubscribeReceived { .. }
            | SubscribeEvent::SubscribeTimeout { .. } => None,
        }
    }
}

/// Reason why local hosting stopped for a contract.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum HostingStoppedReason {
    /// Last local client unsubscribed.
    LastClientUnsubscribed,
    /// Client disconnected.
    ClientDisconnected,
}

/// Direction of data transfer.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum TransferDirection {
    /// Sending data to a peer.
    Send,
    /// Receiving data from a peer.
    Receive,
}

/// Which transport carried a transfer: the UDP transport's own streams, or a
/// QUIC path.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum TransferTransport {
    Udp,
    Quic,
}

impl TransferTransport {
    /// Its value in telemetry (`transport`).
    pub fn label(self) -> &'static str {
        match self {
            Self::Udp => "udp",
            Self::Quic => "quic",
        }
    }
}

/// What a large QUIC transfer's `transfer_completed_large` or
/// `transfer_failed` event carries to say which hop was slow and why. Both
/// ends of a hop record one, and each reports only figures about the data
/// going its own way: the sender's [`QuicSendDetail`] (its congestion
/// window, loss, cap, the peer's flow control), the receiver's
/// [`QuicReceiveDetail`] (our flow control, arrival gaps, our reader). The
/// two events of one transfer pair on `tx_id` and `peer_key` (each end
/// names the other) and the event's `stream_id`. A record's `peer_id`
/// renders as `{key}@{addr}`, so joining `peer_key` to the other end's
/// `peer_id` is a prefix match up to the `@`, not equality.
///
/// **Elapsed time.** The two ends' `elapsed_ms` start at different points:
/// the sender's when it began the send, before opening the stream (so it
/// includes waiting for stream credit and any retry); the receiver's when
/// its reader admitted the stream, after the header arrived. A stream that
/// fails before admission (refused, or ended before its header) emits no
/// receive event at all. A large QUIC send that falls back to UDP emits
/// `transfer_failed` with its detail and `fell_back_to_udp` set, then the
/// UDP send reports itself under the same `stream_id`; count that event as
/// a failed QUIC attempt, not a failed transfer.
///
/// **UDP-only fields.** On a QUIC event the UDP controller's fields
/// (`peak_cwnd_bytes`, `slowdowns_triggered`, `final_ssthresh_bytes`,
/// `min_ssthresh_floor_bytes`, `total_timeouts`, `peak_flightsize_bytes`)
/// are always null: the figures here replace them.
///
/// **Transfer or connection.** Every count is the change over this
/// transfer's lifetime, but most are read from the CONNECTION, so concurrent
/// transfers on one connection count the same packets, acknowledgements,
/// holds and frames. `concurrent_peak` says whether that happened. Each
/// field's doc says which kind it is.
///
/// Which question each field answers:
///
/// - Which hop: the event's `direction` and `peer_addr`, with `peer_key` and
///   `tx_id` to join it to the operation's events and to the far end's event.
/// - Held by the congestion window (send): `cwnd_*`, `congestion_events`, and
///   `congestion_limited_batches` (acknowledgement batches that came while
///   quinn had data its window held back).
/// - Held by our bandwidth cap (send): `cap_limited_acks` and `cap_holds` /
///   `cap_held_ms`.
/// - Held by the peer's flow control (send): `data_blocked_sent` and
///   `stream_data_blocked_sent`. Our flow control holding the peer (receive):
///   `data_blocked_received` and `stream_data_blocked_received`.
/// - Held by the application or an upstream hop (send): `ack_batches` less
///   `congestion_limited_batches` and, for a piped relay, `source_wait_ms`.
///   Held by the peer or our reader (receive): `longest_gap_ms` and
///   `announce_wait_ms`.
/// - Loss and RTT: on a send event the event's `lost_packets` /
///   `sent_packets`, and on both `srtt_*_ms` / `min_rtt_*_ms` at the start
///   and end.
/// - Which controller and how it judged (send): `controller`,
///   `gate_verdicts` and, for FloorGate, `floor_p0_ppm`.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub struct QuicTransferDetail {
    /// The operation the stream belongs to, read from the stream's metadata
    /// (the operation message it carries). `None` if it carries none. On a
    /// receive event it is what the PEER put in the metadata, so it is the
    /// peer's claim.
    pub tx_id: Option<Transaction>,
    /// The far end's transport key, as the handshake proved it.
    pub peer_key: Option<String>,
    /// The connection's smoothed and minimum RTT (quinn's) at the start and
    /// end. quinn's minimum is over the connection's whole life, so it can
    /// sit below anything this transfer saw. Connection.
    pub srtt_start_ms: u32,
    pub srtt_end_ms: u32,
    pub min_rtt_start_ms: u32,
    pub min_rtt_end_ms: u32,
    /// The most other watched transfers (at least `MIN_BYTES`) in the same
    /// direction on this connection at once while this one ran. Non-zero
    /// means the connection-wide counts include their traffic too. Zero
    /// does NOT mean the counts are this transfer's alone: smaller
    /// transfers, control traffic and the other direction are not counted
    /// here and still share the connection.
    pub concurrent_peak: u32,
    /// The figures of this end's direction.
    pub side: QuicTransferSide,
}

/// The direction-specific half of a [`QuicTransferDetail`].
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum QuicTransferSide {
    Send(QuicSendDetail),
    Receive(QuicReceiveDetail),
}

impl Default for QuicTransferSide {
    fn default() -> Self {
        Self::Send(QuicSendDetail::default())
    }
}

/// What the sending end reports of a large QUIC transfer.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub struct QuicSendDetail {
    /// The congestion controller: `cubic_gate` (`CappedCubic` around the
    /// loss gate), `cubic_floor` (around FloorGate), `cubic` (`CappedCubic`
    /// around plain Cubic) or `other`.
    pub controller: String,
    /// Congestion window (after our cap) at the start, the lowest seen at an
    /// acknowledgement batch while the transfer ran, the batch-weighted mean,
    /// and at the end. `cwnd_min` and `cwnd_mean` are `None` if no batch
    /// came; `cwnd_min` is also `None` when the connection already had
    /// `recycle::WINDOW_WATCHERS` (8) transfers watching its window.
    /// Connection.
    pub cwnd_start: u64,
    pub cwnd_min: Option<u64>,
    pub cwnd_mean: Option<u64>,
    pub cwnd_end: u64,
    /// quinn's congestion events on the path. Connection.
    pub congestion_events: u64,
    /// Acknowledgement batches, and those that came while quinn was not
    /// application-limited. Connection.
    pub ack_batches: u64,
    pub congestion_limited_batches: u64,
    /// Acknowledged packets, and those acknowledged while our bandwidth cap's
    /// window was below the controller's. Connection.
    pub acked_packets: u64,
    pub cap_limited_acks: u64,
    /// How often the egress cap answered a poll of this connection's
    /// transmits `Pending` (a waiting transmit is polled again on each wake,
    /// so one transmit can count more than once), and the time those holds
    /// lasted. A hold still in progress at the end is not in `cap_held_ms`.
    /// Connection.
    pub cap_holds: u64,
    pub cap_held_ms: u64,
    /// DATA_BLOCKED and STREAM_DATA_BLOCKED frames we sent: we were held by
    /// the peer's flow control. Connection.
    pub data_blocked_sent: u64,
    pub stream_data_blocked_sent: u64,
    /// A piped relay's time waiting for bytes from its inbound stream.
    /// `None` when not a pipe. Transfer.
    pub source_wait_ms: Option<u64>,
    /// The loss filter's decisions while the transfer ran, as
    /// `(label, count)`: the loss gate's verdicts (`queue`, `ignored`, ...),
    /// or FloorGate's counts as `floor_<label>` (`floor_excused`,
    /// `floor_passed`, ...). Empty for plain Cubic. Connection.
    pub gate_verdicts: Vec<(String, u64)>,
    /// FloorGate's random-loss floor `p0` as of its latest judged round or
    /// loss event (rounds are judged about once per RTT while
    /// acknowledgements arrive), in parts per million, read when the
    /// transfer ended. `None` unless the controller is FloorGate. Connection.
    ///
    /// Defaulted, so JSON from before it decodes. The local event log
    /// (`tracing::aof`) is bincode, where the default does nothing: a
    /// transfer event with QUIC detail written before this field existed
    /// does not decode and is skipped with a warning, as for earlier added
    /// fields (`aof::tests::old_layout_quic_send_record_is_skipped_not_fatal`).
    #[serde(default)]
    pub floor_p0_ppm: Option<u64>,
}

/// What the receiving end reports of a large QUIC transfer.
#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub struct QuicReceiveDetail {
    /// DATA_BLOCKED and STREAM_DATA_BLOCKED frames we received: the peer was
    /// held by our flow control. Connection.
    pub data_blocked_received: u64,
    pub stream_data_blocked_received: u64,
    /// The longest time between two reads of this stream that returned
    /// bytes, counted from when the transfer was watched (its header read)
    /// and not across the stream's own announce waits: the peer, the path or
    /// the peer's flow control held it. When `throttled`, our own bandwidth
    /// throttle may also have held it, so this is an upper bound on the
    /// peer's and path's share. The first gap runs from the watch (the
    /// header read) to the first body bytes. A failed receive also counts the
    /// gap still open when it ended, so the stall that ended it is in it.
    /// `None` only on a completed receive with no read after the watch.
    /// Transfer.
    pub longest_gap_ms: Option<u64>,
    /// Our connection's bandwidth throttle was in force during at least one
    /// of the gaps between reads. Transfer.
    pub throttled: bool,
    /// The time the stream waited for room to be announced to the node
    /// (its consumer of new streams was full). The stream is read on
    /// meanwhile; the rest of the elapsed time is waiting on the peer.
    /// Transfer.
    pub announce_wait_ms: u64,
}

impl QuicTransferDetail {
    /// The smallest transfer that gets a detail, and a receive-side event.
    pub const MIN_BYTES: u64 = 256 * 1024;
}

/// Data transfer events for tracking stream-level transfers.
///
/// These events track the start and completion of data transfers between peers,
/// including LEDBAT congestion control metrics. This enables:
/// - Monitoring transfer throughput and latency
/// - Debugging LEDBAT behavior (slowdowns, cwnd evolution)
/// - Identifying bottlenecks in data propagation
///
/// Note: Individual packets are NOT reported to avoid flooding the telemetry system.
/// Only transfer-level events (start/complete/failed) are emitted.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum TransferEvent {
    /// A data stream transfer has started.
    Started {
        /// Unique identifier for this stream.
        stream_id: u64,
        /// The remote peer's socket address.
        /// Note: Uses SocketAddr rather than PeerKeyLocation because the transport
        /// layer doesn't always have access to the peer's public key (especially
        /// for inbound connections at gateways before identity is established).
        peer_addr: std::net::SocketAddr,
        /// Total expected bytes to transfer.
        expected_bytes: u64,
        /// Whether we're sending or receiving.
        direction: TransferDirection,
        /// Transaction ID associated with this transfer (if available).
        /// May be None when the transport layer doesn't have transaction context.
        tx_id: Option<Transaction>,
        /// Which transport carries it.
        transport: TransferTransport,
        timestamp: u64,
    },
    /// A data stream transfer completed successfully.
    Completed {
        /// Unique identifier for this stream.
        stream_id: u64,
        /// The remote peer's socket address.
        peer_addr: std::net::SocketAddr,
        /// Actual bytes transferred.
        bytes_transferred: u64,
        /// Time elapsed from start to completion (milliseconds).
        elapsed_ms: u64,
        /// Average throughput (bytes per second).
        avg_throughput_bps: u64,
        /// Peak congestion window during transfer (bytes).
        peak_cwnd_bytes: Option<u32>,
        /// Final congestion window at completion (bytes).
        final_cwnd_bytes: Option<u32>,
        /// Number of LEDBAT slowdowns triggered during transfer.
        /// A high count indicates congestion or competing flows.
        slowdowns_triggered: Option<u32>,
        /// Connection smoothed RTT at completion (milliseconds), from the
        /// sent-packet tracker. `None` until the connection has an RTT sample.
        final_srtt_ms: Option<u32>,
        /// Final slow start threshold at completion (bytes).
        /// Key diagnostic for death spiral: if ssthresh collapses to min_cwnd,
        /// slow start can't recover useful throughput.
        final_ssthresh_bytes: Option<u32>,
        /// Effective minimum ssthresh floor (bytes).
        /// This floor prevents ssthresh from collapsing too low during timeouts.
        min_ssthresh_floor_bytes: Option<u32>,
        /// RTO expiries on this connection while the transfer ran, from the
        /// connection's sent-packet tracker. A per-connection delta:
        /// concurrent transfers on one connection count the same expiries.
        total_timeouts: Option<u32>,
        /// Connection minimum RTT at completion (milliseconds). With
        /// `final_srtt_ms` this shows queueing delay (loaded vs base RTT).
        /// `None` until the connection has an RTT sample.
        min_rtt_ms: Option<u32>,
        /// Largest bytes in flight on the connection when this stream
        /// admitted a fragment.
        peak_flightsize_bytes: Option<u32>,
        /// Packets the connection lost while the transfer ran (QUIC: the
        /// path's quinn `lost_packets` delta; concurrent transfers on one
        /// path count the same packets). `None` on UDP.
        lost_packets: Option<u64>,
        /// Packets the connection sent while the transfer ran, the
        /// denominator of `lost_packets`. `None` on UDP.
        sent_packets: Option<u64>,
        /// Why a large QUIC transfer took the time it did
        /// ([`QuicTransferDetail`]). `None` on UDP and for QUIC transfers
        /// below [`QuicTransferDetail::MIN_BYTES`].
        quic: Option<Box<QuicTransferDetail>>,
        /// Whether we were sending or receiving.
        direction: TransferDirection,
        /// Which transport carried it.
        transport: TransferTransport,
        timestamp: u64,
    },
    /// A data stream transfer failed.
    Failed {
        /// Unique identifier for this stream.
        stream_id: u64,
        /// The remote peer's socket address.
        peer_addr: std::net::SocketAddr,
        /// Bytes transferred before failure.
        bytes_transferred: u64,
        /// Reason for failure.
        reason: String,
        /// Time elapsed before failure (milliseconds).
        elapsed_ms: u64,
        /// Whether we were sending or receiving.
        direction: TransferDirection,
        /// Which transport carried it.
        transport: TransferTransport,
        /// Packets lost and sent on the connection while a QUIC send ran,
        /// as on `Completed`. `None` on UDP and on a receive.
        #[serde(default)]
        lost_packets: Option<u64>,
        #[serde(default)]
        sent_packets: Option<u64>,
        /// The QUIC attempt failed and the message went on UDP, which
        /// reports itself under the same `stream_id`: the transfer may well
        /// have succeeded, so count this as a failed QUIC attempt, not a
        /// failed transfer.
        #[serde(default)]
        fell_back_to_udp: bool,
        /// A large QUIC transfer's detail, as on `Completed`, up to the
        /// failure. `None` on UDP and below [`QuicTransferDetail::MIN_BYTES`].
        quic: Option<Box<QuicTransferDetail>>,
        timestamp: u64,
    },
}

/// Peer lifecycle events for tracking node startup and shutdown.
///
/// These events help with:
/// - Monitoring fleet health (which peers are online/offline)
/// - Understanding version distribution across the network
/// - Debugging issues specific to certain OS/architecture combinations
/// - Tracking graceful vs ungraceful shutdowns
#[derive(Serialize, Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum PeerLifecycleEvent {
    /// Peer has started and is ready to participate in the network.
    Startup {
        /// Freenet core version (from Cargo.toml).
        version: String,
        /// Git commit hash (if available).
        git_commit: Option<String>,
        /// Whether the build has uncommitted changes.
        git_dirty: Option<bool>,
        /// Target architecture (e.g., "x86_64", "aarch64").
        arch: String,
        /// Operating system (e.g., "linux", "macos", "windows").
        os: String,
        /// OS version/release (e.g., "Ubuntu 22.04", "macOS 14.0").
        os_version: Option<String>,
        /// Whether this peer is configured as a gateway.
        is_gateway: bool,
        /// Timestamp when the peer started.
        timestamp: u64,
    },
    /// Peer is shutting down.
    Shutdown {
        /// Whether this is a graceful shutdown (true) or unexpected (false).
        graceful: bool,
        /// Reason for shutdown if available.
        reason: Option<String>,
        /// Total uptime in seconds.
        uptime_secs: u64,
        /// Total connections made during uptime.
        total_connections: u64,
        /// Timestamp when shutdown was initiated.
        timestamp: u64,
    },
}

/// Interest sync events for delta-based state synchronization.
///
/// These events track the interest sync protocol operations, particularly
/// ResyncRequests which indicate delta application failures. High ResyncRequest
/// counts may indicate incorrect summary caching (see PR #2763).
#[derive(Serialize, Deserialize, Debug, Clone)]
#[cfg_attr(test, derive(arbitrary::Arbitrary))]
pub enum InterestSyncEvent {
    /// A ResyncRequest was received from a peer.
    ///
    /// This indicates the peer failed to apply a delta we sent them,
    /// likely due to version mismatch. We respond with full state.
    ResyncRequestReceived {
        /// Contract for which resync was requested.
        key: ContractKey,
        /// The peer that sent the ResyncRequest.
        from_peer: PeerKeyLocation,
        /// Timestamp of the event.
        timestamp: u64,
    },
    /// A ResyncResponse (full state) was sent to a peer.
    ///
    /// This is the response to a ResyncRequest, providing the peer
    /// with our full state so they can recover from the delta failure.
    ResyncResponseSent {
        /// Contract for which resync response was sent.
        key: ContractKey,
        /// The peer we sent the response to.
        to_peer: PeerKeyLocation,
        /// Size of the state sent (bytes).
        state_size: usize,
        /// Timestamp of the event.
        timestamp: u64,
    },
    /// Periodic confirmation of a contract's current state hash.
    ///
    /// Emitted by the Summaries handler during interest-sync heartbeat
    /// processing. This ensures the convergence checker has up-to-date
    /// state hashes even when state changes occur through code paths
    /// that don't emit PutSuccess/UpdateSuccess/BroadcastApplied events
    /// (e.g., CRDT merge with version-based comparison).
    StateConfirmed {
        /// Contract whose state was confirmed.
        key: ContractKey,
        /// Blake3 hash of the current state (hex string).
        state_hash: String,
    },
}

#[cfg(test)]
mod peer_silence_tests {
    use super::DisconnectReason;
    use crate::transport::QuicPathEnd;

    /// The QUIC path ends listed in `QuicPathEnd::ALL` have distinct labels.
    /// The match below lists every variant, so adding one fails to compile
    /// here; whoever adds it must then also add it to `ALL` (a variant missing
    /// from `ALL` reads as not silence, the behaviour before #6637).
    #[test]
    fn quic_path_end_labels_in_all_are_distinct_and_every_variant_is_matched() {
        let labels: std::collections::HashSet<_> =
            QuicPathEnd::ALL.iter().map(|end| end.label()).collect();
        assert_eq!(labels.len(), QuicPathEnd::ALL.len());
        for end in QuicPathEnd::ALL {
            // A new variant fails to compile here: add it to `ALL` too.
            match end {
                QuicPathEnd::Stalled
                | QuicPathEnd::NotAcknowledging
                | QuicPathEnd::SendAborts
                | QuicPathEnd::PeerOverBudget
                | QuicPathEnd::RefusedData
                | QuicPathEnd::PeerRefusedData
                | QuicPathEnd::ReceiveTaskPanicked
                | QuicPathEnd::ClosedByPeer
                | QuicPathEnd::ClosedLocally
                | QuicPathEnd::Lost => {}
            }
        }
    }

    /// #6637: only a close for the peer's silence counts; a GET waits for
    /// such a peer and for no other.
    #[test]
    fn only_a_close_for_silence_is_peer_silence() {
        for (reason, silent) in [
            (DisconnectReason::Timeout, true),
            (DisconnectReason::Unresponsive, true),
            (
                DisconnectReason::Explicit(QuicPathEnd::NotAcknowledging.label().into()),
                true,
            ),
            (
                DisconnectReason::Explicit(QuicPathEnd::Stalled.label().into()),
                true,
            ),
            (
                DisconnectReason::Explicit(QuicPathEnd::ClosedByPeer.label().into()),
                false,
            ),
            (
                DisconnectReason::Explicit(QuicPathEnd::ClosedLocally.label().into()),
                false,
            ),
            (
                DisconnectReason::Explicit(QuicPathEnd::Lost.label().into()),
                false,
            ),
            (DisconnectReason::Explicit("evicted".into()), false),
            (DisconnectReason::Pruned, false),
            (DisconnectReason::RemoteDropped, false),
            (
                DisconnectReason::NetworkError("transport_closed".into()),
                false,
            ),
            (DisconnectReason::ConnectionLimitReached, false),
            (DisconnectReason::Unknown, false),
        ] {
            assert_eq!(reason.is_peer_silence(), silent, "{reason:?}");
        }
    }
}

#[cfg(test)]
mod hosting_decision_tests {
    use super::EventKind;

    /// #4868: the simulation summary carries the refused-growth counters from
    /// their own snapshot fields.
    #[test]
    fn router_snapshot_hosting_decision_carries_refused_growth() {
        use arbitrary::{Arbitrary, Unstructured};
        let mut u = Unstructured::new(&[0u8; 4096]);
        let mut info = crate::router::RouterSnapshotInfo::arbitrary(&mut u)
            .expect("construct RouterSnapshotInfo for test");
        info.hosting_offer_declined_total = Some(3);
        info.hosting_refused_growth_total = Some(11);
        info.hosting_refused_growth_hosted_total = Some(4);
        let decision = EventKind::RouterSnapshot(Box::new(info))
            .router_snapshot_hosting_decision()
            .expect("a router snapshot has a hosting decision summary");
        assert_eq!(decision.refused_growth_total, Some(11));
        assert_eq!(decision.refused_growth_hosted_total, Some(4));
        assert_eq!(decision.offer_declined_total, Some(3));
    }
}
