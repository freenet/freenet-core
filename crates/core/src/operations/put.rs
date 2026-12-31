//! A contract is PUT within a location distance: all nodes within a
//! given radius cache a copy of the contract and its current value,
//! and broadcast updates to subscribers.
//!
//! Every PUT wire variant dispatches to a driver —
//! `op_ctx_task::start_client_put`, `start_relay_put`, and
//! `start_relay_put_streaming`. The wire-format types
//! (`PutMsg`, `PutStreamingPayload`), the originator finalization
//! helpers, and `put_contract` survive here because the drivers
//! consume them.

pub(crate) mod delegate_put;
pub(crate) mod op_ctx_task;
mod path_log;
pub(crate) mod stream_admission;

pub(crate) use self::messages::{PutMsg, PutStreamingPayload};
use freenet_stdlib::prelude::*;

use super::OpError;
use crate::{
    contract::ContractHandlerEvent, message::Transaction, node::OpManager, ring::PeerKeyLocation,
    tracing::NetEventLog,
};
use either::Either;

/// Cheap pre-check that `expected_key.id()` equals `BLAKE3(code_hash || params)`
/// before touching local disk or sending a remote `FetchCode` (#5707).
///
/// Mirrors `freenet-stdlib`'s `generate_id` derivation (pinned by unit tests
/// against `ContractKey::from_params_and_code`).
pub(crate) fn verify_key_matches_params(
    expected_key: &ContractKey,
    params: &Parameters<'_>,
) -> bool {
    let mut hasher = blake3::Hasher::new();
    hasher.update(expected_key.code_hash().as_ref());
    hasher.update(params.as_ref());
    let derived = ContractInstanceId::new(*hasher.finalize().as_bytes());
    derived == *expected_key.id()
}

/// Reconstruct a [`ContractContainer`] from a locally held or fetched WASM
/// [`ContractCode`] and wire [`Parameters`], verifying all cryptographic
/// identity and structural invariants before trusting it (#5707):
///
/// 1. `code.data().len() <= MAX_MODULE_BYTES`.
/// 2. `CodeHash::from_code(code.data()) == *expected_key.code_hash()` and
///    `*code.hash() == *expected_key.code_hash()`.
/// 3. `ContractInstanceId::from_params_and_code(&params, &code) == *expected_key.id()`.
/// 4. The WASM binary parses structurally and contains no `.debug_*` sections.
pub(crate) fn reconstruct_and_verify_container(
    expected_key: &ContractKey,
    params: Parameters<'static>,
    code: std::sync::Arc<ContractCode<'static>>,
) -> Result<ContractContainer, &'static str> {
    if code.data().len() > crate::wasm_runtime::MAX_MODULE_BYTES {
        return Err("contract wasm exceeds MAX_MODULE_BYTES");
    }
    let computed_hash = CodeHash::from_code(code.data());
    if computed_hash != *expected_key.code_hash() || *code.hash() != *expected_key.code_hash() {
        return Err("contract code hash mismatch");
    }
    let derived_id = ContractInstanceId::from_params_and_code(&params, &*code);
    if derived_id != *expected_key.id() {
        return Err("contract instance id does not match code hash and parameters");
    }
    crate::contract::wasm_is_valid_without_debug_sections(code.data())?;
    Ok(ContractContainer::Wasm(ContractWasmAPIVersion::V1(
        WrappedContract::new(code, params),
    )))
}

/// The parameter size bound applied where a contract body enters this node
/// from outside (client API, PUT ingress from a peer, `put_contract`).
///
/// Returns the rejection when `params` exceed
/// [`crate::wasm_runtime::MAX_PARAMETERS_SIZE`] AND this node does not already
/// hold `key` (hosted, or its parameters still stored). A held contract is exempt so contracts whose parameters were
/// stored before the bound existed keep accepting PUTs here; a peer that does
/// not hold them refuses them, so they do not spread. The executor applies the
/// same check against what is actually on disk, which also covers GET-reply
/// caching.
pub(crate) fn reject_new_contract_params(
    op_manager: &OpManager,
    key: &ContractKey,
    params: &Parameters<'_>,
) -> Option<crate::wasm_runtime::ParametersTooLarge> {
    let too_large = crate::wasm_runtime::check_new_contract_parameters(params).err()?;
    // The exemption applies only when `key` is derived from these parameters:
    // a key read off the wire is a claim, not evidence that the contract is
    // the held one. Held means hosted OR still stored: hosting-cache
    // membership alone is not enough, because a contract evicted from the cache
    // keeps its state and parameters on disk until reclaimed (and while in
    // use), and the executor, which tests for stored state, still accepts it.
    if (op_manager.ring.is_hosting_contract(key) || op_manager.ring.has_persisted_params(key))
        && verify_key_matches_params(key, params)
    {
        return None;
    }
    tracing::warn!(
        contract = %key,
        size_bytes = too_large.size,
        limit_bytes = too_large.limit,
        "Rejecting contract with oversized parameters"
    );
    Some(too_large)
}

/// [`reject_new_contract_params`] for a whole container, without cloning its
/// parameters (`ContractContainer::params` returns an owned copy).
///
/// A container version this node does not know carries no parameters it can
/// read; it is refused later by `ContractStore::store_contract`.
pub(crate) fn reject_new_contract_container(
    op_manager: &OpManager,
    contract: &ContractContainer,
) -> Option<crate::wasm_runtime::ParametersTooLarge> {
    #[allow(clippy::wildcard_enum_match_arm)]
    match contract {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped)) => {
            // The key carried by a container is read off the wire, so derive
            // it from the container's own code and parameters. Only done when
            // the parameters are over the bound (the rare case), since it
            // hashes the whole code.
            crate::wasm_runtime::check_new_contract_parameters(wrapped.params()).err()?;
            let derived = ContractKey::from_params_and_code(wrapped.params(), &**wrapped.code());
            reject_new_contract_params(op_manager, &derived, wrapped.params())
        }
        // Only to satisfy `#[non_exhaustive]`; see the rustdoc.
        _ => None,
    }
}

/// A container's parameter size, without cloning them (0 for a container
/// version this node does not know). Added to the state size when a transit
/// offer is priced, so an offer is charged what it would store on disk
/// (invariant 3's hard `DiskBytes` axis).
pub(crate) fn container_params_size(contract: &ContractContainer) -> u64 {
    #[allow(clippy::wildcard_enum_match_arm)]
    match contract {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped)) => {
            wrapped.params().size() as u64
        }
        // Only to satisfy `#[non_exhaustive]`.
        _ => 0,
    }
}

/// Size of a container's code (0 for a container version this node does not know).
pub(crate) fn container_code_size(contract: &ContractContainer) -> u64 {
    #[allow(clippy::wildcard_enum_match_arm)]
    match contract {
        ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped)) => {
            wrapped.code().data().len() as u64
        }
        // Only to satisfy `#[non_exhaustive]`.
        _ => 0,
    }
}

/// Upper bound on the `cause` carried by [`PutMsg::Error`] and
/// [`PutTerminalError`]. Caps the DoS amplification surface when the
/// envelope flows multi-hop (via [`relay_put_send_error`]).
pub(crate) const PUT_TERMINAL_CAUSE_MAX_BYTES: usize = 2048;

/// UTF-8-safe length cap with an ASCII truncation marker.
///
/// # Multi-hop idempotency invariant
///
/// `bound_cause` is called at every hop a `PutMsg::Error` traverses
/// (loopback emit, `PutTerminalError::from_wire`, `relay_put_send_error`
/// bubble). The bubble must forward causes **verbatim-or-rebound,
/// never append**: any future relay that augments the cause (e.g.
/// prepending a `[hop=N]` tag) would otherwise cause this function to
/// re-truncate on each hop, stamping a fresh `...[truncated]` marker
/// every time and silently injecting double/triple markers into the
/// envelope the originator eventually classifies.
///
/// Today the call is idempotent on already-bounded short inputs (the
/// `<= PUT_TERMINAL_CAUSE_MAX_BYTES` early return), so the invariant
/// holds by construction. Don't break it without revisiting the
/// truncation-marker contract.
pub(crate) fn bound_cause(cause: String) -> String {
    const SUFFIX: &str = "...[truncated]";
    if cause.len() <= PUT_TERMINAL_CAUSE_MAX_BYTES {
        return cause;
    }
    let budget = PUT_TERMINAL_CAUSE_MAX_BYTES.saturating_sub(SUFFIX.len());
    // Walk back to a char boundary — `str` indexing must not split a codepoint.
    let mut cut = budget.min(cause.len());
    while cut > 0 && !cause.is_char_boundary(cut) {
        cut -= 1;
    }
    let mut out = String::with_capacity(cut + SUFFIX.len());
    out.push_str(&cause[..cut]);
    out.push_str(SUFFIX);
    out
}

/// In-process counterpart of the wire [`PutMsg::Error::cause`].
/// The wire side stays as a raw `String` for bincode compat;
/// `PutTerminalError` gives the retry-loop `Terminal` type a named
/// shape and a single point to enforce length caps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PutTerminalError {
    cause: String,
}

impl PutTerminalError {
    /// Applies [`bound_cause`] so multi-hop forwarding can't amplify
    /// attacker-controlled cause strings.
    pub(crate) fn from_wire(cause: String) -> Self {
        Self {
            cause: bound_cause(cause),
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.cause
    }

    pub(crate) fn into_string(self) -> String {
        self.cause
    }
}

impl std::fmt::Display for PutTerminalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Telemetry data for originator-side PUT finalization.
pub(super) struct PutFinalizationData {
    pub sender: PeerKeyLocation,
    pub hop_count: Option<usize>,
    pub state_hash: Option<String>,
    pub state_size: Option<usize>,
}

/// Originator-side finalization after a PUT has been accepted by the network.
///
/// Emits `put_success` telemetry and, if `subscribe` is true,
/// starts a post-PUT subscription.
pub(super) async fn finalize_put_at_originator(
    op_manager: &OpManager,
    id: Transaction,
    key: ContractKey,
    telemetry: PutFinalizationData,
    subscribe: bool,
    blocking_subscribe: bool,
) {
    if let Some(event) = NetEventLog::put_success(
        &id,
        &op_manager.ring,
        key,
        telemetry.sender,
        telemetry.hop_count,
        telemetry.state_hash,
        telemetry.state_size,
    ) {
        op_manager.ring.register_events(Either::Left(event)).await;
    }

    // Mark the contract as locally-accessed now that the originator's PUT
    // has succeeded and the local cache entry exists (created earlier by
    // the put pipeline's `put_contract` + `host_contract`). Without this,
    // self-hosted contracts that were PUT'd by a local client but never
    // GET'd would never get the `local_client_access` flag — the GET path
    // is the only other production call site for `mark_local_client_access`.
    // Missing the flag excludes the contract from
    // `contracts_needing_renewal`, the subscription expires, the entry
    // eventually gets evicted under byte-budget pressure, and the next
    // cold remote GET fails the `is_locally_hosted` shortcut and routes
    // to the network — where, for a contract no other peer is subscribed
    // to, the GetOp hangs until the WS client times out. (freenet-stdlib
    // mirror demo, 2026-05-14: 180s timeouts on
    // freenet:96rknpy1GYhZ/freenet-stdlib for exactly this reason.)
    op_manager.ring.mark_local_client_access(&key);

    if subscribe {
        start_subscription_after_put(op_manager, id, key, blocking_subscribe).await;
    }
}

/// The `blocking_subscription` parameter controls subscription behavior:
/// - When false (default): subscription completes asynchronously and PUT response
///   is sent immediately
/// - When true: PUT response waits for subscription to complete
///
/// This value comes from the client request's `blocking_subscribe` field
/// (`ContractRequest::Put`).
async fn start_subscription_after_put(
    op_manager: &OpManager,
    parent_tx: Transaction,
    key: ContractKey,
    blocking_subscription: bool,
) {
    let child_tx =
        super::start_subscription_request(op_manager, parent_tx, key, blocking_subscription);
    tracing::debug!(
        tx = %parent_tx,
        child_tx = %child_tx,
        contract = %key,
        blocking = blocking_subscription,
        phase = "subscribe",
        "Started subscription after PUT"
    );
}

/// Stores the contract state and returns (new_state, state_changed).
/// `state_changed` is true if the stored state was actually modified
/// (old state != new state), which is needed to trigger UPDATE propagation.
pub(super) async fn put_contract(
    op_manager: &OpManager,
    key: ContractKey,
    state: WrappedState,
    related_contracts: RelatedContracts<'static>,
    contract: &ContractContainer,
    priority: crate::contract::Priority,
    origin: crate::contract::PutOrigin,
) -> Result<(WrappedState, bool), OpError> {
    // Reject debug-compiled contracts before storing (#2257). This is the
    // shared storage chokepoint for the network/relay PUT path
    // (`relay_put_store_locally` → here), which does NOT pass through the
    // originator's `process_open_request` / `contract_requests` guards.
    // Without this, a debug contract from a malicious or mixed-version
    // peer could still be stored and re-forwarded by this node. Debug WASM
    // carries DWARF `.debug_*` sections and is 10-100x larger than release.
    if crate::contract::contains_debug_sections(contract.data()) {
        let sections = crate::contract::debug_sections(contract.data()).join(", ");
        tracing::warn!(
            contract = %key,
            sections = %sections,
            "Rejecting debug-compiled contract at storage time (#2257)"
        );
        return Err(OpError::ContractError(
            crate::contract::ContractError::DebugWasmRejected { sections },
        ));
    }

    // Parameter size bound (shared with every other ingress).
    if let Some(too_large) = reject_new_contract_container(op_manager, contract) {
        return Err(OpError::ContractError(
            crate::contract::ContractError::ParametersTooLarge(too_large),
        ));
    }

    // Track this contract as having an in-flight PUT for the duration of
    // storage so concurrent relay SUBSCRIBE hops wait for `notify_contract_stored`
    // rather than forwarding immediately (#6513). Nested guards (from a PUT
    // driver) are refcounted and harmless.
    let _inflight_put_guard = op_manager.track_inflight_put(*key.id());

    let coverage = op_manager.register_local_write(&key);
    let event = ContractHandlerEvent::PutQuery {
        key,
        state,
        related_contracts,
        contract: Some(contract.clone()),
        origin,
    };
    // A relay hop waits no longer than its upstream does (ANT-2026-K0YQ8CG4).
    let response = if priority == crate::contract::Priority::NetworkRelay {
        op_manager.notify_contract_handler_relay(event).await
    } else {
        op_manager
            .notify_contract_handler_prioritized(event, priority)
            .await
    };
    match response {
        Ok(ContractHandlerEvent::PutResponse {
            new_value: Ok(new_val),
            state_changed,
        }) => {
            if state_changed {
                coverage.keep();
            }
            op_manager.notify_contract_stored(&key);
            // Invariant: after a successful PUT the stored state must be non-empty.
            // A successful PutResponse with an empty value indicates a contract handler bug.
            debug_assert!(
                new_val.size() > 0,
                "put_contract: stored state must be non-empty after successful PUT for contract {key}"
            );
            Ok((new_val, state_changed))
        }
        Ok(ContractHandlerEvent::PutResponse {
            new_value: Err(err),
            ..
        }) => {
            // Issue #4251: per-contract queue saturation logs at DEBUG, not
            // ERROR — same rationale as the matching site in
            // `update.rs::log_update_contract_failure`.
            if err.is_contract_queue_full() {
                tracing::debug!(
                    contract = %key,
                    error = %err,
                    event = "queue_full",
                    "PUT skipped: per-contract queue saturated"
                );
            } else {
                tracing::error!(contract = %key, error = %err, phase = "error", "Failed to update contract value");
            }
            Err(OpError::from(err))
        }
        Err(err) => Err(err.into()),
        Ok(_) => Err(OpError::UnexpectedOpState),
    }
}

mod messages {
    use std::{collections::HashSet, fmt::Display};

    use freenet_stdlib::prelude::*;
    use serde::{Deserialize, Serialize};

    use crate::message::{InnerMessage, Transaction};
    use crate::ring::Location;
    use crate::transport::StreamId;

    /// Payload for streaming PUT requests.
    /// This struct is serialized and sent via the stream, while the metadata
    /// is sent via the RequestStreaming message.
    #[derive(Serialize, Deserialize)]
    pub(crate) struct PutStreamingPayload {
        pub contract: ContractContainer,
        #[serde(deserialize_with = "RelatedContracts::deser_related_contracts")]
        pub related_contracts: RelatedContracts<'static>,
        pub value: WrappedState,
    }

    impl std::fmt::Debug for PutStreamingPayload {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            use crate::util::bounded_debug::{ContractContainerSummary, RelatedContractsSummary};
            let Self {
                contract,
                related_contracts,
                value,
            } = self;
            f.debug_struct("PutStreamingPayload")
                .field("contract", &ContractContainerSummary(contract))
                .field(
                    "related_contracts",
                    &RelatedContractsSummary(related_contracts),
                )
                .field("value", value)
                .field("value_bytes", &value.size())
                .finish()
        }
    }

    /// Deserializes a [`StateDelta`] into its owned (`'static`) form.
    ///
    /// Mirrors [`StateSummary::deser_state_summary`]: a borrowed
    /// `StateDelta<'de>` is not `DeserializeOwned` and cannot cross the
    /// bincode boundary as a plain field, so any wire-carried `StateDelta`
    /// needs a `#[serde(deserialize_with = ...)]` helper that forces an
    /// owned copy. `freenet-stdlib` 0.8.2 provides
    /// `StateSummary::deser_state_summary` but no equivalent for
    /// `StateDelta`, so this helper is defined locally. Used by
    /// [`PutMsg::ProbeReconcile`].
    fn deser_state_delta<'de, D>(deser: D) -> Result<StateDelta<'static>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = <StateDelta as Deserialize>::deserialize(deser)?;
        Ok(value.into_owned())
    }

    /// Deserializes an `Option<StateSummary>` into its owned (`'static`)
    /// form, mapping the `Some` arm through `StateSummary::into_owned`.
    /// Used by `PutMsg::ProbeResponse::holder_summary`, which is `Some`
    /// only when the probe found a holder and `None` otherwise.
    fn deser_opt_state_summary<'de, D>(deser: D) -> Result<Option<StateSummary<'static>>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = <Option<StateSummary> as Deserialize>::deserialize(deser)?;
        Ok(value.map(StateSummary::into_owned))
    }

    /// Deserializes an `Option<StateDelta>` into its owned (`'static`)
    /// form, mapping the `Some` arm through `StateDelta::into_owned`.
    /// Mirrors [`deser_opt_state_summary`] (a borrowed `StateDelta<'de>` is
    /// not `DeserializeOwned` and cannot cross the bincode boundary as a
    /// plain field). Used by `PutMsg::ProbeResponse::reverse_delta` (the
    /// summary-first PUT reverse leg), which is `Some` only when the holder
    /// is ahead of the originator and the reverse delta is efficient, and
    /// `None` otherwise.
    fn deser_opt_state_delta<'de, D>(deser: D) -> Result<Option<StateDelta<'static>>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = <Option<StateDelta> as Deserialize>::deserialize(deser)?;
        Ok(value.map(StateDelta::into_owned))
    }

    /// PUT operation messages.
    ///
    /// The PUT operation stores a contract and its initial state in the network.
    /// It uses hop-by-hop routing: each node forwards toward the contract location
    /// and remembers where the request came from to route the response back.
    ///
    /// If a PUT reaches a node that is already subscribed to the contract and the
    /// merged state differs from the input, an Update operation is triggered to
    /// propagate the change to other subscribers.
    #[derive(Serialize, Deserialize, Clone)]
    #[non_exhaustive]
    pub(crate) enum PutMsg {
        /// Request to store a contract. Forwarded hop-by-hop toward contract location.
        /// Each receiving node:
        /// 1. Stores the contract locally (caching)
        /// 2. Forwards to the next hop closer to contract location
        /// 3. Remembers upstream_addr to route the response back
        Request {
            id: Transaction,
            contract: ContractContainer,
            #[serde(deserialize_with = "RelatedContracts::deser_related_contracts")]
            related_contracts: RelatedContracts<'static>,
            value: WrappedState,
            /// Hops to live - decremented at each hop, request fails if reaches 0
            htl: usize,
            /// Addresses to skip when selecting next hop (prevents loops)
            skip_list: HashSet<std::net::SocketAddr>,
        },
        /// Response indicating the PUT completed. Routed hop-by-hop back to originator
        /// using each node's stored upstream_addr.
        Response {
            id: Transaction,
            key: ContractKey,
            /// Forward-path hop count: how many hops the originating Request
            /// traversed before reaching the node that produced this Response
            /// (the final storer for `Response`, or the relay that finalised
            /// locally because it had no next hop).
            ///
            /// Computed as `max_hops_to_live - htl_at_responder`. The relay
            /// chain preserves this value as the Response bubbles back to the
            /// originator — it does NOT increment on the return path. This
            /// gives the whitepaper's "routing depth" metric (forward hops),
            /// not round-trip.
            ///
            /// `#[serde(default)]` is set for source-level clarity. Bincode
            /// does not honour serde defaults (positional encoding), so wire
            /// compat with peers that lack this field is handled at the
            /// handshake layer via `MIN_COMPATIBLE_VERSION`.
            ///
            /// Mirror of `GetMsg::Response.hop_count` (PR #4245); see also
            /// `SubscribeMsg::Response.hop_count`.
            #[serde(default)]
            hop_count: usize,
        },

        /// Streaming request to store a large contract. Used when payload exceeds
        /// streaming_threshold (default 64KB). The actual data is sent via a separate
        /// stream identified by stream_id.
        ///
        /// This variant is only used when streaming is enabled in config.
        RequestStreaming {
            id: Transaction,
            /// Identifies the stream carrying the contract and state data
            stream_id: StreamId,
            /// Key of the contract being stored
            contract_key: ContractKey,
            /// Total size of the streamed payload in bytes
            total_size: u64,
            /// Hops to live - decremented at each hop
            htl: usize,
            /// Addresses to skip when selecting next hop
            skip_list: HashSet<std::net::SocketAddr>,
            /// Whether to subscribe to updates after storing
            subscribe: bool,
        },

        /// Streaming response indicating PUT completed for a streaming request.
        /// Sent back to the originator after the stream has been fully received
        /// and the contract stored.
        ResponseStreaming {
            id: Transaction,
            key: ContractKey,
            /// Whether the receiving node should continue forwarding to other peers
            continue_forwarding: bool,
            /// Forward-path hop count — same semantics as
            /// `PutMsg::Response.hop_count`. Carried for wire-format
            /// symmetry: production code currently downgrades streaming
            /// replies to non-streaming `Response` at the relay
            /// (see `op_ctx_task::drive_relay_put` slice A note), but the
            /// field is preserved here so any future streaming-passthrough
            /// path can populate it without another wire bump.
            #[serde(default)]
            hop_count: usize,
        },

        /// Lightweight ACK sent by a relay peer back to its upstream when it forwards
        /// a PUT request to the next hop. Tells the upstream "I received the data and
        /// am processing it" so the GC task can distinguish dead peers from slow
        /// multi-hop chains. Fire-and-forget — no response expected.
        ForwardingAck {
            id: Transaction,
            contract_key: ContractKey,
        },

        /// Terminal failure delivered to the originator's driver via the
        /// same `pending_op_results` bypass as `Response`. Carries the
        /// contract-side or local-validation reason as a string so the
        /// originator's `start_client_put` publishes a single
        /// `HostResult::Err(OperationError { cause })` instead of
        /// burning the retry budget on a deterministic failure and
        /// racing the genuine reason against the synthesised
        /// "failed notifying, channel closed" marker.
        ///
        /// Constructed by `run_relay_put` in the originator-loopback
        /// failure path; bubbled up multi-hop chains by
        /// `relay_put_send_error` (see [`op_ctx_task`]).
        Error {
            id: Transaction,
            /// Human-readable failure reason surfaced to the client.
            /// Kept as `String` (not `ClientError` / `OpError`) so the
            /// wire variant stays dependency-free for `bincode` —
            /// future serde changes in those types don't break wire
            /// compatibility. Truncated to
            /// [`PUT_TERMINAL_CAUSE_MAX_BYTES`] via [`bound_cause`] at
            /// every entry point. Wrapped into
            /// [`super::PutTerminalError`] for in-process
            /// classification.
            cause: String,
        },

        /// **Summary-first PUT — probe (#4642, step 3-bis).**
        ///
        /// Instead of shipping the full [`WrappedState`] up front (as
        /// [`Request`](Self::Request) does), a summary-first PUT routes a
        /// probe hop-by-hop toward the contract key carrying only a
        /// contract-defined [`StateSummary`] — opaque bytes that Freenet
        /// moves but the contract's `summarize_state` defines, reused
        /// verbatim from the InterestSync anti-entropy path. Each hop can
        /// reveal whether an existing holder is present, so the initiator
        /// need not know in advance whether the contract is genuinely new
        /// (ship full state) or already held (reconcile a delta).
        ///
        /// Emitted only by `operations::put::op_ctx_task::try_summary_first_put`
        /// (originator) and forwarded hop-by-hop by
        /// `start_relay_probe`/`drive_relay_probe`, and only after the
        /// sender confirms the target passes
        /// `ConnectionManager::supports_summary_first_put` — a pre-floor
        /// peer cannot bincode-deserialize this appended tag and would drop
        /// the connection, so it must never receive the probe.
        ProbeRequest {
            id: Transaction,
            /// Key of the contract being probed.
            contract_key: ContractKey,
            /// Contract-defined opaque state summary (`summarize_state`).
            /// Deserialized owned (`'static`) via `deser_state_summary`,
            /// matching the `RelatedContracts` wire pattern: a borrowed
            /// `StateSummary<'de>` is not `DeserializeOwned` and cannot
            /// cross the bincode boundary as a plain field.
            #[serde(deserialize_with = "StateSummary::deser_state_summary")]
            summary: StateSummary<'static>,
            /// Hops to live — decremented at each hop (mirrors `Request.htl`).
            htl: usize,
            /// Addresses to skip when selecting next hop (loop prevention).
            skip_list: HashSet<std::net::SocketAddr>,
        },

        /// **Summary-first PUT — probe reply (#4642, step 3-bis, see
        /// [`ProbeRequest`](Self::ProbeRequest)).**
        ///
        /// Routed hop-by-hop back to the initiator, signalling whether the
        /// probe found an existing holder:
        ///
        /// - `holder_found == false`: no holder found, so the contract is
        ///   treated as genuinely new and full state ships hop-by-hop
        ///   along the route (the [`Request`](Self::Request) path), which
        ///   is where every-hop placement acquires its bytes.
        ///   `holder_summary` is `None`.
        /// - `holder_found == true`: a holder exists, and `holder_summary`
        ///   carries that holder's contract-defined `summarize_state`
        ///   output. The initiator uses it to compute the delta the
        ///   holder is missing, then sends that delta as
        ///   [`ProbeReconcile`](Self::ProbeReconcile) instead of shipping
        ///   full state into a mesh that already holds the contract. Not
        ///   "ahead/behind": divergent copies merge via the contract's
        ///   commutative monoid.
        ///
        /// Produced by `start_relay_probe`/`drive_relay_probe` (a fresh
        /// holder, or a routing terminus with no holder) and consumed by
        /// `try_summary_first_put` at the originator; see
        /// [`ProbeRequest`](Self::ProbeRequest).
        ProbeResponse {
            id: Transaction,
            /// Key of the probed contract.
            key: ContractKey,
            /// Whether the probe found an existing holder along the route.
            holder_found: bool,
            /// Forward-path hop count, same semantics as
            /// [`Response`](Self::Response)'s `hop_count`.
            /// `#[serde(default)]` is for source-level clarity; bincode is
            /// positional, so cross-version compat rides the handshake
            /// `MIN_COMPATIBLE_VERSION` gate, not the serde default.
            #[serde(default)]
            hop_count: usize,
            /// The found holder's contract-defined `summarize_state`
            /// output (opaque bytes), so the PUT initiator can compute
            /// the delta the holder is missing without re-shipping full
            /// state (summary-first PUT reconcile, #4642 step 3-bis).
            ///
            /// `Some(S_H)` only when `holder_found == true`; `None` when
            /// no holder was found. Deserialized owned (`'static`) via the
            /// local `deser_opt_state_summary` helper, matching the
            /// `ProbeRequest::summary` wire pattern. Appended AFTER
            /// `hop_count` so tag 7's existing prefix stays byte-for-byte
            /// identical; nothing emits this variant yet, so the field
            /// layout stays refinable until first emission ships.
            #[serde(default, deserialize_with = "deser_opt_state_summary")]
            holder_summary: Option<StateSummary<'static>>,
            /// **Reverse leg of the bidirectional reconcile (#4642, step
            /// 3-bis).** The delta the ORIGINATOR is missing relative to the
            /// holder's state, computed by the holder as the mirror of the
            /// originator's forward delta: `compute_delta(their_summary =
            /// ProbeRequest::summary (the originator's summary), our_summary
            /// = holder's summary)`. The originator applies it to its own
            /// local copy (same commutative UPDATE/merge path a holder uses
            /// for the forward `ProbeReconcile`) BEFORE reporting client
            /// success, so both sides converge to the full merged state in a
            /// single round-trip instead of the originator healing only
            /// later via anti-entropy.
            ///
            /// `Some(D_rev)` only when `holder_found == true`, the holder is
            /// genuinely ahead, AND the reverse delta passes the SAME
            /// post-compute efficiency gate the forward delta uses
            /// (`compute_delta`, #4923: refused only when the computed delta
            /// is not smaller than the holder's state). `None` when no
            /// holder was found, when
            /// the originator is already current (empty delta), or when the
            /// reverse delta would be inefficient / uncomputable — in the
            /// last two the originator falls back to healing via a normal
            /// GET / anti-entropy rather than shipping a bloated delta.
            /// Deserialized owned (`'static`) via the local
            /// `deser_opt_state_delta` helper. Appended AFTER
            /// `holder_summary` so tag 7's existing prefix (including
            /// `holder_summary`) stays byte-for-byte identical; the variant
            /// first ships in 0.2.95, so the field layout is still refinable.
            #[serde(default, deserialize_with = "deser_opt_state_delta")]
            reverse_delta: Option<StateDelta<'static>>,
        },

        /// **Summary-first PUT — reconcile write (#4642, step 3-bis, see
        /// [`ProbeRequest`](Self::ProbeRequest)).**
        ///
        /// Sent by the PUT initiator after learning a holder exists
        /// ([`ProbeResponse`](Self::ProbeResponse) with `holder_found ==
        /// true`). Routed hop-by-hop toward the contract key, the same
        /// way [`Request`](Self::Request) and
        /// [`ProbeRequest`](Self::ProbeRequest) are. It carries ONLY the
        /// contract-defined [`StateDelta`], the initiator's contribution
        /// relative to the holder's summary
        /// (`ProbeResponse::holder_summary`), never full state: the whole
        /// point of summary-first PUT is that a PUT into a mesh that
        /// already holds the contract ships a delta, not the full body.
        ///
        /// The first fresh holder this reaches merges the delta via the
        /// contract's `update_state` (`start_relay_probe_reconcile` /
        /// `drive_relay_probe_reconcile`); normal update fan-out then
        /// propagates it to the rest of the subscriber mesh, the same
        /// mechanism `Update` operations use. Fire-and-forget: there is no
        /// reply variant, matching the originator's `try_summary_first_put`,
        /// which completes the PUT once the reconcile is dispatched rather
        /// than waiting for a merge confirmation. When the delta is above
        /// `streaming_threshold` and at least half the state, the originator
        /// ships the full state through the full-state driver instead, which
        /// hears when the transport drops the stream (#6675).
        ProbeReconcile {
            id: Transaction,
            /// Key of the contract being reconciled.
            key: ContractKey,
            /// Contract-defined opaque write delta, relative to the
            /// holder's summary, never full state. Deserialized owned
            /// (`'static`) via the local `deser_state_delta` helper,
            /// mirroring `ProbeRequest::summary`.
            #[serde(deserialize_with = "deser_state_delta")]
            delta: StateDelta<'static>,
            /// Hops to live, decremented at each hop (mirrors
            /// `Request.htl` / `ProbeRequest.htl`).
            htl: usize,
            /// Addresses to skip when selecting next hop (loop prevention).
            skip_list: HashSet<std::net::SocketAddr>,
        },

        /// Code-hash-first PUT request (#5707, tag 9).
        /// Carries full `ContractKey` (including `CodeHash`), parameters,
        /// related contracts, and state without the WASM binary. If the
        /// receiver already holds the WASM blob for `key.code_hash()`, it
        /// reconstructs the `ContractContainer` locally and proceeds as a
        /// normal PUT; otherwise it replies statelessly with [`NeedCode`](Self::NeedCode)
        /// so the sender falls back to full [`Request`](Self::Request) /
        /// [`RequestStreaming`](Self::RequestStreaming).
        /// Emitted only to peers at or above [`crate::node::CODE_HASH_FIRST_MIN_VERSION`].
        RequestCodeHash {
            id: Transaction,
            key: ContractKey,
            #[serde(deserialize_with = "Parameters::deser_params")]
            params: Parameters<'static>,
            #[serde(deserialize_with = "RelatedContracts::deser_related_contracts")]
            related_contracts: RelatedContracts<'static>,
            value: WrappedState,
            htl: usize,
            skip_list: HashSet<std::net::SocketAddr>,
        },

        /// Stateless single-hop refusal to [`RequestCodeHash`](Self::RequestCodeHash)
        /// (#5707, tag 10) indicating the receiver does not hold the WASM blob
        /// for `code_hash` locally and needs the full contract payload.
        NeedCode {
            id: Transaction,
            code_hash: CodeHash,
        },
    }

    impl std::fmt::Debug for PutMsg {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            use crate::util::bounded_debug::{
                BytesPreview, ContractContainerSummary, OptBytesPreview, RelatedContractsSummary,
                SliceCount, StrPreview,
            };
            match self {
                Self::Request {
                    id,
                    contract,
                    related_contracts,
                    value,
                    htl,
                    skip_list,
                } => f
                    .debug_struct("Request")
                    .field("id", id)
                    .field("contract", &ContractContainerSummary(contract))
                    .field(
                        "related_contracts",
                        &RelatedContractsSummary(related_contracts),
                    )
                    .field("value", value)
                    .field("value_bytes", &value.size())
                    .field("htl", htl)
                    .field("skip_list", &SliceCount(skip_list.len()))
                    .finish(),
                Self::Response { id, key, hop_count } => f
                    .debug_struct("Response")
                    .field("id", id)
                    .field("key", key)
                    .field("hop_count", hop_count)
                    .finish(),
                Self::RequestStreaming {
                    id,
                    stream_id,
                    contract_key,
                    total_size,
                    htl,
                    skip_list,
                    subscribe,
                } => f
                    .debug_struct("RequestStreaming")
                    .field("id", id)
                    .field("stream_id", stream_id)
                    .field("contract_key", contract_key)
                    .field("total_size", total_size)
                    .field("htl", htl)
                    .field("skip_list", &SliceCount(skip_list.len()))
                    .field("subscribe", subscribe)
                    .finish(),
                Self::ResponseStreaming {
                    id,
                    key,
                    continue_forwarding,
                    hop_count,
                } => f
                    .debug_struct("ResponseStreaming")
                    .field("id", id)
                    .field("key", key)
                    .field("continue_forwarding", continue_forwarding)
                    .field("hop_count", hop_count)
                    .finish(),
                Self::ForwardingAck { id, contract_key } => f
                    .debug_struct("ForwardingAck")
                    .field("id", id)
                    .field("contract_key", contract_key)
                    .finish(),
                Self::Error { id, cause } => f
                    .debug_struct("Error")
                    .field("id", id)
                    .field("cause", &StrPreview(cause))
                    .finish(),
                Self::ProbeRequest {
                    id,
                    contract_key,
                    summary,
                    htl,
                    skip_list,
                } => f
                    .debug_struct("ProbeRequest")
                    .field("id", id)
                    .field("contract_key", contract_key)
                    .field("summary", &BytesPreview(summary.as_ref()))
                    .field("htl", htl)
                    .field("skip_list", &SliceCount(skip_list.len()))
                    .finish(),
                Self::ProbeResponse {
                    id,
                    key,
                    holder_found,
                    hop_count,
                    holder_summary,
                    reverse_delta,
                } => f
                    .debug_struct("ProbeResponse")
                    .field("id", id)
                    .field("key", key)
                    .field("holder_found", holder_found)
                    .field("hop_count", hop_count)
                    .field(
                        "holder_summary",
                        &OptBytesPreview(holder_summary.as_ref().map(|s| s.as_ref())),
                    )
                    .field(
                        "reverse_delta",
                        &OptBytesPreview(reverse_delta.as_ref().map(|d| d.as_ref())),
                    )
                    .finish(),
                Self::ProbeReconcile {
                    id,
                    key,
                    delta,
                    htl,
                    skip_list,
                } => f
                    .debug_struct("ProbeReconcile")
                    .field("id", id)
                    .field("key", key)
                    .field("delta", &BytesPreview(delta.as_ref()))
                    .field("htl", htl)
                    .field("skip_list", &SliceCount(skip_list.len()))
                    .finish(),
                Self::RequestCodeHash {
                    id,
                    key,
                    params,
                    related_contracts,
                    value,
                    htl,
                    skip_list,
                } => f
                    .debug_struct("RequestCodeHash")
                    .field("id", id)
                    .field("key", key)
                    .field("params", &BytesPreview(params.as_ref()))
                    .field(
                        "related_contracts",
                        &RelatedContractsSummary(related_contracts),
                    )
                    .field("value", value)
                    .field("value_bytes", &value.size())
                    .field("htl", htl)
                    .field("skip_list", &SliceCount(skip_list.len()))
                    .finish(),
                Self::NeedCode { id, code_hash } => f
                    .debug_struct("NeedCode")
                    .field("id", id)
                    .field("code_hash", code_hash)
                    .finish(),
            }
        }
    }

    impl InnerMessage for PutMsg {
        fn id(&self) -> &Transaction {
            match self {
                Self::Request { id, .. }
                | Self::Response { id, .. }
                | Self::RequestStreaming { id, .. }
                | Self::ResponseStreaming { id, .. }
                | Self::ForwardingAck { id, .. }
                | Self::Error { id, .. }
                | Self::ProbeRequest { id, .. }
                | Self::ProbeResponse { id, .. }
                | Self::ProbeReconcile { id, .. }
                | Self::RequestCodeHash { id, .. }
                | Self::NeedCode { id, .. } => id,
            }
        }

        fn requested_location(&self) -> Option<Location> {
            match self {
                Self::Request { contract, .. } => Some(Location::from(contract.id())),
                Self::Response { key, .. } => Some(Location::from(key.id())),
                Self::RequestStreaming { contract_key, .. } => {
                    Some(Location::from(contract_key.id()))
                }
                Self::ResponseStreaming { key, .. } => Some(Location::from(key.id())),
                Self::ForwardingAck { contract_key, .. } => Some(Location::from(contract_key.id())),
                // No contract key in the failure envelope — the originator
                // already knows the key it requested; the failure is keyed
                // by tx only.
                Self::Error { .. } | Self::NeedCode { .. } => None,
                Self::ProbeRequest { contract_key, .. } => Some(Location::from(contract_key.id())),
                Self::ProbeResponse { key, .. } => Some(Location::from(key.id())),
                Self::ProbeReconcile { key, .. } => Some(Location::from(key.id())),
                Self::RequestCodeHash { key, .. } => Some(Location::from(key.id())),
            }
        }
    }

    impl Display for PutMsg {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Request {
                    id, contract, htl, ..
                } => {
                    write!(
                        f,
                        "PutRequest(id: {}, key: {}, htl: {})",
                        id,
                        contract.key(),
                        htl
                    )
                }
                Self::Response { id, key, .. } => {
                    write!(f, "PutResponse(id: {}, key: {})", id, key)
                }
                Self::RequestStreaming {
                    id,
                    stream_id,
                    contract_key,
                    total_size,
                    htl,
                    ..
                } => {
                    write!(
                        f,
                        "PutRequestStreaming(id: {}, key: {}, stream: {}, size: {}, htl: {})",
                        id, contract_key, stream_id, total_size, htl
                    )
                }
                Self::ResponseStreaming {
                    id,
                    key,
                    continue_forwarding,
                    ..
                } => {
                    write!(
                        f,
                        "PutResponseStreaming(id: {}, key: {}, continue: {})",
                        id, key, continue_forwarding
                    )
                }
                Self::ForwardingAck { id, contract_key } => {
                    write!(f, "PutForwardingAck(id: {}, key: {})", id, contract_key)
                }
                Self::Error { id, cause } => {
                    write!(
                        f,
                        "PutError(id: {}, cause: {})",
                        id,
                        crate::util::bounded_debug::StrPreview(cause)
                    )
                }
                Self::ProbeRequest {
                    id,
                    contract_key,
                    summary,
                    htl,
                    ..
                } => {
                    write!(
                        f,
                        "PutProbeRequest(id: {}, key: {}, summary_len: {}, htl: {})",
                        id,
                        contract_key,
                        summary.size(),
                        htl
                    )
                }
                Self::ProbeResponse {
                    id,
                    key,
                    holder_found,
                    holder_summary,
                    reverse_delta,
                    ..
                } => {
                    write!(
                        f,
                        "PutProbeResponse(id: {}, key: {}, holder_found: {}, holder_summary: {}, \
                         reverse_delta: {})",
                        id,
                        key,
                        holder_found,
                        holder_summary.is_some(),
                        reverse_delta.is_some()
                    )
                }
                Self::ProbeReconcile {
                    id,
                    key,
                    delta,
                    htl,
                    ..
                } => {
                    write!(
                        f,
                        "PutProbeReconcile(id: {}, key: {}, delta_len: {}, htl: {})",
                        id,
                        key,
                        delta.size(),
                        htl
                    )
                }
                Self::RequestCodeHash { id, key, htl, .. } => {
                    write!(
                        f,
                        "PutRequestCodeHash(id: {}, key: {}, htl: {})",
                        id, key, htl
                    )
                }
                Self::NeedCode { id, code_hash } => {
                    write!(f, "PutNeedCode(id: {}, code_hash: {})", id, code_hash)
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::wildcard_enum_match_arm)]
mod tests {
    use super::*;
    use crate::message::{InnerMessage, Transaction};
    use crate::operations::test_utils::make_contract_key;

    #[test]
    fn container_sizes_are_those_of_code_and_parameters() {
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
        };
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            std::sync::Arc::new(ContractCode::from(vec![1u8; 5])),
            Parameters::from(vec![2u8; 3]),
        )));
        assert_eq!(super::container_code_size(&contract), 5);
        assert_eq!(super::container_params_size(&contract), 3);
    }

    #[test]
    fn put_msg_id_returns_transaction() {
        let tx = Transaction::new::<PutMsg>();
        let msg = PutMsg::Response {
            id: tx,
            key: make_contract_key(1),
            hop_count: 0,
        };
        assert_eq!(*msg.id(), tx, "id() should return the transaction ID");
    }

    #[test]
    fn put_msg_display_formats_correctly() {
        let tx = Transaction::new::<PutMsg>();
        let msg = PutMsg::Response {
            id: tx,
            key: make_contract_key(1),
            hop_count: 0,
        };
        let display = format!("{}", msg);
        assert!(
            display.contains("PutResponse"),
            "Display should contain message type name"
        );
    }

    /// `PutMsg::Error` honours `id()` and `Display` like every other
    /// variant.
    #[test]
    fn put_msg_error_id_and_display() {
        let tx = Transaction::new::<PutMsg>();
        let msg = PutMsg::Error {
            id: tx,
            cause: "contract rejected: version must be higher".into(),
        };
        assert_eq!(*msg.id(), tx, "id() should return the transaction ID");
        let display = format!("{}", msg);
        assert!(display.contains("PutError"), "Display tag");
        assert!(display.contains("version must be higher"), "Display cause");
    }

    /// `PutMsg::Error` round-trips through bincode intact.
    #[test]
    fn put_msg_error_serde_roundtrip() {
        let tx = Transaction::new::<PutMsg>();
        let cause = "execution error: invalid contract update".to_string();
        let msg = PutMsg::Error {
            id: tx,
            cause: cause.clone(),
        };

        let serialized = bincode::serialize(&msg).expect("serialize");
        let deserialized: PutMsg = bincode::deserialize(&serialized).expect("deserialize");

        match deserialized {
            PutMsg::Error {
                id,
                cause: decoded_cause,
            } => {
                assert_eq!(id, tx);
                assert_eq!(decoded_cause, cause);
            }
            other => panic!("Expected Error, got {other}"),
        }
    }

    /// `Error` is keyed by tx only — `requested_location` must not
    /// gain a phantom location.
    #[test]
    fn put_msg_error_has_no_requested_location() {
        let tx = Transaction::new::<PutMsg>();
        let msg = PutMsg::Error {
            id: tx,
            cause: "x".into(),
        };
        assert!(msg.requested_location().is_none());
    }

    /// Wire-format pin: bincode encodes `PutMsg` variants as a u32 LE
    /// tag in declaration order. Reordering or inserting before an
    /// existing variant is a silent wire-break against deployed peers.
    /// `#[non_exhaustive]` only protects Rust match arms; tag
    /// stability is enforced here.
    ///
    /// **Codec-config assumption.** This test uses default
    /// `bincode::serialize`, which currently emits enum variant tags
    /// as fixed-width `u32` little-endian. The test invariants
    /// (variant tag == declaration index, encoded length ≥ 4 bytes)
    /// depend on that. If the project ever switches bincode codec
    /// config — e.g. to `with_varint_encoding()` (variable-length
    /// tags, breaks length assumption) or `with_big_endian()`
    /// (breaks LE assumption) or to bincode 2's `standard()` config
    /// — this pin must be updated in lockstep, otherwise the wire
    /// format silently changes against deployed peers without
    /// tripping any test. The single source of truth for the codec
    /// config is the deserialize site in the transport stack; keep
    /// that and this test in sync.
    #[test]
    fn put_msg_wire_format_variant_tags_are_stable() {
        let tx = Transaction::new::<PutMsg>();
        let key = make_contract_key(0);
        // One minimal instance per variant, in declaration order.
        let samples: [(u32, PutMsg); 9] = [
            (
                0,
                PutMsg::Request {
                    id: tx,
                    contract: crate::operations::test_utils::make_test_contract(&[]),
                    related_contracts: RelatedContracts::default(),
                    value: WrappedState::new(vec![]),
                    htl: 0,
                    skip_list: Default::default(),
                },
            ),
            (
                1,
                PutMsg::Response {
                    id: tx,
                    key,
                    hop_count: 0,
                },
            ),
            (
                2,
                PutMsg::RequestStreaming {
                    id: tx,
                    stream_id: crate::transport::StreamId::next(),
                    contract_key: key,
                    total_size: 0,
                    htl: 0,
                    skip_list: Default::default(),
                    subscribe: false,
                },
            ),
            (
                3,
                PutMsg::ResponseStreaming {
                    id: tx,
                    key,
                    continue_forwarding: false,
                    hop_count: 0,
                },
            ),
            (
                4,
                PutMsg::ForwardingAck {
                    id: tx,
                    contract_key: key,
                },
            ),
            (
                5,
                PutMsg::Error {
                    id: tx,
                    cause: String::new(),
                },
            ),
            // Tags 6/7/8: summary-first PUT scaffolding (INERT, #4642).
            // Appended AFTER every existing variant so tags 0-5 stay
            // byte-identical, old peers keep deserializing them
            // unchanged. Emission is version-gated (never sent to a
            // pre-floor peer), so these tags never reach a node that
            // can't decode them.
            (
                6,
                PutMsg::ProbeRequest {
                    id: tx,
                    contract_key: key,
                    summary: StateSummary::from(Vec::new()),
                    htl: 0,
                    skip_list: Default::default(),
                },
            ),
            (
                7,
                PutMsg::ProbeResponse {
                    id: tx,
                    key,
                    holder_found: false,
                    hop_count: 0,
                    holder_summary: None,
                    reverse_delta: None,
                },
            ),
            (
                8,
                PutMsg::ProbeReconcile {
                    id: tx,
                    key,
                    delta: StateDelta::from(Vec::new()),
                    htl: 0,
                    skip_list: Default::default(),
                },
            ),
        ];
        for (expected_tag, msg) in samples {
            let bytes = bincode::serialize(&msg).expect("serialize");
            assert!(
                bytes.len() >= 4,
                "encoded PutMsg too short to carry a tag: {msg}"
            );
            let actual_tag = u32::from_le_bytes(bytes[..4].try_into().expect("first 4 bytes"));
            assert_eq!(
                actual_tag, expected_tag,
                "PutMsg wire tag for `{msg}` shifted — reordering variants is a wire-format \
                 break. If you intentionally renumbered, bump the freenet-stdlib major and \
                 coordinate the upgrade."
            );
        }
    }

    /// Summary-first PUT probe (INERT scaffolding, #4642): the
    /// `StateSummary` payload survives a bincode round-trip through the
    /// `deser_state_summary` owned-deserialize path. A borrowed
    /// `StateSummary<'de>` is not `DeserializeOwned`; this asserts the
    /// `#[serde(deserialize_with = ...)]` attribute makes the variant
    /// cross the wire intact (the wire is what a future emitting piece
    /// will send once version-gated on).
    #[test]
    fn put_msg_probe_request_serde_roundtrip() {
        let tx = Transaction::new::<PutMsg>();
        let key = make_contract_key(3);
        let summary_bytes = vec![0xAB, 0xCD, 0xEF, 0x01, 0x02];
        let mut skip_list = std::collections::HashSet::new();
        skip_list.insert(std::net::SocketAddr::from(([127, 0, 0, 1], 8080)));
        let msg = PutMsg::ProbeRequest {
            id: tx,
            contract_key: key,
            summary: StateSummary::from(summary_bytes.clone()),
            htl: 7,
            skip_list: skip_list.clone(),
        };

        let bytes = bincode::serialize(&msg).expect("serialize");
        let decoded: PutMsg = bincode::deserialize(&bytes).expect("deserialize");
        match decoded {
            PutMsg::ProbeRequest {
                id,
                contract_key,
                summary,
                htl,
                skip_list: decoded_skip,
            } => {
                assert_eq!(id, tx);
                assert_eq!(contract_key, key);
                assert_eq!(
                    summary.as_ref(),
                    summary_bytes.as_slice(),
                    "opaque summary bytes must survive the bincode round-trip"
                );
                assert_eq!(htl, 7);
                assert_eq!(decoded_skip, skip_list);
            }
            other => panic!("expected ProbeRequest, got {other}"),
        }
    }

    /// Summary-first PUT dispatch reply (#4642): the new-vs-existing signal
    /// (`holder_found`), `hop_count`, the trailing `holder_summary`, and the
    /// bidirectional-reconcile `reverse_delta` round-trip through bincode.
    /// Covers the `None`/`Some` cross-product for both opaque trailing fields
    /// so the `deser_opt_state_summary` and `deser_opt_state_delta`
    /// owned-deserialize paths are both exercised (including the case where
    /// the holder ships a reverse delta back to a behind originator).
    #[test]
    fn put_msg_probe_response_serde_roundtrip() {
        let key = make_contract_key(4);
        // (holder_found, hop_count, holder_summary bytes, reverse_delta bytes)
        type ProbeResponseCase = (bool, usize, Option<Vec<u8>>, Option<Vec<u8>>);
        let cases: [ProbeResponseCase; 3] = [
            // No holder: both trailing fields absent.
            (false, 0usize, None, None),
            // Holder found, originator current-or-ahead: summary present, no
            // reverse delta shipped.
            (true, 5usize, Some(vec![0x11, 0x22, 0x33, 0x44]), None),
            // Holder found AND ahead: summary present and a reverse delta
            // shipped back to the behind originator.
            (
                true,
                2usize,
                Some(vec![0xAA, 0xBB]),
                Some(vec![0x55, 0x66, 0x77, 0x88, 0x99]),
            ),
        ];
        for (holder_found, hop_count, summary_bytes, reverse_delta_bytes) in cases {
            let tx = Transaction::new::<PutMsg>();
            let msg = PutMsg::ProbeResponse {
                id: tx,
                key,
                holder_found,
                hop_count,
                holder_summary: summary_bytes.clone().map(StateSummary::from),
                reverse_delta: reverse_delta_bytes.clone().map(StateDelta::from),
            };
            let bytes = bincode::serialize(&msg).expect("serialize");
            let decoded: PutMsg = bincode::deserialize(&bytes).expect("deserialize");
            match decoded {
                PutMsg::ProbeResponse {
                    id,
                    key: decoded_key,
                    holder_found: decoded_holder,
                    hop_count: decoded_hops,
                    holder_summary: decoded_summary,
                    reverse_delta: decoded_reverse,
                } => {
                    assert_eq!(id, tx);
                    assert_eq!(decoded_key, key);
                    assert_eq!(decoded_holder, holder_found);
                    assert_eq!(decoded_hops, hop_count);
                    match (&decoded_summary, &summary_bytes) {
                        (Some(decoded), Some(expected)) => {
                            assert_eq!(
                                decoded.as_ref(),
                                expected.as_slice(),
                                "opaque holder_summary bytes must survive the bincode round-trip"
                            );
                        }
                        (None, None) => {}
                        _ => panic!(
                            "holder_summary presence mismatch: decoded {decoded_summary:?} vs \
                             expected {summary_bytes:?}"
                        ),
                    }
                    match (&decoded_reverse, &reverse_delta_bytes) {
                        (Some(decoded), Some(expected)) => {
                            assert_eq!(
                                decoded.as_ref(),
                                expected.as_slice(),
                                "opaque reverse_delta bytes must survive the bincode round-trip"
                            );
                        }
                        (None, None) => {}
                        _ => panic!(
                            "reverse_delta presence mismatch: decoded {decoded_reverse:?} vs \
                             expected {reverse_delta_bytes:?}"
                        ),
                    }
                }
                other => panic!("expected ProbeResponse, got {other}"),
            }
        }
    }

    /// Summary-first PUT reconcile write (INERT scaffolding, #4642): the
    /// opaque `StateDelta`, `htl`, and `skip_list` round-trip through
    /// bincode via the `deser_state_delta` owned-deserialize path.
    #[test]
    fn put_msg_probe_reconcile_serde_roundtrip() {
        let tx = Transaction::new::<PutMsg>();
        let key = make_contract_key(5);
        let delta_bytes = vec![0x9A, 0xBC, 0xDE, 0xF0, 0x12, 0x34];
        let mut skip_list = std::collections::HashSet::new();
        skip_list.insert(std::net::SocketAddr::from(([127, 0, 0, 1], 9090)));
        skip_list.insert(std::net::SocketAddr::from(([10, 0, 0, 1], 4242)));
        let msg = PutMsg::ProbeReconcile {
            id: tx,
            key,
            delta: StateDelta::from(delta_bytes.clone()),
            htl: 3,
            skip_list: skip_list.clone(),
        };

        let bytes = bincode::serialize(&msg).expect("serialize");
        let decoded: PutMsg = bincode::deserialize(&bytes).expect("deserialize");
        match decoded {
            PutMsg::ProbeReconcile {
                id,
                key: decoded_key,
                delta,
                htl,
                skip_list: decoded_skip,
            } => {
                assert_eq!(id, tx);
                assert_eq!(decoded_key, key);
                assert_eq!(
                    delta.as_ref(),
                    delta_bytes.as_slice(),
                    "opaque delta bytes must survive the bincode round-trip"
                );
                assert_eq!(htl, 3);
                assert_eq!(decoded_skip, skip_list);
            }
            other => panic!("expected ProbeReconcile, got {other}"),
        }
    }

    /// `id()` and `requested_location()` cover the summary-first
    /// scaffolding variants: the probe/dispatch reply/reconcile carry the
    /// tx and a key-derived location like every other addressed PUT
    /// variant.
    #[test]
    fn put_msg_probe_variants_id_and_location() {
        let tx = Transaction::new::<PutMsg>();
        let key = make_contract_key(9);
        let req = PutMsg::ProbeRequest {
            id: tx,
            contract_key: key,
            summary: StateSummary::from(Vec::new()),
            htl: 1,
            skip_list: Default::default(),
        };
        let resp = PutMsg::ProbeResponse {
            id: tx,
            key,
            holder_found: true,
            hop_count: 0,
            holder_summary: None,
            reverse_delta: None,
        };
        let reconcile = PutMsg::ProbeReconcile {
            id: tx,
            key,
            delta: StateDelta::from(Vec::new()),
            htl: 1,
            skip_list: Default::default(),
        };
        assert_eq!(*req.id(), tx);
        assert_eq!(*resp.id(), tx);
        assert_eq!(*reconcile.id(), tx);
        assert!(req.requested_location().is_some());
        assert!(resp.requested_location().is_some());
        assert!(reconcile.requested_location().is_some());
    }

    /// `bound_cause` keeps short strings byte-identical and truncates
    /// long strings to `PUT_TERMINAL_CAUSE_MAX_BYTES` with a
    /// `...[truncated]` suffix. Used as the DoS-amplification guard
    /// when `PutMsg::Error` flows multi-hop.
    #[test]
    fn bound_cause_short_string_passes_through() {
        let s = "execution error: contract rejected".to_string();
        assert_eq!(bound_cause(s.clone()), s);
    }

    #[test]
    fn bound_cause_truncates_oversize_at_char_boundary() {
        let s = "a".repeat(PUT_TERMINAL_CAUSE_MAX_BYTES * 2);
        let bounded = bound_cause(s);
        assert!(bounded.len() <= PUT_TERMINAL_CAUSE_MAX_BYTES);
        assert!(bounded.ends_with("...[truncated]"));
    }

    #[test]
    fn bound_cause_never_splits_utf8_codepoint() {
        // PR #4126 review item M2: the previous version of this test
        // used `"好".repeat(_)` — 3-byte codepoints. The internal
        // budget `PUT_TERMINAL_CAUSE_MAX_BYTES - "...[truncated]".len()`
        // is currently `2048 - 14 = 2034`, and `2034 % 3 == 0`, so
        // the cut landed exactly on a codepoint boundary and the
        // `while !is_char_boundary(cut)` walk-back loop ran zero
        // iterations. The "never splits" guarantee was therefore
        // never actually exercised.
        //
        // Switch to a 4-byte codepoint (U+1D11E "𝄞", G clef) sized so
        // the cap lands mid-codepoint, forcing the walk-back to
        // execute. `2034 % 4 == 2` → byte 2034 is two bytes into a
        // 4-byte codepoint, so `is_char_boundary(2034)` MUST be false
        // and the loop MUST trim at least one byte.
        const FOUR_BYTE: &str = "𝄞"; // U+1D11E, 4 bytes UTF-8
        assert_eq!(FOUR_BYTE.len(), 4);

        // 600 × 4 = 2400 bytes, well over the cap.
        let n_codepoints = 600;
        let s: String = FOUR_BYTE.repeat(n_codepoints);
        assert_eq!(s.len(), 4 * n_codepoints);

        // Sanity: the raw budget cut WOULD split a codepoint on this
        // input. If this assertion ever stops holding (e.g. someone
        // changes the cap or the suffix length so the budget realigns
        // on 4), this test is back to being a no-op and needs to
        // pick a different codepoint width.
        let suffix_len = "...[truncated]".len();
        let raw_budget = PUT_TERMINAL_CAUSE_MAX_BYTES.saturating_sub(suffix_len);
        assert!(
            !s.is_char_boundary(raw_budget),
            "test invariant: raw budget {raw_budget} must land mid-codepoint \
             for the walk-back loop to be exercised — pick a codepoint width \
             coprime with the budget"
        );

        let bounded = bound_cause(s);
        assert!(
            bounded.is_char_boundary(bounded.len()),
            "bounded output must end on a UTF-8 codepoint boundary"
        );
        // Strict-less-than is the proof that the walk-back actually
        // ran: had it taken zero iterations the output length would
        // equal exactly `PUT_TERMINAL_CAUSE_MAX_BYTES`. A trimmed
        // walk-back leaves bounded.len() < cap.
        assert!(
            bounded.len() < PUT_TERMINAL_CAUSE_MAX_BYTES,
            "walk-back must have trimmed at least one byte (cap={}, \
             actual bounded.len()={})",
            PUT_TERMINAL_CAUSE_MAX_BYTES,
            bounded.len()
        );
        assert!(bounded.ends_with("...[truncated]"));
        // Re-parsing must not panic.
        let _ = bounded.chars().count();
    }

    /// PR #4126 review minor: pin the off-by-one boundary around the
    /// cap. `bound_cause` MUST be byte-identical for input of length
    /// `PUT_TERMINAL_CAUSE_MAX_BYTES` (the if-guard takes `<=`), and
    /// MUST truncate (with suffix) starting at `+1`.
    #[test]
    fn bound_cause_cap_boundary_is_inclusive() {
        // Exactly at the cap → no truncation.
        let exact = "a".repeat(PUT_TERMINAL_CAUSE_MAX_BYTES);
        let bounded = bound_cause(exact.clone());
        assert_eq!(
            bounded, exact,
            "input of exactly PUT_TERMINAL_CAUSE_MAX_BYTES bytes must pass \
             through verbatim — the cap is INCLUSIVE"
        );

        // One byte over → truncation with suffix.
        let one_over = "a".repeat(PUT_TERMINAL_CAUSE_MAX_BYTES + 1);
        let bounded = bound_cause(one_over);
        assert!(
            bounded.ends_with("...[truncated]"),
            "input of PUT_TERMINAL_CAUSE_MAX_BYTES + 1 bytes MUST be \
             truncated with the suffix marker"
        );
        assert!(
            bounded.len() <= PUT_TERMINAL_CAUSE_MAX_BYTES,
            "truncated output MUST fit within the cap"
        );
    }

    /// `PutTerminalError::from_wire` applies `bound_cause`, so an
    /// attacker-controlled upstream cannot inflate the per-hop cost
    /// of `PutMsg::Error` by emitting multi-MB causes.
    #[test]
    fn put_terminal_error_from_wire_truncates() {
        let oversize = "x".repeat(PUT_TERMINAL_CAUSE_MAX_BYTES * 3);
        let err = PutTerminalError::from_wire(oversize);
        assert!(err.as_str().len() <= PUT_TERMINAL_CAUSE_MAX_BYTES);
        assert!(err.as_str().ends_with("...[truncated]"));
    }

    #[test]
    fn test_forwarding_ack_serde_roundtrip() {
        let tx = Transaction::new::<PutMsg>();
        let key = make_contract_key(42);
        let msg = PutMsg::ForwardingAck {
            id: tx,
            contract_key: key,
        };

        let serialized = bincode::serialize(&msg).expect("serialize");
        let deserialized: PutMsg = bincode::deserialize(&serialized).expect("deserialize");

        match deserialized {
            PutMsg::ForwardingAck { id, contract_key } => {
                assert_eq!(id, tx);
                assert_eq!(contract_key, key);
            }
            other => panic!("Expected ForwardingAck, got {other}"),
        }
    }

    /// Regression test: `PutMsg::Response.hop_count` and
    /// `PutMsg::ResponseStreaming.hop_count` roundtrip through bincode.
    ///
    /// Before #4248 the PUT telemetry path computed `hop_count` at log time
    /// via `op_manager.get_current_hop(id)`, which returned `None` once the
    /// operation had been cleaned up — i.e., on the vast majority of
    /// terminal PUT events.  The fix carries the value on the wire so the
    /// originator has it when constructing `PutSuccess` log events.  This
    /// test asserts that the new field survives round-trip serialisation
    /// for both `Response` and `ResponseStreaming` variants — i.e., the
    /// wire format actually carries it.
    ///
    /// bincode-positional caveat: any future positional change here will
    /// break older binaries; see the `MIN_COMPATIBLE_VERSION` bump that
    /// accompanies this PR.
    #[test]
    fn test_put_msg_response_hop_count_roundtrip() {
        let key = make_contract_key(7);
        let cases: &[(&str, usize)] = &[
            ("zero", 0),
            ("one", 1),
            ("mid", 4),
            ("htl", 10),
            ("large", 64),
        ];
        for (label, hop_count) in cases.iter().copied() {
            // Response variant
            let response = PutMsg::Response {
                id: Transaction::new::<PutMsg>(),
                key,
                hop_count,
            };
            let bytes = bincode::serialize(&response).expect(label);
            let restored: PutMsg = bincode::deserialize(&bytes).expect(label);
            match restored {
                PutMsg::Response { hop_count: hc, .. } => {
                    assert_eq!(hc, hop_count, "Response.hop_count must roundtrip ({label})")
                }
                _ => panic!("expected Response for {label}"),
            }

            // ResponseStreaming variant
            let streaming = PutMsg::ResponseStreaming {
                id: Transaction::new::<PutMsg>(),
                key,
                continue_forwarding: false,
                hop_count,
            };
            let bytes = bincode::serialize(&streaming).expect(label);
            let restored: PutMsg = bincode::deserialize(&bytes).expect(label);
            match restored {
                PutMsg::ResponseStreaming { hop_count: hc, .. } => assert_eq!(
                    hc, hop_count,
                    "ResponseStreaming.hop_count must roundtrip ({label})"
                ),
                _ => panic!("expected ResponseStreaming for {label}"),
            }
        }
    }

    /// Pin: the PUT GC speculative retry accumulator and retry-count
    /// map must not return. Their reintroduction risks the per-tx
    /// DashMap leak the surrounding code was rebuilt to avoid.
    #[test]
    fn put_gc_speculative_retry_block_must_stay_deleted() {
        let src = include_str!("../node/op_state_manager.rs");
        assert!(
            !src.contains("put_retry_candidates"),
            "`put_retry_candidates` accumulator must stay deleted"
        );
        assert!(
            !src.contains("put_retried"),
            "`put_retried` retry-count map must stay deleted"
        );
    }

    /// Pin: `OpManager::completed` must not touch any per-op DashMap.
    /// The surviving completion side effects are limited to the global
    /// `under_progress` / `completed` sets and the `request_router`.
    #[test]
    fn completed_must_not_touch_per_op_dashmaps() {
        let src = include_str!("../node/op_state_manager.rs");
        let fn_start = src
            .find("pub fn completed(&self, id: Transaction)")
            .expect("OpManager::completed not found");
        let fn_end = src[fn_start..]
            .find("\n    }\n")
            .expect("OpManager::completed closing brace not found")
            + fn_start;
        let body = &src[fn_start..fn_end];
        for forbidden in [
            "self.ops.connect",
            "self.ops.put",
            "self.ops.get",
            "self.ops.subscribe",
            "self.ops.update",
        ] {
            assert!(
                !body.contains(forbidden),
                "OpManager::completed must not reference `{forbidden}`"
            );
        }
    }

    /// Pin: ForwardingAck senders must not return. Relay drivers omit
    /// them (would race the capacity-1 reply waiter) and the consumer
    /// is a no-op.
    #[test]
    fn put_forwarding_ack_senders_must_stay_deleted() {
        let src = include_str!("put.rs");
        let needle = format!("NetMessage::from({}::ForwardingAck", "PutMsg",);
        assert!(
            !src.contains(&needle),
            "ForwardingAck senders must not be reintroduced"
        );
    }

    /// Regression guard for the freenet-stdlib mirror demo 180s timeout
    /// (2026-05-14). `finalize_put_at_originator` MUST call the
    /// originator-side mark so PUT'd-but-never-GET'd contracts get the
    /// local-client flag set on their hosting cache entry. Without this,
    /// `contracts_needing_renewal` excludes them, the subscription
    /// expires, the entry eventually gets evicted, and the next cold
    /// remote GET fails the `is_locally_hosted` shortcut and routes to
    /// the network — where, for a contract no other peer subscribes to,
    /// the GetOp hangs until the WS client's 180s timeout fires.
    ///
    /// Implementation note: matches on the exact executable call syntax
    /// AFTER stripping line comments, so the assertion can't be satisfied
    /// by a doc comment that merely mentions the function name (Codex
    /// caught this in PR #4133's first review iteration).
    #[test]
    fn finalize_put_at_originator_marks_local_client_access() {
        const SOURCE: &str = include_str!("put.rs");

        let fn_start = SOURCE
            .find("pub(super) async fn finalize_put_at_originator(")
            .expect("finalize_put_at_originator definition not found");
        let body_start = SOURCE[fn_start..]
            .find('{')
            .map(|p| fn_start + p)
            .expect("function body opening brace not found");
        let body_end = SOURCE[body_start..]
            .find("\n}\n")
            .map(|p| body_start + p)
            .expect("function body closing brace not found");
        let body = &SOURCE[body_start..body_end];

        // Strip line comments before matching so a doc comment that
        // mentions the function name doesn't false-pass the assertion.
        let executable: String = body
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");

        assert!(
            executable.contains("ring.mark_local_client_access(&key)"),
            "finalize_put_at_originator MUST call \
             `op_manager.ring.mark_local_client_access(&key)` (executable \
             code, not just a comment mention) so self-hosted contracts \
             get the local-client flag set. Without this call, the \
             freenet-stdlib mirror demo 180s cold-GET timeout (2026-05-14) \
             returns. See contracts_needing_renewal at hosting.rs:971-991 \
             for the downstream gate that depends on this flag."
        );
    }

    /// Pin (#2257): `put_contract` — the shared storage chokepoint for the
    /// network/relay PUT path — MUST reject debug-compiled WASM
    /// (`contains_debug_sections`) before notifying the contract handler
    /// to store it. This is the only debug-WASM guard for contracts
    /// arriving via relay/forwarding (`relay_put_store_locally`), which
    /// bypasses the originator-side `process_open_request` /
    /// `contract_requests` guards. Without it a malicious or
    /// mixed-version peer could still get this node to store and
    /// re-forward a debug build. Matches on executable code (line comments
    /// stripped) so the doc comment above the call can't false-pass.
    #[test]
    fn put_contract_rejects_debug_wasm_before_storing() {
        const SOURCE: &str = include_str!("put.rs");
        let fn_start = SOURCE
            .find("pub(super) async fn put_contract(")
            .expect("put_contract definition not found");
        let body_start = SOURCE[fn_start..]
            .find('{')
            .map(|p| fn_start + p)
            .expect("put_contract body opening brace not found");
        let body_end = SOURCE[body_start..]
            .find("\n}\n")
            .map(|p| body_start + p)
            .expect("put_contract body closing brace not found");
        let body = &SOURCE[body_start..body_end];
        let executable: String = body
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");

        let guard_pos = executable
            .find("contains_debug_sections")
            .expect("put_contract must call contains_debug_sections (executable code)");
        let store_pos = executable
            .find("notify_contract_handler")
            .expect("put_contract must call notify_contract_handler");
        assert!(
            guard_pos < store_pos,
            "the debug-WASM guard MUST run BEFORE notify_contract_handler so a \
             relayed debug contract is rejected before this node stores it"
        );
    }

    /// The body of the top-level (column 0) `fn` whose signature starts with
    /// `sig`, with line comments stripped. Panics when the signature is not
    /// found at column 0, so a moved anchor fails loudly instead of matching
    /// this test's own (indented) literal.
    fn executable_fn_body(source: &str, sig: &str) -> String {
        let fn_start = source
            .find(&format!("\n{sig}"))
            .map(|p| p + 1)
            .unwrap_or_else(|| panic!("`{sig}` not found at column 0"));
        let body_end = source[fn_start..]
            .find("\n}\n")
            .map(|p| fn_start + p)
            .expect("function closing brace not found");
        source[fn_start..body_end]
            .lines()
            .map(|line| line.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Require that the parameter bound's result is acted on: the call sits
    /// in an `if let Some(..) =` condition at statement position and the
    /// block it guards returns. Text-order alone would pass with the result
    /// discarded (`let _ = reject_new_contract_container(..)`).
    fn assert_bound_result_returns(body: &str, store: &str, what: &str) {
        let call = body
            .find("reject_new_contract_container(")
            .unwrap_or_else(|| panic!("{what} must apply the parameter bound"));
        let store_at = body
            .find(store)
            .unwrap_or_else(|| panic!("{what} must call {store}"));
        assert!(call < store_at, "the bound must run before the store");
        // Everything before the call on its statement, whitespace-normalised.
        let before: String = body[..call]
            .rsplit([';', '{', '}'])
            .next()
            .unwrap_or("")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let before = before.trim_end_matches("crate::operations::put::").trim();
        assert!(
            before.ends_with("if let Some(too_large) ="),
            "{what}: the bound's result must be matched by `if let Some(..) =` at statement \
             position, got `{before}`"
        );
        let after = &body[call..];
        let open = after.find('{').expect("the guarded block must open");
        let block: String = after[open..].chars().take(400).collect();
        let block_end = block.find("\n    }").unwrap_or(block.len());
        assert!(
            block[..block_end].contains("return Err("),
            "{what}: the guarded block must return the refusal"
        );
    }

    /// Pin: `put_contract` applies the parameter size bound before it asks
    /// the contract handler to store anything. It is a second check behind
    /// the relay drivers' ingress checks (which a behavioural test cannot get
    /// past), so a behavioural test cannot see it go missing.
    #[test]
    fn put_contract_bounds_parameters_before_storing() {
        let body = executable_fn_body(include_str!("put.rs"), "pub(super) async fn put_contract(");
        assert_bound_result_returns(&body, "notify_contract_handler", "put_contract");
    }

    /// Pin: the streaming relay applies the parameter size bound to the
    /// assembled contract before it stores it. Streaming PUTs are assembled
    /// from a transport stream, which the unit-test harness cannot drive, so
    /// this pins the call instead.
    #[test]
    fn streaming_relay_bounds_parameters_before_storing() {
        let body = executable_fn_body(
            include_str!("put/op_ctx_task.rs"),
            "async fn drive_relay_put_streaming<",
        );
        assert_bound_result_returns(
            &body,
            "relay_put_store_or_skip(",
            "drive_relay_put_streaming",
        );
    }

    #[test]
    fn code_hash_first_put_variants_roundtrip_and_preserve_legacy_discriminants() {
        let tx = Transaction::new::<PutMsg>();
        let key = make_contract_key(77);
        let code_hash = *key.code_hash();
        let contract = crate::operations::test_utils::make_test_contract(b"put-tag-pin");
        let sid = crate::transport::StreamId::next();

        let variants: Vec<(u32, PutMsg)> = vec![
            (
                0,
                PutMsg::Request {
                    id: tx,
                    contract,
                    related_contracts: RelatedContracts::new(),
                    value: WrappedState::new(vec![1]),
                    htl: 5,
                    skip_list: Default::default(),
                },
            ),
            (
                1,
                PutMsg::Response {
                    id: tx,
                    key,
                    hop_count: 1,
                },
            ),
            (
                2,
                PutMsg::RequestStreaming {
                    id: tx,
                    stream_id: sid,
                    contract_key: key,
                    total_size: 100,
                    htl: 5,
                    skip_list: Default::default(),
                    subscribe: false,
                },
            ),
            (
                3,
                PutMsg::ResponseStreaming {
                    id: tx,
                    key,
                    continue_forwarding: false,
                    hop_count: 1,
                },
            ),
            (
                4,
                PutMsg::ForwardingAck {
                    id: tx,
                    contract_key: key,
                },
            ),
            (
                5,
                PutMsg::Error {
                    id: tx,
                    cause: "err".into(),
                },
            ),
            (
                6,
                PutMsg::ProbeRequest {
                    id: tx,
                    contract_key: key,
                    summary: StateSummary::from(vec![]),
                    htl: 5,
                    skip_list: Default::default(),
                },
            ),
            (
                7,
                PutMsg::ProbeResponse {
                    id: tx,
                    key,
                    holder_found: false,
                    holder_summary: None,
                    hop_count: 1,
                    reverse_delta: None,
                },
            ),
            (
                8,
                PutMsg::ProbeReconcile {
                    id: tx,
                    key,
                    delta: StateDelta::from(vec![1]),
                    htl: 5,
                    skip_list: Default::default(),
                },
            ),
            (
                9,
                PutMsg::RequestCodeHash {
                    id: tx,
                    key,
                    params: Parameters::from(vec![1, 2, 3]),
                    related_contracts: RelatedContracts::new(),
                    value: WrappedState::new(vec![4, 5]),
                    htl: 5,
                    skip_list: Default::default(),
                },
            ),
            (10, PutMsg::NeedCode { id: tx, code_hash }),
        ];

        for (expected_tag, msg) in variants {
            let bytes = bincode::serialize(&msg).expect("serialize PutMsg");
            let tag = u32::from_le_bytes(bytes[..4].try_into().unwrap());
            assert_eq!(tag, expected_tag, "bincode discriminant shifted for {msg}");
            let restored: PutMsg = bincode::deserialize(&bytes).expect("deserialize PutMsg");
            assert_eq!(*restored.id(), tx);
        }
    }

    #[test]
    fn reconstruct_and_verify_container_enforces_identity_and_debug_wasm() {
        let clean_wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let code = std::sync::Arc::new(ContractCode::from(clean_wasm));
        let params = Parameters::from(vec![7, 8, 9]);
        let key = ContractKey::from_params_and_code(&params, &*code);

        // Honest reconstruction succeeds.
        let container = reconstruct_and_verify_container(&key, params.clone(), code.clone())
            .expect("honest reconstruction must succeed");
        assert_eq!(container.key(), key);
        assert_eq!(container.params().as_ref(), &[7, 8, 9]);

        // Wrong code hash is rejected.
        let wrong_code_key = ContractKey::from_id_and_code(*key.id(), CodeHash::new([0xAA; 32]));
        let err = reconstruct_and_verify_container(&wrong_code_key, params.clone(), code.clone())
            .unwrap_err();
        assert!(err.contains("code hash"), "got: {err}");

        // Forged parameters (valid code hash, wrong instance id) are rejected.
        let forged_params = Parameters::from(vec![1, 2, 3]);
        assert!(verify_key_matches_params(&key, &params));
        assert!(!verify_key_matches_params(&key, &forged_params));
        let err = reconstruct_and_verify_container(&key, forged_params, code).unwrap_err();
        assert!(err.contains("instance id"), "got: {err}");

        // Empty input and truncated header are rejected by `wasm_is_valid_without_debug_sections`.
        let empty_err = crate::contract::wasm_is_valid_without_debug_sections(&[]).unwrap_err();
        assert!(
            empty_err.contains("structural parse") || empty_err.contains("empty"),
            "got: {empty_err}"
        );
        let trunc_err =
            crate::contract::wasm_is_valid_without_debug_sections(&[0x00, 0x61]).unwrap_err();
        assert!(trunc_err.contains("structural parse"), "got: {trunc_err}");

        // Non-WASM garbage bytes with matching key/params are rejected by structural parse.
        let garbage = std::sync::Arc::new(ContractCode::from(vec![0xDE, 0xAD, 0xBE, 0xEF]));
        let garbage_key = ContractKey::from_params_and_code(&params, &*garbage);
        let err =
            reconstruct_and_verify_container(&garbage_key, params.clone(), garbage).unwrap_err();
        assert!(err.contains("structural parse"), "got: {err}");

        // Oversized (> MAX_MODULE_BYTES) bytes are rejected before hashing.
        let oversized = std::sync::Arc::new(ContractCode::from(vec![
            0u8;
            crate::wasm_runtime::MAX_MODULE_BYTES
                + 1
        ]));
        let oversized_key = ContractKey::from_params_and_code(&params, &*oversized);
        let err = reconstruct_and_verify_container(&oversized_key, params.clone(), oversized)
            .unwrap_err();
        assert!(err.contains("MAX_MODULE_BYTES"), "got: {err}");

        // WASM carrying a `.debug_info` custom section is rejected.
        let mut debug_wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];
        let name = b".debug_info";
        debug_wasm.push(0x00); // custom section id
        debug_wasm.push((1 + name.len() + 1) as u8); // section size
        debug_wasm.push(name.len() as u8);
        debug_wasm.extend_from_slice(name);
        debug_wasm.push(0x00); // 1 byte payload
        let debug_code = std::sync::Arc::new(ContractCode::from(debug_wasm));
        let debug_key = ContractKey::from_params_and_code(&params, &*debug_code);
        let err = reconstruct_and_verify_container(&debug_key, params, debug_code).unwrap_err();
        assert!(err.contains("debug"), "got: {err}");
    }

    /// A PUT must reach every co-host, also while a relayed update of the same
    /// contract is being applied: that update's list says nothing about the PUT.
    #[tokio::test]
    async fn a_put_fans_out_to_everyone_during_a_relayed_update() {
        use crate::operations::route_attempt::driver_test_support::{
            op_manager_with_peers_and_store, set_put_state_changed,
        };
        use crate::ring::broadcast_coverage::test_support::{
            assert_write_reaches_everyone, relayed_update_in_flight,
        };
        let label = "put-coverage";
        let (op_manager, _rx, _peers, _guards, _store) =
            op_manager_with_peers_and_store(label, 0).await;
        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            std::sync::Arc::new(ContractCode::from(vec![7u8; 16])),
            Parameters::from(vec![]),
        )));
        let key = contract.key();
        let coverage = &op_manager.broadcast_coverage;
        for state_changed in [true, false] {
            set_put_state_changed(label, state_changed);
            let relayed = relayed_update_in_flight(coverage, key.id());
            put_contract(
                &op_manager,
                key,
                WrappedState::new(vec![1]),
                RelatedContracts::default(),
                &contract,
                crate::contract::Priority::NetworkRelay,
                crate::contract::PutOrigin::RelayedPutStore,
            )
            .await
            .expect("the stub handler accepts the PUT");
            assert_write_reaches_everyone(coverage, key.id(), relayed, i32::from(state_changed));
        }
    }
}
