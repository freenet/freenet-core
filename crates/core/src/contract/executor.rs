//! Executes WASM contract and delegate code within a sandboxed environment (`WasmRuntime`).
//! Communicates with the `ContractHandler`.
//! See `architecture.md`.

use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::future::Future;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use either::Either;
use freenet_stdlib::client_api::{
    ClientError as WsClientError, ClientRequest, ContractError as StdContractError,
    ContractRequest, ContractResponse, DelegateError as StdDelegateError, DelegateRequest,
    HostResponse::{self, DelegateResponse},
    RequestError,
};
use freenet_stdlib::prelude::*;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use super::storages::Storage;
use crate::config::Config;
use crate::node::OpManager;
use crate::operations::get::GetResult;
use crate::util::byte_bounded_lru::{ByteBoundedLruCache, ByteLruGauges};
use crate::wasm_runtime::{
    ContractRuntimeInterface, ContractStore, DelegateRuntimeInterface, DelegateStore, Runtime,
    SecretsStore, SharedStores, StateStorage, StateStore, StateStoreError, UserSecretContext,
};
use crate::{client_events::ClientId, operations};

pub(super) mod init_tracker;
pub(super) mod mock_runtime;
pub(crate) mod mock_wasm_runtime;
#[cfg(test)]
mod pool_tests;
pub(super) mod runtime;
pub(crate) use runtime::MAX_RELATED_CONTRACTS_PER_REQUEST;

/// Notification sent when a subscribed contract's state changes.
///
/// Delivered to the `contract_handling()` loop from
/// `Executor::finalize_state_commit`, the single post-store fan-out site for
/// every state-storing path: the initial-state install, the merge path, and
/// both branches of `perform_contract_put`. It used to be sent from
/// `commit_state_update` alone, so an install — including every
/// ResyncResponse-driven recovery — notified no delegate at all (#5481).
///
/// Uses `Arc<WrappedState>` so multiple subscribers share one allocation.
pub(crate) struct DelegateNotification {
    pub delegate_key: DelegateKey,
    pub contract_id: ContractInstanceId,
    pub new_state: Arc<WrappedState>,
}

/// Buffer size for the delegate notification channel. Notifications that exceed
/// this limit are dropped with a warning — the delegate will see the next state
/// change instead. This prevents unbounded memory growth under load.
pub(crate) const DELEGATE_NOTIFICATION_CHANNEL_SIZE: usize = 1000;

/// Maximum number of subscriber clients per contract.
/// Prevents unbounded WASM amplification and memory growth from notification fan-out.
///
/// On a hosted node this is what one user may hold; the contract as a whole is
/// bounded by [`MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT`].
pub(crate) const MAX_SUBSCRIBERS_PER_CONTRACT: usize = 256;

/// Maximum number of subscriber clients, over all users, that may subscribe to
/// a single contract on a hosted node.
///
/// Every visitor of a hosted node subscribes to the same popular contracts
/// (such as River rooms or hosted webapps), so the ordinary 256 cap caps
/// concurrent visitors on those contracts. Matches
/// `MAX_HOSTED_APPS_PER_DELEGATE` and the hosted permission-socket cap (4096).
///
/// Each hosted user token is still bounded to [`MAX_SUBSCRIBERS_PER_CONTRACT`]
/// (256) subscriptions on any single contract, and WASM delta computations per
/// fan-out remain capped at [`MAX_DELTA_COMPUTATIONS_PER_FANOUT`] (32).
///
/// Trade-offs and boundaries:
/// - **Per-token cap:** Because hosted user tokens are free to mint, a
///   deliberate client minting 16 tokens with 256 subscriptions each can still
///   fill all 4096 slots unless `--hosted-max-active-users` is configured
///   (default 0, disabled), mirroring `delegate_app_registry` and
///   `permission_prompts`.
/// - **Tokenless (`user: None`) callers:** The `user: None` branch keeps the
///   256 cap for non-hosted nodes and is defensive on hosted nodes, where
///   tokenless client-API WebSocket upgrades are refused with HTTP 403.
/// - **Outbound egress:** Full-state fan-out shares one `Arc<SharedNotification>`
///   and caches the inner wire encoding once, bounding WASM work and state
///   cloning, but outbound bytes still scale with subscriber count when more
///   than 32 subscribers need updates (up to 4064 full-state sends per update),
///   and payloads above `CHUNK_THRESHOLD` (512 KiB) frame `StreamChunk`
///   envelopes per connection.
pub(crate) const MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT: usize = 4096;

/// Maximum total subscriptions a single client may hold across all contracts.
/// Prevents a single client from spreading thin across many contracts to exhaust resources.
///
/// This is a hard-coded network-wide constant, not a per-node config option, and that is
/// deliberate: a configurable cap would mean a dApp works on some peers and not others,
/// which is exactly the non-uniformity Freenet must avoid (every node must enforce the
/// same limit so client behavior is predictable network-wide). Do not make this
/// configurable — that has been proposed and explicitly rejected (Ian, 2026-08-22).
///
/// Raised from 50 to 500 (2026-08-22): 50 was hit almost immediately by apps that
/// subscribe to one contract per discoverable peer/user (e.g. Freebird's discovery
/// pattern), and the cap was trivially bypassable by opening a second websocket
/// connection (each connection mints a fresh `ClientId` with its own budget), so it
/// penalized well-behaved clients while stopping no determined abuser.
///
/// This constant does not bound per-subscription memory, so raising it is safe by the
/// same argument at any value: each subscription's notification channel
/// (`SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE`) is bounded by message COUNT, not bytes, and
/// is drained lossily (`try_send`, dropped when full) rather than growing unbounded.
/// Full-state fan-out messages share one `Arc<SharedNotification>` across recipients
/// (caching inner Flatbuffers and Native wire bytes lazily, so one stalled client on a
/// mixed-encoding node can pin up to ~3 copies per distinct queued update, while
/// aggregate memory across many subscribers stays bounded by distinct queued updates
/// rather than subscriber count). Delta notifications still carry a per-subscriber
/// payload. Thus the per-subscription worst case is governed by channel depth and
/// `MAX_STATE_SIZE` (see `wasm_runtime::state_store`), not by this constant.
///
/// Note: the tokio mpsc channel behind each subscription eagerly allocates its first
/// block (32 slots by default) at creation and allocates further blocks on demand — it
/// is not fully preallocated to capacity, but an idle subscription is not literally
/// zero-cost either. The order-of-magnitude conclusion (idle cost is negligible, on the
/// order of a few hundred bytes per subscription) still holds.
pub(crate) const MAX_SUBSCRIPTIONS_PER_CLIENT: usize = 500;

/// Buffer size for per-subscriber notification channels.
/// When full, notifications are dropped (lossy) rather than blocking the executor.
pub(crate) const SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE: usize = 64;

/// Maximum WASM `get_state_delta()` calls per notification fan-out.
/// Beyond this limit, remaining subscribers receive full state instead of a computed delta.
pub(crate) const MAX_DELTA_COMPUTATIONS_PER_FANOUT: usize = 32;

/// Subscriber count above which a warning is logged during notification fan-out.
/// This is below `MAX_SUBSCRIBERS_PER_CONTRACT` to provide early visibility into
/// contracts with high fan-out before they hit the hard cap.
pub(crate) const FANOUT_WARNING_THRESHOLD: usize = 50;

/// Subscriber count above which a warning is logged during notification fan-out
/// on a hosted node. Below `MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT` to provide
/// early visibility before hitting the hosted hard cap without warning at
/// ordinary hosted visitor counts.
pub(crate) const HOSTED_FANOUT_WARNING_THRESHOLD: usize = 1024;

/// Rate-limit subscriber cap refusal, high-fanout, and channel-full warning logs
/// so retries at capacity or frequent updates on a popular contract stay visible
/// without flooding logs. One limiter per reason (shared across contracts, matching
/// `delegate_app_registry`) so a common line does not hide a rare one.
pub(in crate::contract::executor) static CONTRACT_CAP_LOG: crate::util::log_limiter::LogLimiter =
    crate::util::log_limiter::LogLimiter::once_a_minute();
pub(in crate::contract::executor) static USER_CONTRACT_CAP_LOG:
    crate::util::log_limiter::LogLimiter = crate::util::log_limiter::LogLimiter::once_a_minute();
pub(in crate::contract::executor) static CLIENT_CAP_LOG: crate::util::log_limiter::LogLimiter =
    crate::util::log_limiter::LogLimiter::once_a_minute();
pub(in crate::contract::executor) static HIGH_FANOUT_LOG: crate::util::log_limiter::LogLimiter =
    crate::util::log_limiter::LogLimiter::once_a_minute();
pub(in crate::contract::executor) static CHANNEL_FULL_LOG: crate::util::log_limiter::LogLimiter =
    crate::util::log_limiter::LogLimiter::once_a_minute();

/// Maximum delegate creation chain depth (A creates B creates C...).
/// Prevents recursive fork-bomb attacks via delegate spawning.
pub(crate) const MAX_DELEGATE_CREATION_DEPTH: u32 = 4;

/// Maximum delegates a single delegate can create within one process() call.
pub(crate) const MAX_DELEGATE_CREATIONS_PER_CALL: u32 = 8;

/// Maximum total delegates that can be created via the create_delegate host function
/// across the lifetime of this node. Prevents unbounded memory growth in the
/// delegate store and secret store. Enforced via the per-node
/// `wasm_runtime::SharedDelegateCounter` the runtime carries.
pub(crate) const MAX_CREATED_DELEGATES_PER_NODE: usize = 1024;

pub(crate) type DelegateNotificationSender = mpsc::Sender<DelegateNotification>;
pub(crate) type DelegateNotificationReceiver = mpsc::Receiver<DelegateNotification>;

pub(crate) use init_tracker::{
    ContractInitTracker, InitCheckResult, MAX_CONCURRENT_INITIALIZATIONS,
    MAX_QUEUED_OPS_PER_CONTRACT, SLOW_INIT_THRESHOLD, STALE_INIT_THRESHOLD, now_nanos,
};
pub(crate) use runtime::RuntimePool;

/// Typed marker for queue-full errors so callers can downcast and
/// distinguish transient per-contract queue saturation from real
/// executor failures (OOG, traps, missing parameters, storage errors).
///
/// Constructed by `send_queue_full_response`; recognized by
/// `ExecutorError::is_contract_queue_full` (see that predicate for the
/// platform-resilience invariant it enforces). Issue #4251.
#[derive(Debug, Clone, Copy)]
pub struct ContractQueueFull;

impl std::fmt::Display for ContractQueueFull {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("contract queue full, try again later")
    }
}

impl std::error::Error for ContractQueueFull {}

/// Typed marker carried by an [`ExecutorError`] when a hosted-mode secret
/// export was rejected for exceeding the per-user export bound (too many
/// secrets, or too much total plaintext). Lets the hosted-export HTTP layer
/// downcast and return a 413 (Payload Too Large) instead of a generic 500.
///
/// Constructed by `Executor::export_user_secrets` from a
/// [`crate::wasm_runtime::secret_export::ExportError::TooLarge`]; recognized by
/// [`ExecutorError::is_export_too_large`]. The `Display` text is non-secret
/// (sizes only, no token / secret bytes), so it is safe to log/return. See
/// #4381 P5.
#[derive(Debug, Clone)]
pub struct ExportTooLarge {
    pub message: String,
}

impl std::fmt::Display for ExportTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ExportTooLarge {}

/// Typed marker carried by an [`ExecutorError`] when a hosted-mode export was
/// rejected because `MAX_CONCURRENT_EXPORTS` exports are already running
/// off-loop, or because it would take the last available pool executor. Lets
/// the hosted-export HTTP layer downcast and return a 503 (Service Unavailable,
/// "retry later") rather than a generic 500 — the export was not attempted and
/// is not queued. See #4531 / #4381 P5.
#[derive(Debug, Clone, Copy)]
pub struct ExportBusy;

impl std::fmt::Display for ExportBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no executor to spare for an export, try again later")
    }
}

impl std::error::Error for ExportBusy {}

/// Typed marker carried by an [`ExecutorError`] when a live secret import failed
/// on CLIENT-supplied input: a wrong decryption key, bad magic, a truncated or
/// unsupported bundle, an unknown KDF, a malformed entry, or a post-decrypt CBOR
/// parse failure. Lets the import HTTP layer downcast and return a 4xx (the
/// client uploaded the wrong bundle/key) instead of a generic 500. The `message`
/// is non-secret (it never echoes the key or any plaintext), so it is safe to
/// surface. See #4592.
#[derive(Debug, Clone)]
pub struct ImportBadBundle {
    pub message: String,
}

impl std::fmt::Display for ImportBadBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ImportBadBundle {}

/// Classify a [`crate::wasm_runtime::secret_export::ExportError`] from an import
/// as CLIENT-input (the uploaded bundle/key is wrong → 4xx) vs NODE-side (store
/// / IO / internal → 500).
///
/// Exhaustive match (no wildcard) so a future `ExportError` variant fails to
/// COMPILE here until it is explicitly classified — the catch-all would
/// otherwise silently misclassify a new variant (and trip
/// `clippy::wildcard_enum_match_arm`).
pub(crate) fn is_bad_bundle_input(e: &crate::wasm_runtime::secret_export::ExportError) -> bool {
    use crate::wasm_runtime::secret_export::ExportError;
    match e {
        // Client uploaded the wrong bundle or presented the wrong key.
        ExportError::AuthFailed
        | ExportError::BadMagic
        | ExportError::UnsupportedVersion(_)
        | ExportError::UnknownKdf(_)
        | ExportError::Truncated(_)
        | ExportError::BadEntryField { .. }
        | ExportError::CborDe(_) => true,
        // Node-side faults (or not reachable on the import path): a 500.
        ExportError::TooLarge { .. }
        | ExportError::Store(_)
        | ExportError::Runtime(_)
        | ExportError::CborSer(_)
        | ExportError::Argon2(_)
        | ExportError::EncryptFailed
        | ExportError::Io(_) => false,
    }
}

/// Typed marker carried by an [`ExecutorError`] when an upsert was invoked
/// in *deferrable* mode (see [`ContractExecutor::upsert_contract_state_deferrable`])
/// and discovered it needs to fetch related contracts from the network to
/// finish validation/merge.
///
/// Instead of awaiting that network GET inline — which would pin the serial
/// `contract_handling` loop for up to `RELATED_FETCH_TIMEOUT`, blocking every
/// queued event behind it (including local-store-hit GETs) — the executor
/// aborts the upsert cleanly (running the same init-tracker/contract-store
/// rollback the error paths use) and surfaces the missing related ids here.
/// The caller off-loads the GET to a background task and re-runs the upsert
/// once the states arrive. See issue #4391.
#[derive(Debug, Clone)]
pub struct DeferRelatedFetch {
    /// Related contract instance ids that are not held locally and must be
    /// fetched from the network before the upsert can complete.
    pub missing: Vec<ContractInstanceId>,
}

impl std::fmt::Display for DeferRelatedFetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "upsert needs {} related contract(s) fetched from the network",
            self.missing.len()
        )
    }
}

impl std::error::Error for DeferRelatedFetch {}

pub struct ExecutorError {
    inner: Either<Box<RequestError>, anyhow::Error>,
    fatal: bool,
    /// Typed provenance for a HOST-originated execution timeout (#4864 round-9).
    /// Set ONLY by [`ExecutorError::execution`] when it sees a
    /// `ContractExecError::{MaxComputeTimeExceeded, SchedulerOverloaded}` — the
    /// two variants the host's `classify_result` (wasm_runtime/contract.rs) alone
    /// constructs from a `WasmError`, NEVER a contract via its own return text.
    ///
    /// This is the security-critical fix: `is_wasm_timeout` / `is_scheduler_timeout`
    /// gate on THIS field, not on the `Update{cause}` substring. `update_exec_error`
    /// flattens the typed variant into a cause string ("… maximum allowed compute
    /// time …"), and a malicious `update_state`/`validate_state` can RETURN a
    /// rejection whose text contains that same phrase — which would otherwise be
    /// misclassified as a real host timeout and earn the contract-wide, trip-at-one
    /// Timeout quarantine, suppressing honest peers for up to 2h. The typed field
    /// is unforgeable through contract return text.
    host_timeout: Option<HostTimeoutClass>,
    /// Set ONLY by [`ExecutorError::execution`] from the typed
    /// `RuntimeInnerError::DelegateParamsMismatch`,
    /// `RuntimeInnerError::DelegateUnregisterNotLocal`,
    /// `RuntimeInnerError::DelegateUnregisterHosted` or
    /// `RuntimeInnerError::DelegateHostedRunWithoutUser`, so a delegate cannot
    /// set it through the text of its own error. See
    /// [`Self::is_params_mismatch`], [`Self::is_unregister_not_local`],
    /// [`Self::is_unregister_hosted`] and
    /// [`Self::is_hosted_run_without_user`].
    refusal: Option<DelegateRefusal>,
    /// Set ONLY by [`ExecutorError::execution`] from the typed
    /// `RuntimeInnerError::DelegateExecError(DelegateExecError::DelegateError(DelegateError::Deser(_)))`
    /// variant so guest `Other` error text cannot spoof it.
    delegate_deser: bool,
}

// `Display` remains untruncated for client-facing error propagation; `Debug`
// preserves structured `RequestError` variants and `ContractKey` code hashes
// while bounding cause strings and redacting `SecretsId` bytes.
impl std::fmt::Debug for ExecutorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use crate::util::bounded_debug::{DisplayPreview, RequestErrorSummary};
        let Self {
            inner,
            fatal,
            host_timeout,
            refusal,
            delegate_deser,
        } = self;
        let mut ds = f.debug_struct("ExecutorError");
        match inner {
            Either::Left(req_err) => {
                ds.field("inner", &RequestErrorSummary(req_err.as_ref()));
            }
            Either::Right(other) => {
                ds.field("inner", &DisplayPreview(&format_args!("{other:#}")));
            }
        }
        ds.field("fatal", fatal)
            .field("host_timeout", host_timeout)
            .field("refusal", refusal)
            .field("delegate_deser", delegate_deser)
            .finish()
    }
}

/// A delegate request the node refused because of the request itself, before
/// running or changing anything. See [`ExecutorError::refusal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DelegateRefusal {
    /// The request's params do not derive the delegate key.
    ParamsMismatch,
    /// An `UnregisterDelegate` from a connection that is not local.
    UnregisterNotLocal,
    /// An `UnregisterDelegate` from a client of a node in hosted mode that
    /// presented no user token.
    UnregisterHosted,
    /// An `ApplicationMessages` run with no user on a node in hosted mode.
    HostedRunWithoutUser,
}

/// Provenance class for a host-originated execution timeout (#4864 round-9). See
/// [`ExecutorError::host_timeout`]. Constructed only on the `classify_result` →
/// `ContractExecError` → `ExecutorError::execution` path, so a contract cannot
/// forge either class by returning text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostTimeoutClass {
    /// The guest RAN and exceeded its compute deadline (`WasmError::Timeout` →
    /// `ContractExecError::MaxComputeTimeExceeded`). A real, contract-intrinsic
    /// timeout — earns the Timeout-class merge-failure backoff.
    ComputeExceeded,
    /// The guest NEVER ran — it sat queued on a saturated blocking pool past the
    /// deadline (`WasmError::SchedulerOverloaded`). Transient load, not a contract
    /// fault — EXCLUDED from the backoff.
    SchedulerOverloaded,
}

enum InnerOpError {
    /// UPDATE / re-PUT merge: a contract-exec failure surfaces as
    /// `StdContractError::Update{cause}` (so `is_contract_exec_rejection` matches
    /// and the client sees an UpdateResponse-shaped error).
    Upsert(ContractKey),
    /// Fresh PUT (#4864 round-9 item 4): a contract-exec failure surfaces as
    /// `StdContractError::Put{cause}` so a fresh PUT's validation error keeps
    /// PutResponse semantics instead of masquerading as an UPDATE error.
    Put(ContractKey),
    Delegate(DelegateKey),
}

/// Which op a shared validation helper is running for (#4864 round-9 item 4), so
/// it can classify a `validate_state` exec failure as the RIGHT client error:
/// `Update` for the UPDATE / re-PUT callers (keeps the merge-backoff
/// classification), `Put` for the fresh-PUT `verify_and_store_contract` path.
#[derive(Clone, Copy)]
pub(crate) enum ValidationOpKind {
    Update,
    Put,
}

impl ValidationOpKind {
    fn op_for(self, key: ContractKey) -> InnerOpError {
        match self {
            ValidationOpKind::Update => InnerOpError::Upsert(key),
            ValidationOpKind::Put => InnerOpError::Put(key),
        }
    }
}

impl std::error::Error for ExecutorError {}

impl ExecutorError {
    pub fn other(error: impl Into<anyhow::Error>) -> Self {
        Self {
            inner: Either::Right(error.into()),
            fatal: false,
            host_timeout: None,
            refusal: None,
            delegate_deser: false,
        }
    }

    /// Call this when an unreachable path is reached but need to avoid panics.
    fn internal_error() -> Self {
        Self {
            inner: Either::Right(anyhow::anyhow!("internal error")),
            fatal: false,
            host_timeout: None,
            refusal: None,
            delegate_deser: false,
        }
    }

    pub(crate) fn request(error: impl Into<RequestError>) -> Self {
        Self {
            inner: Either::Left(Box::new(error.into())),
            fatal: false,
            host_timeout: None,
            refusal: None,
            delegate_deser: false,
        }
    }

    fn execution(
        outer_error: crate::wasm_runtime::ContractError,
        op: Option<InnerOpError>,
    ) -> Self {
        use crate::wasm_runtime::{ContractExecError, RuntimeInnerError};
        // TYPED PROVENANCE (#4864 round-9): capture the host timeout class from
        // the TYPED `ContractExecError` variant BEFORE `update_exec_error` flattens
        // it into a contract-forgeable string cause. These two variants originate
        // ONLY from the host `classify_result` (wasm_runtime/contract.rs), so a
        // contract cannot set this field by returning text. Op-INDEPENDENT: a
        // timeout is a host timeout whether or not the op maps it to `Update`.
        // `matches!` (not a wildcard `match`) so a new ContractExecError variant
        // stays a compile-clean "not a host timeout" without a catch-all arm.
        let host_timeout = if matches!(
            outer_error.deref(),
            RuntimeInnerError::ContractExecError(ContractExecError::MaxComputeTimeExceeded)
        ) {
            Some(HostTimeoutClass::ComputeExceeded)
        } else if matches!(
            outer_error.deref(),
            RuntimeInnerError::ContractExecError(ContractExecError::SchedulerOverloaded)
        ) {
            Some(HostTimeoutClass::SchedulerOverloaded)
        } else {
            None
        };
        #[allow(clippy::wildcard_enum_match_arm)] // every other error is not a refusal
        let refusal = match outer_error.deref() {
            RuntimeInnerError::DelegateParamsMismatch(_) => Some(DelegateRefusal::ParamsMismatch),
            RuntimeInnerError::DelegateUnregisterNotLocal(_) => {
                Some(DelegateRefusal::UnregisterNotLocal)
            }
            RuntimeInnerError::DelegateUnregisterHosted(_) => {
                Some(DelegateRefusal::UnregisterHosted)
            }
            RuntimeInnerError::DelegateHostedRunWithoutUser(_) => {
                Some(DelegateRefusal::HostedRunWithoutUser)
            }
            _ => None,
        };
        let delegate_deser = matches!(
            outer_error.deref(),
            RuntimeInnerError::DelegateExecError(
                crate::wasm_runtime::DelegateExecError::DelegateError(
                    freenet_stdlib::prelude::DelegateError::Deser(_)
                )
            )
        );
        let mut err = Self::execution_classified(outer_error, op);
        err.host_timeout = host_timeout;
        err.refusal = refusal;
        err.delegate_deser = delegate_deser;
        err
    }

    /// The op-based routing half of [`ExecutorError::execution`] (produces the
    /// `Update{cause}` request error / delegate error / `other`). The typed
    /// `host_timeout` provenance is stamped by the `execution` wrapper above; keep
    /// them separate so the string cause never becomes the timeout signal.
    fn execution_classified(
        outer_error: crate::wasm_runtime::ContractError,
        op: Option<InnerOpError>,
    ) -> Self {
        use crate::wasm_runtime::RuntimeInnerError;
        let error = outer_error.deref();

        if let RuntimeInnerError::ContractExecError(e) = error {
            match &op {
                Some(InnerOpError::Upsert(key)) => {
                    return ExecutorError::request(StdContractError::update_exec_error(*key, e));
                }
                // #4864 round-9 item 4: fresh PUT → Put{cause}, same
                // "execution error:" prefix as update_exec_error so log-severity /
                // is_wasm_timeout provenance behave identically, but a Put variant
                // for PutResponse semantics (is_contract_exec_rejection matches only
                // Update, so a fresh-PUT exec failure correctly does NOT look like
                // an UPDATE-side auto-fetchable rejection).
                Some(InnerOpError::Put(key)) => {
                    return ExecutorError::request(StdContractError::Put {
                        key: *key,
                        cause: format!("execution error: {e}").into(),
                    });
                }
                _ => {}
            }
        }

        if let RuntimeInnerError::DelegateNotFound(key) = error {
            return ExecutorError::request(StdDelegateError::Missing(key.clone()));
        }

        // An existing stdlib variant on purpose: adding one to the protocol
        // enum would break clients built against older stdlib releases.
        if let RuntimeInnerError::DelegateParamsMismatch(_)
        | RuntimeInnerError::DelegateUnregisterNotLocal(_)
        | RuntimeInnerError::DelegateUnregisterHosted(_)
        | RuntimeInnerError::DelegateHostedRunWithoutUser(_) = error
        {
            return ExecutorError::request(StdDelegateError::ExecutionError(
                // The runtime error's own text, the single source of the message.
                format!("{error}").into(),
            ));
        }

        if let RuntimeInnerError::DelegateExecError(e) = error {
            return ExecutorError::request(StdDelegateError::ExecutionError(format!("{e}").into()));
        }

        if let (
            RuntimeInnerError::SecretStoreError(
                crate::wasm_runtime::SecretStoreError::MissingSecret(secret),
            ),
            Some(InnerOpError::Delegate(key)),
        ) = (error, &op)
        {
            return ExecutorError::request(StdDelegateError::MissingSecret {
                key: key.clone(),
                secret: secret.clone(),
            });
        }

        if let RuntimeInnerError::WasmError(e) = error {
            match op {
                Some(InnerOpError::Upsert(key)) => {
                    return ExecutorError::request(StdContractError::update_exec_error(key, e));
                }
                // #4864 round-9 item 4: fresh PUT → Put{cause} (see the
                // ContractExecError branch above for rationale).
                Some(InnerOpError::Put(key)) => {
                    return ExecutorError::request(StdContractError::Put {
                        key,
                        cause: format!("execution error: {e}").into(),
                    });
                }
                _ => return ExecutorError::other(anyhow::anyhow!("execution error: {e}")),
            }
        }

        ExecutorError::other(outer_error)
    }

    pub fn is_request(&self) -> bool {
        matches!(self.inner, Either::Left(_))
    }

    /// Returns true if this error indicates the contract's WASM merge function
    /// ran and rejected the update (e.g., stale version). This means the contract
    /// code IS present locally, so no auto-fetch is needed.
    ///
    /// This is BROADER than `is_invalid_update_rejection`: it ALSO returns true
    /// for runtime failures like out-of-gas, max-compute-time, traps, etc.,
    /// because those still mean the contract code is present : only the
    /// execution itself failed. Use this for auto-fetch decisions, NOT for log
    /// severity (a contract that runs out of gas is a real bug operators must
    /// see at ERROR level : see `is_invalid_update_rejection` for the
    /// log-severity discriminator).
    ///
    /// Only matches errors created via `StdContractError::update_exec_error()`
    /// (cause starts with "execution error:"), NOT other `Update` variants like
    /// "missing contract parameters" where auto-fetch IS appropriate.
    pub fn is_contract_exec_rejection(&self) -> bool {
        match &self.inner {
            Either::Left(req_err) => matches!(
                req_err.as_ref(),
                RequestError::ContractError(StdContractError::Update { cause, .. })
                    if cause.starts_with("execution error")
            ),
            Either::Right(_) => false,
        }
    }

    /// Narrow discriminator for the specific failure that the
    /// originator-side UPDATE auto-fetch heals: contract code/params
    /// are not present in the local `state_store`, so
    /// `update_contract` cannot run the merge.
    ///
    /// Distinct from `is_contract_exec_rejection` (which negates a
    /// broader set including other contract-side validation errors
    /// like `Deser`/`InvalidState`/`InvalidDelta`/`Other`/`DoublePut`/
    /// `InvalidArrayLength` and storage errors). Auto-fetching on
    /// those broader failures is wasted work — the contract IS
    /// present, the input is bad. Use this narrow predicate at
    /// originator UPDATE call sites so a malformed delta or a disk
    /// error never triggers auto-fetch storms.
    ///
    /// Discriminator: stdlib's `ContractError::Update` OR `ContractError::Put`
    /// with a cause containing the literal "missing contract parameters"
    /// string. BOTH variants must be matched (issue #3279):
    ///
    /// - The delta / update-only path
    ///   (`executor/runtime/contract_ops.rs`) raises the `Update` variant.
    /// - The full-state upsert path
    ///   (`executor/runtime/executor_impl.rs::upsert_contract_state`) raises
    ///   the `Put` variant when `state_store.get_params` returns `None`.
    ///
    /// A cross-node **full-state (non-delta)** UPDATE takes the upsert path,
    /// so it surfaces as `Put`. Matching only `Update` (the pre-#3279
    /// behavior) silently misclassified that case: the auto-fetch recovery
    /// gated on this predicate (the originator self-heal and the no-remote
    /// hosting-divergence branch in `update/op_ctx_task.rs`) never fired, so
    /// a subscriber that received a full-state broadcast without local params
    /// stayed permanently stuck on "missing contract parameters" — exactly
    /// the #3279 regression. Any other cause string on either variant returns
    /// false.
    pub fn is_missing_contract_parameters(&self) -> bool {
        match &self.inner {
            Either::Left(req_err) => matches!(
                req_err.as_ref(),
                RequestError::ContractError(
                    StdContractError::Update { cause, .. } | StdContractError::Put { cause, .. },
                ) if cause.contains("missing contract parameters")
            ),
            Either::Right(_) => false,
        }
    }

    /// Returns true ONLY when the contract WASM merge function ran to completion
    /// and returned a typed `InvalidUpdate` / `InvalidUpdateWithInfo` rejection
    /// (e.g., "New state version N must be higher than current version N"). This
    /// is the precise case that production gateways hit on every re-broadcast
    /// missed by the dedup cache (issue #3914) and the only case where ERROR-
    /// level logging is operationally noise.
    ///
    /// Excluded by design (these remain real failures and keep their ERROR/WARN
    /// log levels):
    /// - Out-of-gas / max-compute-time-exceeded
    /// - WASM traps (stack overflow, division by zero, etc.)
    /// - Compilation errors, instantiation errors, internal runtime errors
    /// - Other contract-side `ContractError` variants (`Deser`, `InvalidState`,
    ///   `InvalidDelta`, `Other`, `DoublePut`, `InvalidArrayLength`, etc.)
    ///
    /// Discriminator: stdlib's `ContractError::InvalidUpdate{,WithInfo}` Display
    /// impls produce strings beginning with "invalid contract update", which
    /// `update_exec_error` then prefixes with "execution error: ". Any other
    /// flavor of execution error has a different prefix and falls through.
    pub fn is_invalid_update_rejection(&self) -> bool {
        match &self.inner {
            Either::Left(req_err) => matches!(
                req_err.as_ref(),
                RequestError::ContractError(StdContractError::Update { cause, .. })
                    if cause.starts_with("execution error: invalid contract update")
            ),
            Either::Right(_) => false,
        }
    }

    /// Returns true ONLY when the contract's WASM merge/validate ran and exceeded
    /// the execution time limit — the #4861 poison-contract case where every apply
    /// runs past `max_execution_seconds`. Both the wall-clock timeout and the
    /// epoch-deadline interrupt (#4861) converge on `WasmError::Timeout` →
    /// `ContractExecError::MaxComputeTimeExceeded` in the host `classify_result`.
    ///
    /// Used by the per-contract merge-failure backoff (#4861) to select the
    /// longer *Timeout*-class cooldown: a runaway merge is far more expensive to
    /// re-attempt than a cheap `InvalidUpdate` rejection, so a contract that
    /// times out is quarantined harder (contract-wide, trip-at-ONE) than one that
    /// merely rejects a stale delta.
    ///
    /// TYPED PROVENANCE (#4864 round-9): gated on the unforgeable
    /// [`ExecutorError::host_timeout`] field, NOT on the `Update{cause}` substring.
    /// The earlier substring form (`cause.contains("maximum allowed compute time")`)
    /// was contract-controllable: a malicious `update_state`/`validate_state` can
    /// RETURN a rejection whose text contains that phrase, and `update_exec_error`
    /// embeds it into the same cause — so the substring form would have let a
    /// contract forge the harsh Timeout-class quarantine and suppress honest peers
    /// for up to 2h. The typed field is set only by the host classification path.
    /// Op-independent (a timeout is a host timeout even when the op leaves it on
    /// the `other`/`Either::Right` path); `is_contract_exec_rejection` still keys
    /// off the `Update{cause}` string for the (harmless-if-forged) auto-fetch gate.
    pub fn is_wasm_timeout(&self) -> bool {
        self.host_timeout == Some(HostTimeoutClass::ComputeExceeded)
    }

    /// Returns true ONLY when the contract's WASM merge/validate call never ran
    /// because it sat QUEUED on a saturated blocking pool past the wall-clock
    /// deadline — the #4864 round-6 scheduler-overload case, where the guest
    /// never entered execution (distinct from a runaway guest that DID run and
    /// blew the deadline, which is `is_wasm_timeout`). The engine classifies it as
    /// `WasmError::SchedulerOverloaded` → `ContractExecError::SchedulerOverloaded`
    /// in the host `classify_result`.
    ///
    /// Used by the per-contract merge-failure backoff record site to EXCLUDE a
    /// scheduler timeout (exactly like `is_contract_queue_full`): the guest never
    /// executed, so the failure is transient load, not a contract fault, and
    /// quarantining the contract for a delta it never applied would be wrong.
    /// Deliberately DISJOINT from `is_wasm_timeout`.
    ///
    /// TYPED PROVENANCE (#4864 round-9): like `is_wasm_timeout`, gated on the
    /// unforgeable [`ExecutorError::host_timeout`] field rather than the
    /// contract-controllable cause substring, so a contract cannot forge the
    /// scheduler class either.
    pub fn is_scheduler_timeout(&self) -> bool {
        self.host_timeout == Some(HostTimeoutClass::SchedulerOverloaded)
    }

    /// Returns true if this error is the typed `ContractQueueFull` marker.
    ///
    /// Produced by:
    /// - `send_queue_full_response` (per-contract fair queue at capacity),
    /// - the `InitCheckResult::QueueFull` arm in `executor/runtime.rs` (per-contract
    ///   initialization queue at capacity).
    ///
    /// **Platform-resilience invariant**: queue-full is transient
    /// backpressure, not a contract-level fault, missing-contract condition,
    /// or WASM failure. Callers in paths that have amplification side effects
    /// (today: UPDATE relay's `try_auto_fetch_contract` and `ResyncRequest`)
    /// MUST gate those branches on this predicate so a saturated contract
    /// doesn't induce a network-wide storm. Paths without amplification
    /// (today: PUT, GET, SUBSCRIBE) only need to gate **ERROR-level logging**
    /// off this predicate, since on a hot contract the volume otherwise drowns
    /// real failures. See issue #4251.
    pub fn is_contract_queue_full(&self) -> bool {
        match &self.inner {
            Either::Left(_) => false,
            Either::Right(err) => err.downcast_ref::<ContractQueueFull>().is_some(),
        }
    }

    /// Returns true if this error is the typed `MissingRelated` request error:
    /// related contract state the operation needs is not available here.
    pub fn is_missing_related(&self) -> bool {
        matches!(
            &self.inner,
            Either::Left(req)
                if matches!(
                    req.as_ref(),
                    RequestError::ContractError(StdContractError::MissingRelated { .. })
                )
        )
    }

    /// The id named by a typed `MissingRelated` request error, if this is one.
    pub(crate) fn missing_related_id(&self) -> Option<ContractInstanceId> {
        let Either::Left(req) = &self.inner else {
            return None;
        };
        if let RequestError::ContractError(StdContractError::MissingRelated { key }) = req.as_ref()
        {
            Some(*key)
        } else {
            None
        }
    }

    /// Returns true if this error is the typed [`ExportTooLarge`] marker (a
    /// hosted-mode export rejected for exceeding the per-user export bound).
    /// The hosted-export HTTP handler gates a 413 response on this. See #4381 P5.
    pub fn is_export_too_large(&self) -> bool {
        match &self.inner {
            Either::Left(_) => false,
            Either::Right(err) => err.downcast_ref::<ExportTooLarge>().is_some(),
        }
    }

    /// Returns true if this error is the typed [`ExportBusy`] marker (a
    /// hosted-mode export rejected because the node is at its concurrent-export
    /// cap or has no executor to spare). The hosted-export HTTP handler gates a 503 response on this so the
    /// caller can distinguish "retry later" from a real failure. See #4531 P5.
    pub fn is_export_busy(&self) -> bool {
        match &self.inner {
            Either::Left(_) => false,
            Either::Right(err) => err.downcast_ref::<ExportBusy>().is_some(),
        }
    }

    /// Returns true if this error is the typed [`ImportBadBundle`] marker (a live
    /// import rejected because the client-supplied bundle/key was wrong: wrong
    /// key, bad magic, truncated/unsupported bundle, or a malformed entry). The
    /// import HTTP handler gates a 4xx on this — a client-input fault, NOT a node
    /// fault, so it must not read as a 500. See #4592.
    pub fn is_import_bad_bundle(&self) -> bool {
        match &self.inner {
            Either::Left(_) => false,
            Either::Right(err) => err.downcast_ref::<ImportBadBundle>().is_some(),
        }
    }

    /// Construct a `MissingRelated` request error for `id`. Used by the
    /// off-loop related-fetch path (#4391) to surface a fetch failure to the
    /// client with the same error shape the inline path produces.
    pub(crate) fn missing_related(id: ContractInstanceId) -> Self {
        Self::request(StdContractError::MissingRelated { key: id })
    }

    /// Construct the typed [`DeferRelatedFetch`] signal. Only produced by the
    /// deferrable-upsert path when the missing related contracts must be
    /// fetched from the network. See `DeferRelatedFetch`.
    pub(crate) fn defer_related_fetch(missing: Vec<ContractInstanceId>) -> Self {
        Self {
            inner: Either::Right(anyhow::Error::new(DeferRelatedFetch { missing })),
            fatal: false,
            host_timeout: None,
            refusal: None,
            delegate_deser: false,
        }
    }

    /// If this error is the typed [`DeferRelatedFetch`] signal, return the
    /// missing related contract ids; otherwise `None`. Consuming the error so
    /// the caller can re-run the upsert with the fetched states.
    pub(crate) fn into_defer_related_fetch(self) -> Result<Vec<ContractInstanceId>, Self> {
        match self.inner {
            Either::Right(err) => match err.downcast::<DeferRelatedFetch>() {
                Ok(defer) => Ok(defer.missing),
                Err(err) => Err(Self {
                    inner: Either::Right(err),
                    fatal: self.fatal,
                    host_timeout: self.host_timeout,
                    refusal: self.refusal,
                    delegate_deser: self.delegate_deser,
                }),
            },
            inner @ Either::Left(_) => Err(Self {
                inner,
                fatal: self.fatal,
                host_timeout: self.host_timeout,
                refusal: self.refusal,
                delegate_deser: self.delegate_deser,
            }),
        }
    }

    pub fn is_fatal(&self) -> bool {
        self.fatal
    }

    /// Returns true if the error is due to a missing delegate (not found in store).
    /// This is expected during legacy migration probes and should be logged at
    /// warn level rather than error.
    ///
    /// It also decides what the CLIENT sees (#5727): the executor loop returns it
    /// as a failure, and `client_events::typed_delegate_client_error` keeps it
    /// as the typed `DelegateError::Missing` rather than an `OperationError`
    /// string, which in turn lets the websocket `DelegateRateLimiter` back off
    /// repeated requests for the same missing key.
    pub fn is_missing_delegate(&self) -> bool {
        matches!(
            &self.inner,
            Either::Left(err) if matches!(
                err.as_ref(),
                RequestError::DelegateError(StdDelegateError::Missing(_))
            )
        )
    }

    /// Whether this is the refusal of a delegate run whose parameters do not
    /// derive its key (see `Runtime::prepare_delegate_call`). Read from a
    /// typed flag, not from the message, which a delegate's own error text
    /// could reproduce.
    pub(crate) fn is_params_mismatch(&self) -> bool {
        self.refusal == Some(DelegateRefusal::ParamsMismatch)
    }

    /// Whether this is the refusal of an `UnregisterDelegate` sent over a
    /// connection that is not local. Read from a typed flag, not from the
    /// message.
    pub(crate) fn is_unregister_not_local(&self) -> bool {
        self.refusal == Some(DelegateRefusal::UnregisterNotLocal)
    }

    /// Whether this is the refusal of an `UnregisterDelegate` sent by a client
    /// of a node running in hosted mode without a user token. Read from a
    /// typed flag, not from the message.
    pub(crate) fn is_unregister_hosted(&self) -> bool {
        self.refusal == Some(DelegateRefusal::UnregisterHosted)
    }

    /// Whether this is the refusal of a delegate run with no user on a node in
    /// hosted mode. Read from a typed flag, not from the message.
    pub(crate) fn is_hosted_run_without_user(&self) -> bool {
        self.refusal == Some(DelegateRefusal::HostedRunWithoutUser)
    }

    /// Whether the node refused this delegate request because of the request
    /// itself, before running or changing anything: any refusal above.
    pub(crate) fn is_delegate_refusal(&self) -> bool {
        self.refusal.is_some()
    }

    /// Whether the delegate returned `DelegateError::Deser` (typed guest
    /// deserialization failure). Stamped from the typed `RuntimeInnerError`
    /// variant so guest `Other` error text cannot spoof it.
    pub(crate) fn is_delegate_deser(&self) -> bool {
        self.delegate_deser
    }

    pub fn unwrap_request(self) -> RequestError {
        match self.inner {
            Either::Left(err) => *err,
            Either::Right(_) => unreachable!("called unwrap_request on a non-request error"),
        }
    }

    /// Test-only faithful constructor for a HOST compute-time timeout (#4864
    /// round-9): mirrors the production path
    /// (`classify_result` → `ContractExecError::MaxComputeTimeExceeded` →
    /// `execution`), so the typed `host_timeout` provenance is set exactly as in
    /// production. Lets tests in OTHER modules build a real timeout that
    /// `is_wasm_timeout()` recognizes — a plain `update_exec_error(..)` string
    /// does NOT (that is precisely the contract-forge case the typing rejects).
    #[cfg(test)]
    pub(crate) fn test_host_compute_timeout(key: ContractKey) -> Self {
        use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
        let ce: ContractError =
            RuntimeInnerError::ContractExecError(ContractExecError::MaxComputeTimeExceeded).into();
        Self::execution(ce, Some(InnerOpError::Upsert(key)))
    }

    /// Test-only faithful constructor for the refusal of a delegate run whose
    /// params do not derive its key, built the way the executor builds it.
    #[cfg(test)]
    pub(crate) fn test_params_mismatch(key: DelegateKey) -> Self {
        use crate::wasm_runtime::{ContractError, RuntimeInnerError};
        let ce: ContractError = RuntimeInnerError::DelegateParamsMismatch(key.clone()).into();
        Self::execution(ce, Some(InnerOpError::Delegate(key)))
    }

    /// The refusal of a non-local `UnregisterDelegate`, built the way the
    /// executor builds it.
    pub(crate) fn unregister_not_local(key: DelegateKey) -> Self {
        use crate::wasm_runtime::{ContractError, RuntimeInnerError};
        let ce: ContractError = RuntimeInnerError::DelegateUnregisterNotLocal(key.clone()).into();
        Self::execution(ce, Some(InnerOpError::Delegate(key)))
    }

    /// The refusal of an `UnregisterDelegate` from a client of a hosted node,
    /// built the way the executor builds it.
    pub(crate) fn unregister_hosted(key: DelegateKey) -> Self {
        use crate::wasm_runtime::{ContractError, RuntimeInnerError};
        let ce: ContractError = RuntimeInnerError::DelegateUnregisterHosted(key.clone()).into();
        Self::execution(ce, Some(InnerOpError::Delegate(key)))
    }

    /// The refusal of a delegate run with no user on a hosted node, built the
    /// way the executor builds it.
    pub(crate) fn hosted_run_without_user(key: DelegateKey) -> Self {
        use crate::wasm_runtime::{ContractError, RuntimeInnerError};
        let ce: ContractError = RuntimeInnerError::DelegateHostedRunWithoutUser(key.clone()).into();
        Self::execution(ce, Some(InnerOpError::Delegate(key)))
    }

    /// Test-only faithful constructor for a HOST scheduler-overload timeout
    /// (#4864 round-9). See [`ExecutorError::test_host_compute_timeout`].
    #[cfg(test)]
    pub(crate) fn test_host_scheduler_timeout(key: ContractKey) -> Self {
        use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
        let ce: ContractError =
            RuntimeInnerError::ContractExecError(ContractExecError::SchedulerOverloaded).into();
        Self::execution(ce, Some(InnerOpError::Upsert(key)))
    }
}

impl From<RequestError> for ExecutorError {
    fn from(value: RequestError) -> Self {
        Self {
            inner: Either::Left(Box::new(value)),
            fatal: false,
            host_timeout: None,
            refusal: None,
            delegate_deser: false,
        }
    }
}

impl Display for ExecutorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.inner {
            Either::Left(l) => write!(f, "{}", **l),
            Either::Right(r) => write!(f, "{}", &**r),
        }
    }
}

impl From<Box<RequestError>> for ExecutorError {
    fn from(value: Box<RequestError>) -> Self {
        Self {
            inner: Either::Left(value),
            fatal: false,
            host_timeout: None,
            refusal: None,
            delegate_deser: false,
        }
    }
}

type Response = Result<HostResponse, ExecutorError>;

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationMode {
    /// Run the node in local-only mode. Useful for development purposes.
    Local,
    /// Standard operation mode.
    Network,
}

impl Display for OperationMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OperationMode::Local => write!(f, "local"),
            OperationMode::Network => write!(f, "network"),
        }
    }
}

// Executor auto-subscribe calls `subscribe::run_executor_subscribe`
// directly; UPDATEs flow through `start_client_update`.

/// Empty stream used to fill the executor-transaction slot in
/// `priority_select::PrioritySelectStream`. Never yields.
pub(crate) struct ExecutorTransactionStream;

impl futures::Stream for ExecutorTransactionStream {
    type Item = crate::message::Transaction;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Pending
    }
}

#[derive(Debug)]
pub(crate) enum UpsertResult {
    /// The incoming state was identical to the current state (same hash).
    NoChange,
    /// The incoming state won the CRDT merge and is now stored.
    Updated(WrappedState),
    /// The current state won the CRDT merge - incoming was rejected.
    /// Contains the winning current state which should be propagated.
    CurrentWon(WrappedState),
}

/// Controls whether a committed upsert emits the network `BroadcastStateChange`
/// fan-out leg (leg 4 of `finalize_state_commit`). Local fan-out legs
/// (telemetry, WebSocket clients, subscribed delegates) always run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum UpsertBroadcastPolicy {
    /// Always emit `BroadcastStateChange` when state is stored or updated.
    #[default]
    Always,
    /// Suppress `BroadcastStateChange` only on a fresh initial install
    /// (`is_new_contract`) whose committed state is byte-identical to the
    /// incoming full state AND for which `!ring.contract_in_use(&key)` at
    /// commit time (e.g. cold `PutOrigin::GetCacheWrite`, where the network
    /// already holds that state and no local client or downstream peer is
    /// subscribed to this node for the contract). Overwrites, CRDT merges,
    /// corrupted-state recoveries, and installs for already-subscribed
    /// contracts always broadcast so downstream subscribers do not stay stuck.
    SuppressFreshInstall,
}

/// Outcome of a *deferrable* upsert (see
/// [`ContractExecutor::upsert_contract_state_deferrable`]).
///
/// A normal upsert either completes (`Completed`) or, when it needs related
/// contracts that aren't held locally, signals that the network fetch should
/// be off-loaded from the serial event loop (`DeferRelated`) instead of being
/// awaited inline. See issue #4391 for why the inline wait is harmful.
#[derive(Debug)]
pub(crate) enum UpsertOutcome {
    /// The upsert ran to completion (all related contracts were resolvable
    /// locally, or none were needed). Carries the same result a plain
    /// `upsert_contract_state` would return.
    Completed(UpsertResult),
    /// The upsert needs these related contracts fetched from the network
    /// before it can finish. No state was committed and any in-progress
    /// initialization was rolled back; the caller must fetch the listed
    /// contracts off-loop and re-run the upsert with them supplied.
    DeferRelated(Vec<ContractInstanceId>),
}

pub(crate) trait ContractExecutor: Send + 'static {
    /// Resident memory profile of the node owning this executor. Production
    /// `RuntimePool` returns `self.config.memory_profile()`; test/mock
    /// executors default to `Server`.
    fn memory_profile(&self) -> crate::config::MemoryProfile {
        crate::config::MemoryProfile::Server
    }

    /// Look up the full ContractKey from a ContractInstanceId.
    /// Returns None if the contract is not known to this node.
    fn lookup_key(&self, instance_id: &ContractInstanceId) -> Option<ContractKey>;

    /// Look up verified WASM bytes directly by `CodeHash` across any stored
    /// contract instance (#5707).
    fn fetch_code_by_hash(
        &self,
        _code_hash: &CodeHash,
    ) -> Option<std::sync::Arc<ContractCode<'static>>> {
        None
    }

    fn fetch_contract(
        &mut self,
        key: ContractKey,
        return_contract_code: bool,
    ) -> impl Future<
        Output = Result<(Option<WrappedState>, Option<ContractContainer>), ExecutorError>,
    > + Send;

    /// Upsert contract state.
    ///
    /// # Arguments
    /// * `key` - The contract key
    /// * `update` - Either a full state or a delta to apply
    /// * `related_contracts` - Related contracts needed for validation
    /// * `code` - Optional contract code (for PUT operations)
    fn upsert_contract_state(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
    ) -> impl Future<Output = Result<UpsertResult, ExecutorError>> + Send;

    /// Like [`upsert_contract_state`](Self::upsert_contract_state), with an explicit
    /// [`UpsertBroadcastPolicy`] controlling leg 4 (`BroadcastStateChange`) of
    /// `finalize_state_commit`. Local fan-out legs (telemetry, WebSocket clients,
    /// subscribed delegates) always run.
    ///
    /// Required (no default body) so no `ContractExecutor` implementation can
    /// silently drop `broadcast_policy`.
    fn upsert_contract_state_with_policy(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
        broadcast_policy: UpsertBroadcastPolicy,
    ) -> impl Future<Output = Result<UpsertResult, ExecutorError>> + Send;

    /// Like [`upsert_contract_state`](Self::upsert_contract_state), but when the
    /// upsert needs related contracts that are not held locally, it does NOT
    /// await the network GET inline. Instead it rolls back any partial work and
    /// returns [`UpsertOutcome::DeferRelated`] with the missing ids so the
    /// caller can off-load the fetch from the serial event loop and re-run the
    /// upsert once the states are available.
    ///
    /// The default implementation never defers — it simply forwards to
    /// `upsert_contract_state` and wraps the result in
    /// [`UpsertOutcome::Completed`]. Only executors that perform network
    /// related-contract fetches (the production `RuntimePool` / `Executor<Runtime>`
    /// and the `MockWasmRuntime` test executor) override it to defer. Local-only
    /// and mock executors keep their existing inline behavior. See issue #4391.
    fn upsert_contract_state_deferrable(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
    ) -> impl Future<Output = Result<UpsertOutcome, ExecutorError>> + Send {
        async move {
            self.upsert_contract_state(key, update, related_contracts, code)
                .await
                .map(UpsertOutcome::Completed)
        }
    }

    /// Like [`upsert_contract_state_deferrable`](Self::upsert_contract_state_deferrable),
    /// with an explicit [`UpsertBroadcastPolicy`] controlling leg 4
    /// (`BroadcastStateChange`) of `finalize_state_commit`.
    fn upsert_contract_state_deferrable_with_policy(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
        broadcast_policy: UpsertBroadcastPolicy,
    ) -> impl Future<Output = Result<UpsertOutcome, ExecutorError>> + Send {
        async move {
            self.upsert_contract_state_with_policy(
                key,
                update,
                related_contracts,
                code,
                broadcast_policy,
            )
            .await
            .map(UpsertOutcome::Completed)
        }
    }

    fn register_contract_notifier(
        &mut self,
        key: ContractInstanceId,
        cli_id: ClientId,
        notification_ch: tokio::sync::mpsc::Sender<crate::client_events::HostNotification>,
        summary: Option<StateSummary<'_>>,
        user: Option<crate::wasm_runtime::UserId>,
    ) -> Result<(), Box<RequestError>>;

    /// Execute a delegate request.
    ///
    /// `origin_contract` carries the WebApp attestation when a contract-backed
    /// web app dispatches a request to a delegate.
    ///
    /// `caller_delegate` carries the runtime-attested identity of a calling
    /// delegate when one delegate sends a message to another via
    /// [`OutboundDelegateMsg::SendDelegateMessage`]. When `Some`, it takes
    /// precedence over `origin_contract` (and over inherited origins) for
    /// the receiver's `MessageOrigin`. At most one of these two arguments is
    /// expected to be `Some` at a given call site, and only `caller_delegate`
    /// is used for inter-delegate dispatch (issue #3860).
    ///
    /// `user_context` carries the per-connection per-user secret namespace
    /// (hosted mode, P2 of #4381). It is derived ONCE at the WS connection
    /// boundary from the connection's user token and is `None` outside hosted
    /// mode or when no token was presented. When `Some`, the delegate's secret
    /// host functions operate on that user's namespace; when `None` they use
    /// the single-user [`crate::wasm_runtime::SecretScope::Local`] path,
    /// byte-for-byte today's behavior. Its user also selects the run's
    /// delegate context (one per delegate and hosted user). Crucially this is
    /// a SEPARATE channel from `origin_contract`/`caller_delegate` and the
    /// request body: nothing the delegate or client can put in a message can
    /// set or forge it. On a hosted node every delegate run belongs to a user,
    /// so an `ApplicationMessages` run with `None` is refused there
    /// ([`ExecutorError::is_hosted_run_without_user`]).
    /// `connection_scope` says whether the client connection this request
    /// descends from is entitled to an ATTESTED application identity. When it
    /// is [`crate::client_events::ConnectionScope::Remote`] the executor resolves
    /// NO `MessageOrigin` at all — not from `origin_contract`, not from
    /// `caller_delegate`, not from the node's inherited-origins map — so an
    /// off-host caller sees exactly what a tokenless local caller has always
    /// seen. Like `user_context` it travels beside the request, never inside
    /// it. Node-internal invocations (contract-notification callbacks) pass
    /// `Local`: they descend from no client connection at all.
    fn execute_delegate_request(
        &mut self,
        req: DelegateRequest<'_>,
        origin_contract: Option<&ContractInstanceId>,
        caller_delegate: Option<&DelegateKey>,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&UserSecretContext>,
    ) -> impl Future<Output = Response> + Send;

    /// Run an inter-delegate hop: `req` is sent to its target by
    /// `caller_delegate`. The target runs under `user_context`, the user whose
    /// request led to the hop: that user's secrets and delegate context, like
    /// any run for that user (see `user_context` on
    /// [`Self::execute_delegate_request`]). On a hosted node every delegate run
    /// belongs to a user, a hop included; on a node that is not hosted
    /// `user_context` is `None` and the target uses the node-local secrets.
    ///
    /// No default: an executor that ignored `user_context` would run every
    /// hop under the node-local secrets.
    fn execute_delegate_hop(
        &mut self,
        req: DelegateRequest<'_>,
        caller_delegate: &DelegateKey,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&UserSecretContext>,
    ) -> impl Future<Output = Response> + Send;

    /// Whether this node serves clients in hosted mode (`ws_api.hosted_mode`).
    ///
    /// On a hosted node every delegate run belongs to a user, and the node
    /// runs no delegate on its own. The contract loop reads this to run no
    /// contract notification on a hosted node, and to route a run's output
    /// only to its own user there. No default, so an executor cannot report
    /// "not hosted" by omission.
    fn hosted_mode(&self) -> bool;

    /// Remove `user`'s delegate context for `delegate` from the context cache
    /// and return it. The contract loop calls this when a run parks, so the
    /// park holds the context (counted against the park byte budget) while the
    /// run waits, and the cache cannot drop it under pressure from other runs.
    ///
    /// No default: an executor that kept the context in its cache would let a
    /// parked run lose it.
    fn take_delegate_context(
        &mut self,
        delegate: &DelegateKey,
        user: Option<&crate::wasm_runtime::UserId>,
    ) -> Option<Vec<u8>>;

    /// Put back a context taken by [`Self::take_delegate_context`], before the
    /// run that parked resumes (or runs inline when its park was refused).
    fn restore_delegate_context(
        &mut self,
        delegate: &DelegateKey,
        user: Option<&crate::wasm_runtime::UserId>,
        context: Vec<u8>,
    );

    /// Export the per-user delegate secrets named by `user_context` into an
    /// encrypted bundle, sealed under the user's `token` (hosted-mode export,
    /// P3-live of #4381). The bundle round-trips through
    /// [`crate::wasm_runtime::secret_export::import_bundle`] with
    /// `BundleKeyMaterial::Token(token)`, so the user re-imports on their own
    /// peer with the same token they already hold.
    ///
    /// `user_context` MUST come from the connection boundary (the same
    /// forge-proof channel that scopes delegate secrets), never from a request
    /// body — see [`UserSecretContext`]'s security invariant. The export is
    /// strictly per-user: it reads only `user_context.scope()`
    /// ([`crate::wasm_runtime::SecretScope::User`]), never the node-local
    /// (`Local`) namespace.
    ///
    /// Admit a hosted-mode export to run OFF the contract loop (#4531 / #4381
    /// P5). Instead of running the (potentially long) enumerate+decrypt+seal
    /// inline — which would park the single-threaded contract loop for its whole
    /// duration, so queued GET/PUT/UPDATE/delegate events wait behind it — this
    /// checks out a pooled executor and returns an opaque
    /// `ExportJob`. The caller (the contract loop) moves the job into
    /// a background task, calls `ExportJob::run` there, and hands the
    /// resulting [`runtime::ExportDone`] back to [`Self::finish_export`] on the
    /// loop to return/replace the executor.
    ///
    /// Concurrency is bounded ([`runtime::MAX_CONCURRENT_EXPORTS`]); over the cap
    /// returns [`runtime::ExportAdmission::Busy`]. `user_context` MUST come from
    /// the connection boundary (the forge-proof per-user namespace), never a
    /// request body; the export reads only `user_context.scope()`, never `Local`.
    ///
    /// The default implementation returns
    /// [`runtime::ExportAdmission::Unsupported`]: only the production
    /// `RuntimePool` (which owns real `SecretsStore`-backed executors) supports
    /// export. Mock executors keep no on-disk secrets.
    /// NON-BLOCKING: runs on the contract loop, so it must never await/park (a
    /// blocking executor checkout here is the #4531 deadlock). Returns `Busy`
    /// when the node is at its export-concurrency cap OR the export would take
    /// the last available executor; the loop answers a 503 and never queues the
    /// export.
    fn try_begin_export(
        &mut self,
        _user_context: &UserSecretContext,
        _token: &[u8],
    ) -> runtime::ExportAdmission {
        runtime::ExportAdmission::Unsupported
    }

    /// Return (or, on a panicked export task, replace) the executor an
    /// `ExportJob` borrowed, and yield the export RESULT for the
    /// client. Called on the contract loop once the background export task
    /// delivers its [`runtime::ExportDone`]. Default returns the carried result
    /// without touching a pool (mock executors never admit, so this is only
    /// reached via the `ExportDone` carried in an [`runtime::ExportDone`] the
    /// default path never builds).
    fn finish_export(
        &mut self,
        done: runtime::ExportDone,
    ) -> impl Future<Output = Result<Vec<u8>, ExecutorError>> + Send {
        async move { done.into_result() }
    }

    /// Import delegate secrets from an encrypted `bundle` into the node's secrets
    /// store at `target_scope`, LIVE (#4592). Awaited on the contract loop and
    /// serialized with delegate `store_secret` (the pool runs it under the
    /// delegate executor's lock), DELIBERATELY not off-loop like the export,
    /// because the import WRITES and the store write path assumes
    /// node-wide write serialization (see `RuntimePool::import_secrets` and the
    /// `ImportSecrets` arm in `contract.rs`).
    ///
    /// Default returns a not-supported error: only the production `RuntimePool`
    /// (which owns real `SecretsStore`-backed executors) supports import; mock
    /// executors keep no on-disk secrets.
    fn import_secrets(
        &mut self,
        _target_scope: crate::contract::handler::ImportTargetScope,
        _bundle: &[u8],
        _key: &[u8],
        _key_kind: crate::contract::handler::BundleKeyKind,
        _overwrite: bool,
    ) -> impl Future<
        Output = Result<crate::wasm_runtime::secret_export::ImportReport, ExecutorError>,
    > + Send {
        async move {
            Err(ExecutorError::other(anyhow::anyhow!(
                "secret import is not supported by this executor"
            )))
        }
    }

    fn get_subscription_info(&self) -> Vec<crate::message::SubscriptionInfo>;

    /// Remove all subscriptions for a disconnected client.
    ///
    /// Default implementation is a no-op (for mock executors that don't track subscriptions).
    fn remove_client(&mut self, _client_id: ClientId) {}

    /// Remove one client's subscription to one contract (the client's
    /// `ContractRequest::Unsubscribe`): drop its notification channel and
    /// stored summary, and release its slot toward
    /// [`MAX_SUBSCRIPTIONS_PER_CLIENT`]. Returns whether it was subscribed.
    ///
    /// Default implementation is a no-op (for mock executors that don't track subscriptions).
    fn remove_client_subscription(
        &mut self,
        _instance_id: ContractInstanceId,
        _client_id: ClientId,
    ) -> bool {
        false
    }

    /// Reclaim a contract's on-disk storage (persisted state + parameters and
    /// the WASM code blob) after the contract was evicted from the hosting
    /// cache. Best-effort and idempotent: a double eviction is a no-op.
    ///
    /// `expected_generation` is the state-write generation captured
    /// atomically with the eviction decision. Implementations that wire
    /// through to a real `Ring`/`HostingManager` re-read the current
    /// generation and skip reclamation if it has advanced (closing the
    /// EvictContract re-host race). Implementations without a `Ring` may
    /// ignore the argument.
    ///
    /// Default implementation is a no-op (for mock executors that keep state
    /// in memory and have no on-disk storage to reclaim).
    fn remove_contract(
        &mut self,
        _key: &ContractKey,
        _expected_generation: u64,
    ) -> impl Future<Output = Result<(), ExecutorError>> + Send {
        async { Ok(()) }
    }

    /// Record that an `EvictContract` event was dropped before it could
    /// complete (queue-full rejection in `contract_handling`), so the
    /// periodic sweep can retry it via `reclaim_evicted_contract`.
    ///
    /// Default implementation is a no-op (for mock executors with no
    /// `Ring` to record into). The real implementation on `RuntimePool`
    /// forwards to `op_manager.ring.pending_reclamation_add`.
    fn track_pending_reclamation(&self, _key: ContractKey, _expected_generation: u64) {}

    /// Compute the state summary for a contract using the contract's summarize_state method.
    fn summarize_contract_state(
        &mut self,
        key: ContractKey,
    ) -> impl Future<Output = Result<StateSummary<'static>, ExecutorError>> + Send;

    /// Compute a state delta for a contract given a peer's state summary.
    ///
    /// Uses the contract's get_state_delta method to compute the minimal changes
    /// needed for a peer at `their_summary` to reach our current state.
    fn get_contract_state_delta(
        &mut self,
        key: ContractKey,
        their_summary: StateSummary<'static>,
    ) -> impl Future<Output = Result<StateDelta<'static>, ExecutorError>> + Send;

    /// Take the delegate notification receiver, if available.
    ///
    /// Returns `Some(rx)` for pool-based executors that support delegate subscription
    /// notifications. Returns `None` for mock/test executors.
    /// This can only be called once — subsequent calls return `None`.
    fn take_delegate_notification_rx(&mut self) -> Option<DelegateNotificationReceiver> {
        None
    }

    /// Clone the executor's [`OpManager`] handle, if it has one.
    ///
    /// The `contract_handling` loop uses this to drive an off-loop related-
    /// contract GET (via `start_sub_op_get`) when a PUT/UPDATE deferred its
    /// network fetch (#4391): the loop cannot move the `&mut` executor into a
    /// background task, but it can clone this `Arc<OpManager>` into one.
    /// Returns `None` for local-only / mock executors with no network.
    fn op_manager_handle(&self) -> Option<Arc<OpManager>> {
        None
    }

    /// This node's delegate capability state (manifests, grants, lifecycle
    /// queue, unprompted-run budget), if the executor has one. `None` for
    /// executors that do not implement capabilities: lifecycle events are
    /// then never delivered and unprompted runs are not budgeted, which is
    /// exactly the behaviour before capabilities existed.
    fn delegate_capabilities(
        &self,
    ) -> Option<Arc<crate::contract::delegate_capabilities::DelegateCapabilities>> {
        None
    }

    /// The runner every delegate `process()` of this executor goes through,
    /// shared with the delegate lane (`contract::delegate_lane`). `None`
    /// keeps every delegate run on the contract loop, as before the lane
    /// existed; mock executors answer `None` unless a test opts in.
    fn delegate_runner(&self) -> Option<Arc<dyn crate::contract::delegate_lane::DelegateRunner>> {
        None
    }

    /// The raw WASM of a delegate this node stores, if it has it. Used at
    /// start-up to re-read manifests (`refresh_capability_manifests`); `None`
    /// for executors without a delegate store.
    fn delegate_code(&self, _key: &DelegateKey) -> Option<Vec<u8>> {
        None
    }

    /// The apps whose delegate created `key` (its inherited origins, written
    /// by the node at `create_delegate` from the parent run's attested
    /// origin), first one first. Empty for a delegate no delegate created,
    /// and for executors without the map. A plain read: no last-used refresh.
    ///
    /// Read by the contract loop for two decisions: the origin a run the
    /// NODE starts presents to such a delegate, and which apps that
    /// delegate's pushed output may reach.
    fn inherited_origins_of(&self, _key: &DelegateKey) -> Vec<ContractInstanceId> {
        Vec::new()
    }

    /// The parameters `key` was registered with on this node, for a run the
    /// NODE starts and so has no caller to supply them (a contract
    /// notification, an inter-delegate hop). An error means this node cannot
    /// establish them, and the caller must not run the delegate: running with
    /// empty parameters instead is #5616. See
    /// [`crate::wasm_runtime::registered_params`].
    ///
    /// `NoStore` by default, for executors with no delegate store. Those
    /// cannot run delegates at all, so nothing is lost by refusing here.
    fn registered_delegate_params(
        &self,
        _key: &DelegateKey,
    ) -> Result<Parameters<'static>, crate::wasm_runtime::ParamsUnavailable> {
        Err(crate::wasm_runtime::ParamsUnavailable::NoStore)
    }

    /// The node's durable store, for mirroring delegate subscriptions to disk
    /// so they survive a restart (#5493).
    ///
    /// `None` for mock/test executors with no durable store; their delegate
    /// subscriptions are in-memory only, which is the behaviour before
    /// durability existed.
    fn delegate_subscription_store(&self) -> Option<crate::contract::storages::Storage> {
        None
    }
}

/// Tracks contracts that have undergone corrupted-state recovery.
///
/// When a contract's stored state is corrupted (e.g., WASM can't deserialize it),
/// the executor replaces it with a valid incoming state. This guard prevents infinite
/// recovery loops: if the replacement state also causes failures, the contract is
/// considered broken and no further recovery is attempted.
///
/// Entries are removed on subsequent successful updates, allowing future recovery
/// if corruption happens again later.
pub(crate) type CorruptedStateRecoveryGuard = Arc<std::sync::Mutex<HashSet<ContractKey>>>;

/// Records, per contract key, the hash of the stored state that this process
/// has already checked with the contract's own `validate_state`, or that came
/// out of an update the contract vouches for.
///
/// A contract that exports `__frnt__update_validates` has its stored state
/// reused as a starting point without re-validating every incoming state and
/// every result. That is only done for a stored state recorded here, so the
/// stored state is validated at most once per (key, stored-state hash) instead
/// of on every update. A changed stored state has a different hash and is
/// verified again.
///
/// Bounded by entry count; each value is a fixed 32-byte hash, so the count is
/// also a memory bound.
pub(crate) struct StoredStateVerified {
    verified: HashMap<ContractKey, [u8; 32]>,
    capacity: usize,
}

impl Default for StoredStateVerified {
    fn default() -> Self {
        Self {
            verified: HashMap::new(),
            capacity: Self::MAX_ENTRIES,
        }
    }
}

impl StoredStateVerified {
    /// Upper bound on the number of keys tracked.
    pub(crate) const MAX_ENTRIES: usize = 8192;

    pub(crate) fn is_verified(&self, key: &ContractKey, state_hash: &[u8; 32]) -> bool {
        self.verified.get(key) == Some(state_hash)
    }

    pub(crate) fn record(&mut self, key: ContractKey, state_hash: [u8; 32]) {
        if !self.verified.contains_key(&key) && self.verified.len() >= self.capacity {
            if let Some(victim) = self.verified.keys().next().copied() {
                self.verified.remove(&victim);
            }
        }
        self.verified.insert(key, state_hash);
    }

    /// Forget `key`. Called when the stored state is replaced by a path that
    /// did not go through an update the contract vouches for.
    pub(crate) fn invalidate(&mut self, key: &ContractKey) {
        self.verified.remove(key);
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.verified.len()
    }

    /// A record that holds at most `capacity` keys, so tests can reach the
    /// eviction branch without recording [`Self::MAX_ENTRIES`] keys.
    #[cfg(test)]
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            verified: HashMap::new(),
            capacity,
        }
    }
}

/// Shared by every executor of a pool, so a stored state is verified once per
/// process rather than once per executor.
pub(crate) type SharedStoredStateVerified = Arc<std::sync::Mutex<StoredStateVerified>>;

/// One subscribed client's notification channel and (in hosted mode) user owner.
#[derive(Clone)]
pub(crate) struct SubscriberEntry {
    pub(crate) client_id: ClientId,
    pub(crate) sender: mpsc::Sender<crate::client_events::HostNotification>,
    /// Hosted-mode user that owns this subscription, if any.
    /// `Some` only when a hosted connection presented a user token; `None`
    /// outside hosted mode or for tokenless connections.
    pub(crate) user: Option<crate::wasm_runtime::UserId>,
}

impl SubscriberEntry {
    pub(crate) fn new(
        client_id: ClientId,
        sender: mpsc::Sender<crate::client_events::HostNotification>,
        user: Option<crate::wasm_runtime::UserId>,
    ) -> Self {
        Self {
            client_id,
            sender,
            user,
        }
    }
}

// Uses DashMap for fine-grained per-key locking instead of a global RwLock.
type SharedNotifications = Arc<dashmap::DashMap<ContractInstanceId, Vec<SubscriberEntry>>>;

// Type alias for shared subscriber summaries (used by RuntimePool).
type SharedSummaries =
    Arc<dashmap::DashMap<ContractInstanceId, HashMap<ClientId, Option<StateSummary<'static>>>>>;

// Per-client subscription counts for O(1) limit enforcement (used by RuntimePool).
type SharedClientCounts = Arc<dashmap::DashMap<ClientId, usize>>;

// ============================================================================
// Summary / delta fast-path cache sizing
//
// The summary/delta caches memoize the (expensive) WASM `summarize_state` /
// `get_state_delta` calls that the ~5-min interest heartbeat runs for every
// hosted contract. Two INDEPENDENT bounds govern each cache (see
// `ByteBoundedLruCache`):
//
//   1. COUNT target (coverage): grown to the node's live hosted-contract count
//      (`Ring::hosting_contracts_count()`, via `ensure_cache_covers_hosted_set`)
//      so the heartbeat's whole hosted working set stays cached across cycles and
//      never recompiles a cold module. Tied to the REAL hosted count, not a
//      contract-size assumption.
//   2. BYTE budget (safety): a hard ceiling on total retained bytes, INDEPENDENT
//      of how large the contract-controlled `StateSummary`/`StateDelta` values
//      are. The count target alone cannot bound RAM — a contract that emits large
//      summaries/deltas, cached at up to the count MAX across every pool worker,
//      could otherwise pin gigabytes and OOM the node (#4565 class; the code-style
//      "per-key collections influenced by external actors MUST be size-bounded"
//      amplification rule). The pre-#4802 flat count cap bounded this only by
//      accident of being small; the count-resize removed that incidental bound.
//
// In the normal case (summaries are small digests) the count target binds and the
// byte budget has ample headroom, so coverage holds. Only a large-value contract
// makes the byte budget bind, holding fewer entries but never OOMing.
//
// SHARED ACROSS THE POOL (#5795). Each budget below is derived PER EXECUTOR, but
// a `RuntimePool` holds ONE summary cache and ONE delta cache shared by all its
// executors, sized to the AGGREGATE `pool_size × per-executor budget`
// (`pool_summary_budget_for` / `pool_delta_budget_for`; the delta aggregate is
// additionally capped at `POOL_DELTA_CACHE_MAX_BYTES`). Those two functions are
// the terms `declared_cache_ceiling` sums. Sharing changes how much of the
// declared budget is really used: with
// per-executor caches only about 1/pool_size of it ever filled, while a shared
// cache can grow resident memory up to the full declared budget (at most an
// eighth of the memory limit for summary + delta together, entries still capped
// by the hosted-set count target). Each shared cache also refuses any single
// entry larger than ONE executor's budget, so the aggregate never admits a
// contract-controlled value the per-executor cache would have refused. The contract
// loop is serialized and `pop_executor` always takes the first free slot, so
// with per-executor caches effectively only executor 0's cache ever filled: on
// a ~6.2k-contract hosted peer (try.freenet.org, v0.2.141) a 32 MiB budget held
// ~1,900 River room summaries (measured ~16.7 KB each, not the ~512 B floor the
// comments below assume) while the other workers' reserved slices sat empty,
// and 74% of WASM CPU went to re-summarizing contracts that had not changed. A
// standalone `Executor` (tests, local tools) keeps a private per-executor cache.
//
// Both per-executor budgets are derived from a pool size that comes from CPU
// count — which `MemoryMax` does not constrain. So the RAM-scaled clamps alone were not
// a bound on what the node commits: a 20-core laptop inside the 2 GiB cgroup
// that service units then shipped got 16 workers × (32 MiB summary + 64 MiB
// delta) = 1.5 GiB of declared ceiling out of a 2 GiB limit, and no code
// anywhere composed the two (#5268
// defect 3). Each budget is therefore additionally capped by its share of
// `per_executor_cache_envelope_bytes`, the node-wide envelope divided by the pool
// size. That cap binds only on memory-constrained many-core hosts; a single-worker
// peer and a large gateway keep exactly the budgets they had.
// ============================================================================

/// Lower clamp for the summary/delta cache COUNT target (entries). Keeps
/// small/mock nodes at the historical fixed size so behavior is unchanged there.
pub(crate) const SUMMARY_CACHE_COUNT_MIN: usize = 1024;

/// Slack added to the live hosted count before clamping, so contracts hosted
/// mid-cycle (between the resize and the heartbeat) still land inside the cache.
pub(crate) const SUMMARY_CACHE_COUNT_MARGIN: usize = 256;

/// Upper clamp for the summary/delta cache COUNT target (entries). Bounds the LRU
/// node count for pathologically tiny contracts; the byte budget (below) is the
/// real RAM bound, so this only caps bookkeeping overhead. Chosen as a power of
/// two so `next_power_of_two()` never overshoots it.
pub(crate) const SUMMARY_CACHE_COUNT_MAX: usize = 65_536;

/// Count target for the summary/delta cache given the live hosted-contract
/// count: cover the hosted set (plus margin), clamped to [MIN, MAX] and rounded
/// up to a power of two (LruCache sizing), never exceeding MAX.
///
/// Pure, so the boundary math (zero/one/min/mid/max/overflow) is unit-testable
/// without the OpManager/Ring integration path. `saturating_add` keeps a
/// `usize::MAX` hosted count from overflowing, and clamping before
/// `next_power_of_two` keeps that call from panicking on a huge input.
pub(crate) fn summary_cache_count_target(hosted: usize) -> usize {
    hosted
        .saturating_add(SUMMARY_CACHE_COUNT_MARGIN)
        .clamp(SUMMARY_CACHE_COUNT_MIN, SUMMARY_CACHE_COUNT_MAX)
        .next_power_of_two()
        // Defensive: `next_power_of_two` of a value already clamped to
        // `COUNT_MAX` (a power of two) cannot exceed `COUNT_MAX`, so this is a
        // no-op today — kept to stay correct if `COUNT_MAX` is ever set to a
        // non-power-of-two.
        .min(SUMMARY_CACHE_COUNT_MAX)
}

/// Fraction of "memory the node may use" that sizes the per-executor SUMMARY
/// cache byte budget. Summaries are small digests, so a modest share holds far
/// more small entries than any realistic hosted count while capping worst-case
/// bytes. See `summary_cache_budget_bytes`.
const SUMMARY_CACHE_RAM_DIVISOR: usize = 64;

/// Lower clamp for the summary-cache byte budget (16 MiB). At the ~512 B per-entry
/// floor this holds ~32k small summaries; at the measured ~16.7 KB of a River room
/// summary (2026-10, try.freenet.org) it holds ~1,000. Per executor: the pool's
/// shared cache gets `pool_size ×` this (see the sizing comment above).
const SUMMARY_CACHE_MIN_BYTES: usize = 16 * 1024 * 1024;

/// Upper clamp for the summary-cache byte budget (32 MiB), which binds on a host
/// with room for it: an unconstrained gateway, or any node whose pool is small
/// enough that the envelope share is wider. At the ~512 B floor 32 MiB holds
/// ~65k small summaries (≈ the count MAX), so coverage holds at the count cap for
/// small digests; a large-summary contract instead evicts down to what fits.
/// Real summaries are NOT all small: a River room summary measured ~16.7 KB, so
/// 32 MiB holds only ~1,900 of them. That is why the pool shares ONE cache sized
/// to the aggregate (`pool_size ×` this) rather than leaving it per executor.
///
/// This is a CEILING, not the resolved budget. On a memory-constrained many-core
/// host `summary_budget_for` composes it down to a share of the node-wide
/// envelope (#5268 defect 3): a 2 GiB peer with 16 workers resolves to ~5 MiB,
/// which at the entry floor still holds ~10k small summaries. `pool_size ×` this
/// is what the node actually commits for summaries, and that product is what
/// `cache_byte_budgets_are_aggregate_safe` bounds.
const SUMMARY_CACHE_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Fraction of "memory the node may use" that sizes the per-executor DELTA cache
/// byte budget. Deltas are larger and higher-cardinality than summaries (the key
/// includes a per-peer summary hash, so a contract can hold >1 delta entry during
/// fan-out), so the delta cache gets a bigger share. Mirrors the closed PR #4794's
/// `hosting_budget / 16` intent (host RAM and the hosting budget are both
/// RAM-scaled). See `delta_cache_budget_bytes`.
const DELTA_CACHE_RAM_DIVISOR: usize = 16;

/// Lower clamp for the delta-cache byte budget (8 MiB). Matches PR #4794's floor:
/// enough for a small node's fan-out working set.
const DELTA_CACHE_MIN_BYTES: usize = 8 * 1024 * 1024;

/// Upper clamp for the delta-cache byte budget (64 MiB). Matches PR #4794's
/// ceiling.
///
/// Like [`SUMMARY_CACHE_MAX_BYTES`] this is a CEILING, not the resolved budget:
/// it binds where the node has room for it, and `delta_budget_for` composes it
/// down to a share of the node-wide envelope otherwise (#5268 defect 3). The
/// budget is PER-EXECUTOR and `pool_size` tracks CPU COUNT, which `MemoryMax`
/// does not constrain — multiplying a RAM-scaled per-executor budget by cores is
/// exactly how a 2 GiB peer ended up declaring 1.5 GiB of summary+delta ceiling.
/// [`POOL_DELTA_CACHE_MAX_BYTES`] limits the product, and
/// `cache_byte_budgets_are_aggregate_safe` bounds the result together with the
/// module caches, the redb page cache, the Store arenas and the source-byte
/// caches, on both a 2 GiB peer and a production gateway.
const DELTA_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

/// Upper clamp for the ONE delta cache a `RuntimePool` shares (256 MiB),
/// whatever the pool size.
///
/// The pool size follows the CPU count, which says nothing about how many
/// deltas are worth keeping, so without this clamp a 16-core host got
/// `15 × 64 MiB` = 960 MiB. A gateway kept that full for 15 hours (2027-01-01)
/// with no sign that the size helped: it hit 75-83% of the time in the last
/// hours at 1,006 MB, and 84-85% in quieter hours after it had dropped to
/// 145-181 MB. A miss costs a state read and one `get_state_delta` WASM call;
/// `contract_delta_cache_byte_budget_evictions_total` in `router_snapshot` shows
/// whether the cap binds.
///
/// Binds from five workers up on a host whose memory does not already limit the
/// budget further.
const POOL_DELTA_CACHE_MAX_BYTES: usize = 256 * 1024 * 1024;

/// Per-executor SUMMARY-cache byte budget, scaled to the memory the node may use
/// (host RAM, or a smaller cgroup limit when containerized) and clamped to a sane
/// floor/ceiling: `clamp(total_ram / SUMMARY_CACHE_RAM_DIVISOR,
/// SUMMARY_CACHE_MIN_BYTES, SUMMARY_CACHE_MAX_BYTES)`. Reuses the module cache's
/// `read_total_ram_bytes()` so there is a single "memory the node may use" source.
pub(crate) fn summary_cache_budget_bytes() -> usize {
    summary_budget_for(live_total_ram_bytes(), live_pool_size())
}

/// Pure sizing math behind [`summary_cache_budget_bytes`], split out so
/// aggregate-commitment tests can ask what a hypothetical host would get instead
/// of depending on the test machine's own RAM and core count.
pub(crate) fn summary_budget_for(total_ram: usize, pool_size: usize) -> usize {
    let ram_scaled = (total_ram / SUMMARY_CACHE_RAM_DIVISOR)
        .clamp(SUMMARY_CACHE_MIN_BYTES, SUMMARY_CACHE_MAX_BYTES);
    compose_against_envelope(
        ram_scaled,
        SUMMARY_CACHE_ENVELOPE_SHARE,
        total_ram,
        pool_size,
    )
}

fn live_total_ram_bytes() -> usize {
    crate::wasm_runtime::read_total_ram_bytes().unwrap_or(SUMMARY_CACHE_FALLBACK_TOTAL_RAM_BYTES)
}

/// The pool size the node will actually create, from
/// [`crate::config::runtime_pool_size`] — the same function `RuntimePool::new`
/// sizes the pool with, so the divisor here can never drift from the multiplier.
fn live_pool_size() -> usize {
    crate::config::runtime_pool_size().into()
}

/// Cap a RAM-scaled per-executor budget at `share` of this executor's slice of
/// the node-wide cache envelope, never dropping below
/// [`CACHE_ABSOLUTE_FLOOR_BYTES`].
fn compose_against_envelope(
    ram_scaled: usize,
    share: (usize, usize),
    total_ram: usize,
    pool_size: usize,
) -> usize {
    let (numerator, denominator) = share;
    let per_executor_envelope =
        total_ram / SUMMARY_DELTA_ENVELOPE_RAM_DIVISOR / pool_size.max(1) / denominator * numerator;
    ram_scaled
        .min(per_executor_envelope)
        .max(CACHE_ABSOLUTE_FLOOR_BYTES)
}

/// Per-executor DELTA-cache byte budget, derived the same way as
/// `summary_cache_budget_bytes` but with the delta divisor/clamps (deltas are
/// larger and higher-cardinality): `clamp(total_ram / DELTA_CACHE_RAM_DIVISOR,
/// DELTA_CACHE_MIN_BYTES, DELTA_CACHE_MAX_BYTES)`.
pub(crate) fn delta_cache_budget_bytes() -> usize {
    delta_budget_for(live_total_ram_bytes(), live_pool_size())
}

/// Pure sizing math behind [`delta_cache_budget_bytes`]; see
/// [`summary_budget_for`].
pub(crate) fn delta_budget_for(total_ram: usize, pool_size: usize) -> usize {
    let ram_scaled =
        (total_ram / DELTA_CACHE_RAM_DIVISOR).clamp(DELTA_CACHE_MIN_BYTES, DELTA_CACHE_MAX_BYTES);
    compose_against_envelope(ram_scaled, DELTA_CACHE_ENVELOPE_SHARE, total_ram, pool_size)
}

/// Pure sizing math for the ONE summary cache a `RuntimePool` of `pool_size`
/// executors shares: the per-executor budget times the pool, i.e. the summary
/// term of `declared_cache_ceiling`.
pub(crate) fn pool_summary_budget_for(total_ram: usize, pool_size: usize) -> usize {
    let pool_size = pool_size.max(1);
    summary_budget_for(total_ram, pool_size).saturating_mul(pool_size)
}

/// Pure sizing math for the ONE delta cache a `RuntimePool` of `pool_size`
/// executors shares: the per-executor budget times the pool, at most
/// [`POOL_DELTA_CACHE_MAX_BYTES`]. Never below one executor's budget, which is
/// the largest single entry the shared cache admits.
pub(crate) fn pool_delta_budget_for(total_ram: usize, pool_size: usize) -> usize {
    let pool_size = pool_size.max(1);
    delta_budget_for(total_ram, pool_size)
        .saturating_mul(pool_size)
        .min(POOL_DELTA_CACHE_MAX_BYTES)
}

const _: () = assert!(
    DELTA_CACHE_MAX_BYTES <= POOL_DELTA_CACHE_MAX_BYTES,
    "the shared delta cache must hold at least one executor's budget"
);

/// The summary fast-path cache: `ContractKey → (state_hash, summary)`.
pub(crate) type SummaryCache = ByteBoundedLruCache<ContractKey, (u64, StateSummary<'static>)>;

/// The delta fast-path cache: `(ContractKey, state_hash, their_summary_hash) →
/// delta`.
pub(crate) type DeltaCache = ByteBoundedLruCache<(ContractKey, u64, u64), StateDelta<'static>>;

/// A summary cache shared by every executor of a `RuntimePool` (or private to a
/// standalone executor).
///
/// # Locking
///
/// The mutex is held ONLY for one lookup (with the clone of the hit) or one
/// insert — never across a WASM call, a state load, or an `.await`. Nothing else
/// is locked while it is held, so there is no ordering to violate. Most writes
/// and reads come from the serialized contract loop; `OpManager::cached_summary_for_state`
/// also takes a brief read-only `peek` + clone on the network loop for
/// pre-enqueue convergence filtering, and off-loop work such as the hosted
/// secret export also holds an executor.
pub(crate) type SharedSummaryCache = Arc<std::sync::Mutex<SummaryCache>>;

/// Delta twin of [`SharedSummaryCache`]; same locking rule.
pub(crate) type SharedDeltaCache = Arc<std::sync::Mutex<DeltaCache>>;

/// Build a summary cache with `byte_budget`, refusing any single entry whose
/// counted weight exceeds `max_entry_bytes` (clamped to the budget), and
/// publishing its occupancy into `gauges` when given.
pub(crate) fn new_summary_cache(
    byte_budget: usize,
    max_entry_bytes: usize,
    gauges: Option<Arc<ByteLruGauges>>,
) -> SharedSummaryCache {
    let cache: SummaryCache = ByteBoundedLruCache::new(
        NonZeroUsize::new(SUMMARY_CACHE_COUNT_MIN).unwrap(),
        byte_budget,
        |(_, summary): &(u64, StateSummary<'static>)| summary.as_ref().len(),
    )
    .with_max_entry_bytes(max_entry_bytes);
    Arc::new(std::sync::Mutex::new(match gauges {
        Some(g) => cache.with_gauges(g),
        None => cache,
    }))
}

/// Build a delta cache with `byte_budget`; see [`new_summary_cache`].
pub(crate) fn new_delta_cache(
    byte_budget: usize,
    max_entry_bytes: usize,
    gauges: Option<Arc<ByteLruGauges>>,
) -> SharedDeltaCache {
    let cache: DeltaCache = ByteBoundedLruCache::new(
        NonZeroUsize::new(SUMMARY_CACHE_COUNT_MIN).unwrap(),
        byte_budget,
        |delta: &StateDelta<'static>| delta.as_ref().len(),
    )
    .with_max_entry_bytes(max_entry_bytes);
    Arc::new(std::sync::Mutex::new(match gauges {
        Some(g) => cache.with_gauges(g),
        None => cache,
    }))
}

/// Lock a fast-path cache, recovering from poison. A panic while the lock was
/// held can only have come from inside a single `lru` get/put; every resident
/// entry is still a complete `(state_hash, value)` pair validated on read, so
/// serving from it stays correct (at worst the byte accounting is off by the
/// interrupted entry).
pub(crate) fn lock_fast_path_cache<T>(cache: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Sum of every cache ceiling a node with `memory_limit` bytes and `pool_size`
/// workers declares: the per-executor summary and Store-arena caches times the
/// pool, plus the pool's shared delta cache (the same product up to a fixed
/// cap), the single shared contract and delegate module caches,
/// the shared source-WASM byte caches, the interest manager's delta cache, and
/// the redb page cache.
///
/// Module ceilings are sized to the RAM the host actually has, NOT the
/// absolute MAX clamp: the 4 GiB module-cache MAX only binds above 32 GiB of
/// RAM, so using it would model an impossible cache on a smaller box. (MAX-clamp
/// safety on a >32 GiB host is guarded separately by
/// `module_cache::tests::max_clamp_combined_ceiling_is_safe_at_binding_host`.)
///
/// Test-only again since #5647. #5333 promoted it to production so the
/// resident-overhead hosting budget could be derived as a residual of it; that
/// budget is now its own share of the memory limit, so this sum is used only
/// by the aggregate-safety tests, which keep every declared cache in one place.
#[cfg(test)]
pub(crate) fn declared_cache_ceiling(memory_limit: usize, pool_size: usize) -> usize {
    declared_cache_ceiling_terms(memory_limit, pool_size)
        .into_iter()
        .map(|(_, bytes)| bytes)
        .sum()
}

/// The labelled terms [`declared_cache_ceiling`] sums, in the order it sums
/// them.
///
/// THE LABELS ARE WHY THIS IS A SLICE RATHER THAN AN EXPRESSION, and the reason
/// is a defect the guard on it could not see.
/// `declared_cache_ceiling_discovers_every_budget` asked whether a budget's
/// NAME occurred anywhere in this function's source text. That is textual
/// presence, not membership of the total: deleting `+ parked` from the sum
/// while leaving `let parked = parked_budget_for(memory_limit);` above it
/// compiles, because an unused `let` is a warning and `-D warnings` applies to
/// clippy rather than to this build. The guard stayed GREEN, because the name
/// was still there.
///
/// That is this change's own headline defect one level up. "A budget that
/// exists and is not in the aggregate" became "a budget that is COMPUTED and
/// not summed", inside the guard written to catch the first one.
///
/// A term reaches the total only by appearing in the returned slice, so a test
/// that reads these labels is asserting about values that actually entered the
/// sum. Both guards do that now instead of scraping this text, which is also
/// why neither of them anchors on a signature any more.
#[cfg(test)]
pub(crate) fn declared_cache_ceiling_terms(
    memory_limit: usize,
    pool_size: usize,
) -> Vec<(&'static str, usize)> {
    // PER-EXECUTOR — multiplied by the pool below. Since #5795 the pool holds
    // one shared summary cache sized to exactly this product
    // (`pool_summary_budget_for`, defined as this term times the pool).
    let summary = summary_budget_for(memory_limit, pool_size);
    // One wasmtime Store per executor, each holding retired-instance bytes up
    // to its arena budget between refreshes. The node's ONE delegate executor
    // (`runtime::pool::PooledDelegateRunner`), outside the pool, has its own
    // Store with a fixed budget, summed below as a node-wide term.
    let arena = crate::wasm_runtime::engine::store_arena_budget_for(memory_limit, pool_size);
    let delegate_arena = crate::wasm_runtime::DELEGATE_STORE_ARENA_BYTES;

    // NODE-WIDE — one of each, shared by every executor.
    //
    // The pool's shared delta cache (#5795). It scales with the pool only up to
    // a fixed cap, so the sum takes the function that applies the cap.
    let delta = pool_delta_budget_for(memory_limit, pool_size);
    let contract_modules = crate::wasm_runtime::budget_for_ram(memory_limit);
    let delegate_modules =
        contract_modules / crate::wasm_runtime::DELEGATE_MODULE_CACHE_BUDGET_DIVISOR;
    // The two source-WASM byte caches. Node-wide because #5268 made them
    // shared; each executor used to build its own, so this term was
    // `pool_size × 2 × 10 MiB` and counted nowhere.
    let source_code = 2 * SOURCE_CODE_CACHE_MAX_BYTES as usize;
    // The interest manager's delta memoization cache (#4805). Node-wide: there
    // is one `InterestManager` per node, so this is NOT multiplied by the pool.
    let interest_delta = crate::ring::interest::interest_delta_budget_for(memory_limit);
    #[cfg(feature = "redb")]
    let page_cache = crate::contract::storages::redb::page_cache_size_for(memory_limit);
    #[cfg(not(feature = "redb"))]
    let page_cache = 0;
    // The delegate park registry's node-wide retention cap (#5544 S4). One per
    // node, so NOT multiplied by the pool.
    //
    // Missing from this sum until the #5554 follow-up. At the time
    // `ring::hosting::cache::resident_overhead_budget_for` derived the hosting
    // budget as a RESIDUAL from this figure, so hosting was treating 64 MiB
    // already committed to parked delegates as available to it. Since #5647
    // the hosting budget is its own share of the memory limit, so a missing
    // term no longer over-grants hosting directly; it is memory the
    // aggregate-safety tests (`cache_byte_budgets_are_aggregate_safe` here and
    // `declared_caches_plus_hosting_budget_leave_room_for_the_runtime` in
    // `ring::hosting::cache`) never see.
    let parked = crate::contract::delegate_park::parked_budget_for(memory_limit);
    // The transport's QUIC ingress queue (#5940): one per node, flat, since it
    // holds at most a fixed number of datagrams of at most one MTU each.
    let quic_ingress = crate::transport::demux::QUIC_INGRESS_QUEUE_BYTES;
    // quinn's buffer for pending QUIC connection attempts (#5940): one
    // endpoint per node, and fixed. Summed whatever `transport-quic` says, as
    // the ingress queue is. A node's QUIC connections (their flow-control
    // windows and quinn's per-connection state) are NOT in this cache sum:
    // they are the transport share, `quic::config::quic_memory_ceiling`
    // (the buffer budget plus, at the QUIC connection cap, the fixed charge
    // and the floor grant per connection), which
    // `declared_caches_plus_hosting_budget_leave_room_for_the_runtime` adds
    // to the caches and the hosting budget. See `NOT_SUMMED`.
    let quic_incoming = crate::transport::quic::config::INCOMING_BUFFER_TOTAL_BYTES as usize;
    // The delegate context cache (`ctx.write()` bytes). One per node, shared
    // by every executor, so NOT multiplied by the pool.
    let delegate_contexts = crate::wasm_runtime::delegate_context_budget_for(memory_limit);

    vec![
        // The pool multiplication IS #5268's defect 3.
        // `declared_cache_ceiling_names_every_budget` checks it by comparing
        // each of these two against `pool_size *` its own budget function,
        // rather than by matching the multiplication as source text.
        //
        // NOT by scaling `pool_size` and watching the term scale, which is
        // what this comment said and what that test explicitly rejects: these
        // functions take `pool_size` themselves and split an envelope by it
        // before clamping, so the product is deliberately not linear.
        ("summary_budget_for", pool_size * summary),
        ("store_arena_budget_for", pool_size * arena),
        ("pool_delta_budget_for", delta),
        ("DELEGATE_STORE_ARENA_BYTES", delegate_arena),
        ("budget_for_ram", contract_modules),
        // Labelled by the DIVISOR because the delegate module cache has no
        // budget function of its own: it is a fraction of the contract module
        // cache, and that constant is the only name a reader can grep for.
        ("DELEGATE_MODULE_CACHE_BUDGET_DIVISOR", delegate_modules),
        ("SOURCE_CODE_CACHE_MAX_BYTES", source_code),
        ("interest_delta_budget_for", interest_delta),
        // Zero when the `redb` feature is off, and the LABEL is still present
        // in that build on purpose: dropping it would make the discovery guard
        // demand a `NOT_SUMMED` entry that is wrong in the default build. The
        // `LEGITIMATELY_ZERO` table in
        // `declared_cache_ceiling_discovers_every_budget` carries the
        // exemption instead, where it is written down and checked for
        // staleness.
        ("page_cache_size_for", page_cache),
        ("parked_budget_for", parked),
        ("QUIC_INGRESS_QUEUE_BYTES", quic_ingress),
        ("INCOMING_BUFFER_TOTAL_BYTES", quic_incoming),
        ("delegate_context_budget_for", delegate_contexts),
    ]
}

/// Fallback total-RAM estimate (1 GiB) when the OS query fails — mirrors the
/// module cache's `FALLBACK_TOTAL_RAM_BYTES`, yielding a mid-range budget.
pub(crate) const SUMMARY_CACHE_FALLBACK_TOTAL_RAM_BYTES: usize = 1024 * 1024 * 1024;

/// Fraction of the memory the node may use that ALL summary and delta caches
/// together may declare. An eighth leaves the other seven eighths for the module
/// cache (also an eighth), the redb page cache, the state store, transport
/// buffers, the WASM instance arenas and the base runtime — the aggregate that
/// `cache_byte_budgets_are_aggregate_safe` checks.
const SUMMARY_DELTA_ENVELOPE_RAM_DIVISOR: usize = 8;

/// Summary's share of a worker's envelope slice, as `(numerator, denominator)`.
/// A third, matching the 32:64 MiB ratio of the two caches' ceilings — summaries
/// are small digests, deltas are larger and higher-cardinality.
const SUMMARY_CACHE_ENVELOPE_SHARE: (usize, usize) = (1, 3);

/// Delta's share of a worker's envelope slice — the remaining two thirds.
const DELTA_CACHE_ENVELOPE_SHARE: (usize, usize) = (2, 3);

/// Byte ceiling for each of the two source-WASM caches (`ContractStore`'s and
/// `DelegateStore`'s), which memoize the raw `.wasm` bytes read off disk.
///
/// Node-wide, not per-executor: pool executors share one cache each (see
/// [`SharedStores`]). Before #5268 each executor built its own, so the node's
/// real commitment was `pool_size × 10 MiB` per cache — 320 MiB across both at
/// 16 workers, holding up to 16 copies of the same bytes, and counted by no
/// budget anywhere.
pub(crate) const SOURCE_CODE_CACHE_MAX_BYTES: u64 = 10 * 1024 * 1024;

/// Hard floor for either cache's byte budget once the envelope has been applied.
///
/// At the `CACHE_ENTRY_OVERHEAD_BYTES` (512 B) per-entry floor this still holds
/// ~2k small entries, above the `SUMMARY_CACHE_COUNT_MIN` count target, so even
/// the most constrained node keeps a cache that covers its working set of small
/// digests. It exists so an extreme memory limit cannot compose the budget down
/// to something that caches nothing at all.
const CACHE_ABSOLUTE_FLOOR_BYTES: usize = 1024 * 1024;

/// Consumers of the executor are required to poll for new changes in order to be notified
/// of changes or can alternatively use the notification channel.
///
/// The type parameters are:
/// - `R`: The runtime type (default: `Runtime` for production, `MockRuntime` for testing)
/// - `S`: The state storage type (default: `Storage` for disk-based, can use `MockStateStorage` for in-memory)
pub struct Executor<R = Runtime, S: StateStorage = Storage> {
    mode: OperationMode,
    runtime: R,
    pub state_store: StateStore<S>,
    /// Notification channels for any clients subscribed to updates for a given contract.
    /// Used when executor is standalone (not in a pool).
    update_notifications: HashMap<ContractInstanceId, Vec<SubscriberEntry>>,
    /// Per-client subscription counts for O(1) limit enforcement (standalone executor).
    client_subscription_counts: HashMap<ClientId, usize>,
    /// Summaries of the state of all clients subscribed to a given contract.
    /// Used when executor is standalone (not in a pool).
    subscriber_summaries:
        HashMap<ContractInstanceId, HashMap<ClientId, Option<StateSummary<'static>>>>,
    /// Origin contract instances for a given delegate.
    delegate_origin_ids: HashMap<DelegateKey, Vec<ContractInstanceId>>,
    /// Whether this node serves clients in hosted mode (`ws_api.hosted_mode`).
    /// A hosted node's delegates are shared by all of its users, so on such a
    /// node `UnregisterDelegate` removes only the requesting user's own push
    /// registrations, and is refused for a client with no user token. Set by the
    /// constructors that read the node config.
    hosted_mode: bool,
    /// Resident memory profile of the node owning this executor (`Desktop` vs
    /// `Server`), set by constructors that read `Config`.
    memory_profile: crate::config::MemoryProfile,
    /// Tracks contracts that are being initialized and operations queued for them
    init_tracker: ContractInitTracker,

    /// Reference to the operation manager for initiating operations.
    op_manager: Option<Arc<OpManager>>,

    /// Shared notification storage at pool level (when running in a pool).
    /// When present, this is used instead of per-executor update_notifications
    /// to ensure subscriptions registered while an executor is checked out are
    /// still notified when that executor processes updates.
    shared_notifications: Option<SharedNotifications>,
    /// Shared subscriber summaries at pool level (when running in a pool).
    shared_summaries: Option<SharedSummaries>,
    /// Per-client subscription counts at pool level for O(1) limit enforcement.
    shared_client_counts: Option<SharedClientCounts>,
    /// Shared guard for corrupted-state recovery, preventing infinite recovery loops.
    /// See [`CorruptedStateRecoveryGuard`] for details.
    pub(crate) recovery_guard: CorruptedStateRecoveryGuard,
    /// Stored states already verified for contracts that opt in to
    /// `__frnt__update_validates`. See [`StoredStateVerified`].
    pub(crate) stored_state_verified: SharedStoredStateVerified,
    /// Test hook: replace the stored state with these bytes right after the
    /// one-time check, to model a write between the check and the merge.
    #[cfg(test)]
    pub(crate) test_replace_stored_after_gate: Option<Vec<u8>>,

    /// Cache of contract summaries keyed by ContractKey, storing (state_hash, summary).
    /// Avoids redundant WASM instantiations during the 5-minute interest heartbeat
    /// which calls summarize_state() for every matching contract. Bounded by BOTH a
    /// count target grown to the live hosted count (coverage, so the heartbeat
    /// stays warm) AND a hard byte budget (safety, so a large-summary contract
    /// cannot OOM the node). See [`ByteBoundedLruCache`].
    ///
    /// Shared by every executor of a `RuntimePool` (set via
    /// [`Self::set_shared_fast_path_caches`]); private to a standalone executor.
    /// See [`SharedSummaryCache`] for the locking rule.
    summary_cache: SharedSummaryCache,

    /// Cache of delta results keyed by (ContractKey, state_hash, their_summary_hash).
    /// Avoids redundant WASM instantiations for get_state_delta() calls. Byte-bounded
    /// like the summary cache (deltas are larger + the per-peer summary hash in the
    /// key means >1 entry per contract during fan-out). See [`ByteBoundedLruCache`].
    /// Shared across the pool exactly like `summary_cache`.
    delta_cache: SharedDeltaCache,

    /// Channel to send delegate notifications when subscribed contracts change state.
    /// Set when running in a pool via `set_delegate_notification_tx()`.
    /// `Executor::finalize_state_commit` is what sends on it.
    delegate_notification_tx: Option<DelegateNotificationSender>,
}

impl<R, S> Executor<R, S>
where
    S: StateStorage + Send + Sync + 'static,
    <S as StateStorage>::Error: Into<anyhow::Error>,
{
    /// Set whether this executor serves a hosted node, for tests that drive a
    /// hosted node's contract loop over a mock executor.
    #[cfg(test)]
    pub(crate) fn set_hosted_mode_for_test(&mut self, hosted: bool) {
        self.hosted_mode = hosted;
    }

    /// Create a new Executor with optional network operation support.
    /// This is `pub(crate)` because the parameters involve crate-internal types.
    pub(crate) async fn new(
        state_store: StateStore<S>,
        ctrl_handler: impl FnOnce() -> anyhow::Result<()>,
        mode: OperationMode,
        runtime: R,
        op_manager: Option<Arc<OpManager>>,
    ) -> anyhow::Result<Self> {
        ctrl_handler()?;

        // Private per-executor caches; a `RuntimePool` replaces them with its
        // shared pair (`set_shared_fast_path_caches`), dropping these, which
        // withdraws their gauge contribution. Occupancy is published into the
        // node's contract-exec metrics so it reaches `router_snapshot`.
        let metrics = op_manager
            .as_ref()
            .map(|om| om.ring.contract_exec_metrics());
        let summary_budget = summary_cache_budget_bytes();
        let summary_cache = new_summary_cache(
            summary_budget,
            summary_budget,
            metrics.map(|m| m.summary_cache_gauges().clone()),
        );
        let delta_budget = delta_cache_budget_bytes();
        let delta_cache = new_delta_cache(
            delta_budget,
            delta_budget,
            metrics.map(|m| m.delta_cache_gauges().clone()),
        );

        Ok(Self {
            mode,
            runtime,
            state_store,
            update_notifications: HashMap::default(),
            client_subscription_counts: HashMap::default(),
            subscriber_summaries: HashMap::default(),
            delegate_origin_ids: HashMap::default(),
            hosted_mode: false,
            memory_profile: crate::config::MemoryProfile::Server,
            init_tracker: ContractInitTracker::new(),
            op_manager,
            shared_notifications: None,
            shared_summaries: None,
            shared_client_counts: None,
            recovery_guard: Arc::new(std::sync::Mutex::new(HashSet::new())),
            stored_state_verified: Arc::new(std::sync::Mutex::new(StoredStateVerified::default())),
            #[cfg(test)]
            test_replace_stored_after_gate: None,
            summary_cache,
            delta_cache,
            delegate_notification_tx: None,
        })
    }

    pub fn test_data_dir(identifier: &str) -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique_id = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "freenet-executor-{identifier}-{}-{unique_id}",
            std::process::id()
        ))
    }

    /// Set shared notification storage for pool-based operation.
    /// When set, notifications will be sent via shared storage instead of per-executor storage.
    /// This ensures subscriptions registered while this executor is checked out are still notified.
    pub(crate) fn set_shared_notifications(
        &mut self,
        notifications: SharedNotifications,
        summaries: SharedSummaries,
        client_counts: SharedClientCounts,
    ) {
        self.shared_notifications = Some(notifications);
        self.shared_summaries = Some(summaries);
        self.shared_client_counts = Some(client_counts);
    }

    /// Set a shared recovery guard for pool-based operation.
    /// All executors in a pool should share the same guard so that recovery
    /// tracking is consistent regardless of which executor handles a request.
    pub(crate) fn set_recovery_guard(&mut self, guard: CorruptedStateRecoveryGuard) {
        self.recovery_guard = guard;
    }

    /// Test hook: applies [`Self::test_replace_stored_after_gate`], if set.
    #[cfg(test)]
    pub(crate) async fn apply_test_replace_after_gate(
        &mut self,
        key: &ContractKey,
    ) -> Result<(), ExecutorError> {
        if let Some(bytes) = self.test_replace_stored_after_gate.take() {
            self.state_store
                .update(key, WrappedState::new(bytes))
                .await
                .map_err(ExecutorError::other)?;
        }
        Ok(())
    }

    #[cfg(not(test))]
    #[inline(always)]
    pub(crate) async fn apply_test_replace_after_gate(
        &mut self,
        _key: &ContractKey,
    ) -> Result<(), ExecutorError> {
        Ok(())
    }

    /// Share the pool-wide record of verified stored states.
    pub(crate) fn set_stored_state_verified(&mut self, shared: SharedStoredStateVerified) {
        self.stored_state_verified = shared;
    }

    /// Point this executor at the pool's shared summary and delta caches
    /// (#5795), replacing (and dropping) its private ones. Every executor of a
    /// pool, including replacements, must get the same pair, so a summary
    /// computed via one executor is a hit via any other.
    pub(crate) fn set_shared_fast_path_caches(
        &mut self,
        summary: SharedSummaryCache,
        delta: SharedDeltaCache,
    ) {
        self.summary_cache = summary;
        self.delta_cache = delta;
    }

    /// Let the `OpManager` read this executor's summary cache, as a
    /// `RuntimePool` does, so that a node running a single mock executor also
    /// filters converged broadcast targets before queueing them. The mock
    /// constructors used by simulations call it; without it the filter never
    /// fires there.
    pub(crate) fn share_summary_cache_with_op_manager(&self) {
        if let Some(op_manager) = &self.op_manager {
            op_manager.set_summary_cache(
                self.summary_cache.clone(),
                self.state_store.stored_state_hashes(),
            );
        }
    }

    /// The summary cache this executor reads and writes (test introspection).
    #[cfg(test)]
    pub(crate) fn summary_cache_handle(&self) -> &SharedSummaryCache {
        &self.summary_cache
    }

    /// The delta cache this executor reads and writes (test introspection).
    #[cfg(test)]
    pub(crate) fn delta_cache_handle(&self) -> &SharedDeltaCache {
        &self.delta_cache
    }

    /// The delegate notification sender, if one was installed (test introspection).
    #[cfg(test)]
    pub(crate) fn delegate_notification_tx_handle(&self) -> Option<&DelegateNotificationSender> {
        self.delegate_notification_tx.as_ref()
    }

    /// Set the delegate notification sender for pool-based operation.
    /// When set, `commit_state_update()` will send notifications to subscribed delegates.
    pub(crate) fn set_delegate_notification_tx(&mut self, tx: DelegateNotificationSender) {
        self.delegate_notification_tx = Some(tx);
    }

    /// Create all stores including StateStore. Used when creating a standalone executor.
    pub(crate) async fn get_stores(
        config: &Config,
    ) -> Result<
        (
            ContractStore,
            DelegateStore,
            SecretsStore,
            StateStore<Storage>,
        ),
        anyhow::Error,
    > {
        const MAX_MEM_CACHE: u32 = 10_000_000;

        #[cfg(feature = "redb")]
        let db = Storage::new_with_memory_limit(
            &config.db_dir(),
            config.effective_memory_limit_bytes(
                crate::contract::storages::redb::PAGE_CACHE_FALLBACK_TOTAL_RAM_BYTES,
            ),
        )
        .await?;
        #[cfg(all(feature = "sqlite", not(feature = "redb")))]
        let db = Storage::new(&config.db_dir()).await?;
        let state_store = StateStore::new(db.clone(), MAX_MEM_CACHE).unwrap();
        // Standalone executor: no pool, so its ContractStore owns a fresh
        // (unshared) instance index.
        let (contract_store, delegate_store, secret_store) =
            Self::get_runtime_stores(config, db, None)?;

        Ok((contract_store, delegate_store, secret_store, state_store))
    }

    /// Create only the Runtime stores (contract, delegate, secrets) without StateStore.
    /// Used by RuntimePool to create executors that share a StateStore.
    /// The Storage (ReDb) is shared across all stores for index persistence.
    ///
    /// `shared_contract_index` is `Some` for pool executors so every executor's
    /// `ContractStore` shares one live `ContractInstanceId -> CodeHash` map
    /// (#4218); `None` for standalone executors, which get a fresh index.
    pub(crate) fn get_runtime_stores(
        config: &Config,
        db: Storage,
        shared: Option<SharedStores>,
    ) -> Result<(ContractStore, DelegateStore, SecretsStore), anyhow::Error> {
        // Tell the conformance machinery where contract WASM lives. Shadow-mode
        // probing replays captured samples against the real contract, and the only
        // component that knows the path is the one building the store. Idempotent and
        // free when capture is off: nothing reads it unless a probe runs.
        crate::conformance::capture::set_contract_store(config.contracts_dir());

        let (contract_store, delegate_store) = match shared {
            // Pool executors: adopt the node's shared indexes AND byte caches, so
            // one contract/delegate registered anywhere is visible everywhere and
            // the node holds ONE copy of each WASM blob rather than `pool_size`
            // copies (#4218 for the index, #5268 for the byte cache).
            Some(shared) => (
                ContractStore::new_with_shared(
                    config.contracts_dir(),
                    db.clone(),
                    shared.contract_index,
                    shared.contract_code,
                )?,
                DelegateStore::new_with_shared(
                    config.delegates_dir(),
                    db.clone(),
                    shared.delegate_index,
                    shared.delegate_code,
                    shared.clean_delegate_tmp_records,
                )?,
            ),
            // Standalone / mock executors own their state.
            None => (
                ContractStore::new(
                    config.contracts_dir(),
                    SOURCE_CODE_CACHE_MAX_BYTES,
                    db.clone(),
                )?,
                DelegateStore::new(
                    config.delegates_dir(),
                    SOURCE_CODE_CACHE_MAX_BYTES,
                    db.clone(),
                )?,
            ),
        };
        // Thread the operator-configured per-user secret quota (#4561, P5 of
        // #4381) into the store at construction. `0` = disabled (the default).
        // Every pooled executor passes the SAME limit (same Config), while the
        // per-user byte counters they enforce against live in the process-global
        // tracker inside SecretsStore — so accounting is shared even though each
        // executor builds its own store.
        let secret_store = SecretsStore::new(config.secrets_dir(), config.secrets.clone(), db)?
            .with_user_quota(config.per_user_secret_quota_bytes)
            .with_local_delegate_quota(config.local_delegate_secret_quota_bytes);

        Ok((contract_store, delegate_store, secret_store))
    }

    pub fn get_subscription_info(&self) -> Vec<crate::message::SubscriptionInfo> {
        let mut subscriptions = Vec::new();
        for (instance_id, client_list) in &self.update_notifications {
            for entry in client_list {
                subscriptions.push(crate::message::SubscriptionInfo {
                    instance_id: *instance_id,
                    client_id: entry.client_id,
                    last_update: None,
                });
            }
        }
        subscriptions
    }
}

/// Test fixtures for creating contract-related test data.
///
/// These helpers make it easier to write unit tests for contract module code
/// by providing convenient constructors for common types.
#[cfg(test)]
pub(crate) mod test_fixtures {
    use freenet_stdlib::prelude::*;

    /// Create a test contract key with arbitrary but consistent data
    pub fn make_contract_key() -> ContractKey {
        let code = ContractCode::from(vec![1, 2, 3, 4, 5, 6, 7, 8]);
        let params = Parameters::from(vec![10, 20, 30, 40]);
        ContractKey::from_params_and_code(&params, &code)
    }

    /// Create a test contract key with custom code bytes
    pub fn make_contract_key_with_code(code_bytes: &[u8]) -> ContractKey {
        let code = ContractCode::from(code_bytes.to_vec());
        let params = Parameters::from(vec![10, 20, 30, 40]);
        ContractKey::from_params_and_code(&params, &code)
    }

    /// Create a test wrapped state from raw bytes
    pub fn make_state(data: &[u8]) -> WrappedState {
        WrappedState::new(data.to_vec())
    }

    /// Create test parameters from raw bytes
    pub fn make_params(data: &[u8]) -> Parameters<'static> {
        Parameters::from(data.to_vec())
    }

    /// Create a test state delta from raw bytes
    pub fn make_delta(data: &[u8]) -> StateDelta<'static> {
        StateDelta::from(data.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The operator's `local-delegate-secret-quota` (including `0`, which
    /// disables it) reaches the secrets store the runtime builds. Fails if the
    /// builder call is dropped from `get_runtime_stores`.
    #[tokio::test]
    async fn configured_local_delegate_secret_quota_reaches_the_runtime_store() {
        use crate::config::{ConfigArgs, ConfigPathsArgs};
        for configured in [Some(0u64), Some(12_345_678), None] {
            let temp = tempfile::tempdir().unwrap();
            let args = ConfigArgs {
                mode: Some(crate::local_node::OperationMode::Local),
                config_paths: ConfigPathsArgs {
                    config_dir: Some(temp.path().to_path_buf()),
                    data_dir: Some(temp.path().to_path_buf()),
                    log_dir: Some(temp.path().to_path_buf()),
                },
                local_delegate_secret_quota_bytes: configured,
                ..Default::default()
            };
            let config = args.build().await.unwrap();
            let db_dir = temp.path().join("test-db");
            std::fs::create_dir_all(&db_dir).unwrap();
            let db = crate::contract::storages::Storage::new(&db_dir)
                .await
                .unwrap();
            let (_, _, secrets) =
                Executor::<Runtime>::get_runtime_stores(&config, db, None).unwrap();
            assert_eq!(
                secrets.local_delegate_quota_limit_bytes(),
                configured
                    .unwrap_or(crate::wasm_runtime::DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES),
                "configured {configured:?}"
            );
        }
    }

    /// The per-executor byte budgets stay within their documented clamps, and the
    /// aggregate of EVERY declared cache ceiling stays a safe fraction of the
    /// node's memory — on a production gateway AND on a peer running under a
    /// 2 GiB `MemoryMax` (older service units, and small hosts).
    ///
    /// REGRESSION (issue #5268 defect 3): this test previously modelled only a
    /// 7600 MiB gateway and multiplied the per-executor budgets by a hardcoded
    /// worst-case pool size, so it never asked what a 2 GiB peer commits. It
    /// commits ~2.9 GiB: 16 workers (a 20-core laptop, since `MemoryMax` does not
    /// constrain CPU count) × (32 MiB summary + 64 MiB delta) = 1.5 GiB, plus
    /// 256 MiB + 64 MiB of module cache, plus redb's uncounted 1 GiB default page
    /// cache — against a 2 GiB hard limit. Nothing in the code composed the
    /// CPU-derived multiplier against the memory limit.
    #[test]
    fn cache_byte_budgets_are_aggregate_safe() {
        let summary = summary_cache_budget_bytes();
        let delta = delta_cache_budget_bytes();
        assert!(
            (CACHE_ABSOLUTE_FLOOR_BYTES..=SUMMARY_CACHE_MAX_BYTES).contains(&summary),
            "summary budget {summary} must be within \
             [{CACHE_ABSOLUTE_FLOOR_BYTES}, {SUMMARY_CACHE_MAX_BYTES}]"
        );
        assert!(
            (CACHE_ABSOLUTE_FLOOR_BYTES..=DELTA_CACHE_MAX_BYTES).contains(&delta),
            "delta budget {delta} must be within \
             [{CACHE_ABSOLUTE_FLOOR_BYTES}, {DELTA_CACHE_MAX_BYTES}]"
        );

        // Worst case is the MAXIMUM pool size, because every per-executor budget
        // is multiplied by it.
        const MAX_POOL_SIZE: usize = 16;
        // A 2 GiB systemd `MemoryMax`: the value older service units set (87.5%
        // of peers reported it) and the floor small hosts still get.
        let peer_limit: usize = 2 * 1024 * 1024 * 1024;
        // Reference gateway RAM (7600 MiB ≈ 7.42 GiB; 7_600 * 1024 * 1024 is
        // 7600 MiB, not 7.6 GiB).
        let gateway_limit: usize = 7_600 * 1024 * 1024;

        // A 1 GiB VPS is the smallest limit at which the node's own floors still
        // leave room; below that the pre-existing 64 MiB module-cache MINIMUM
        // dominates any budget this PR composes (see the small-host note below).
        let small_vps: usize = 1024 * 1024 * 1024;

        for (label, limit) in [
            ("1 GiB VPS", small_vps),
            ("2 GiB peer", peer_limit),
            ("gateway", gateway_limit),
        ] {
            for pool_size in [1, 4, MAX_POOL_SIZE] {
                let total = declared_cache_ceiling(limit, pool_size);
                assert!(
                    total <= limit / 2,
                    "{label} with {pool_size} workers declares {total} bytes of cache \
                     ceiling, which must stay under half its {limit}-byte limit"
                );
            }
        }
    }

    /// `declared_cache_ceiling` must keep naming EVERY declared ceiling.
    ///
    /// The bound it feeds is an inequality, so dropping a term does not
    /// necessarily break it — at the 2 GiB / 16-worker shape the total sits at
    /// roughly 45% of the limit, with room to lose a 256 MiB term and still pass.
    /// That is exactly how the original version of this test came to omit the
    /// Store arena and the per-executor source-byte caches while its doc comment
    /// claimed to sum "every declared ceiling" (#5268 review, Must Fix 2).
    ///
    /// So pin the composition itself: every budget that consumes node memory has
    /// to appear in the sum, and a new one is added here at the same time it is
    /// added there.
    #[test]
    fn declared_cache_ceiling_names_every_budget() {
        // ONE GIB, FOUR WORKERS: a representative host, and the same figures
        // the aggregate-safety test uses.
        const ONE_GIB: usize = 1024 * 1024 * 1024;
        let terms = declared_cache_ceiling_terms(ONE_GIB, 4);
        let labels: Vec<&str> = terms.iter().map(|(label, _)| *label).collect();

        for required in [
            // per-executor, multiplied by the pool
            "summary_budget_for",
            "store_arena_budget_for",
            // node-wide
            "pool_delta_budget_for",
            "DELEGATE_STORE_ARENA_BYTES",
            "budget_for_ram",
            "DELEGATE_MODULE_CACHE_BUDGET_DIVISOR",
            "SOURCE_CODE_CACHE_MAX_BYTES",
            "interest_delta_budget_for",
            "page_cache_size_for",
            "parked_budget_for",
            "QUIC_INGRESS_QUEUE_BYTES",
            "INCOMING_BUFFER_TOTAL_BYTES",
            "delegate_context_budget_for",
        ] {
            assert!(
                labels.contains(&required),
                "declared_cache_ceiling must include `{required}` in the aggregate \
                 it claims to sum; without it the bound passes while measuring less \
                 than the node actually commits. Summed: {labels:?}"
            );
        }

        // THE PER-EXECUTOR TERMS MUST CARRY THE POOL MULTIPLICATION, measured
        // rather than matched. This used to assert the source text contained
        // `pool_size * (summary + delta + arena)`, which is a true statement
        // about characters and says nothing about the number returned: the same
        // class of defect as the sibling guard's `body.contains(name)`. That
        // product IS #5268's defect 3 -- the node commits `pool_size` copies
        // while the ceiling declares one -- so it is worth checking as
        // arithmetic.
        //
        // NOT "doubling the pool doubles the term". These two budget
        // functions take `pool_size` THEMSELVES and split an envelope by it,
        // then clamp, so the per-executor figure shrinks as the pool grows and
        // the product is deliberately not linear. An earlier version
        // of this assertion demanded exact doubling and failed on real values,
        // which is the right way round for a guess to be wrong.
        //
        // WHAT THIS CATCHES, stated so nobody reads it as stronger than it is:
        // the multiplication being dropped, or applied to the wrong term. It
        // does NOT independently verify the budget functions themselves; each
        // has its own tests, and re-deriving them here would only prove this
        // test agrees with itself.
        const POOL: usize = 4;
        let terms = declared_cache_ceiling_terms(ONE_GIB, POOL);
        let value = |terms: &[(&str, usize)], label: &str| -> usize {
            terms
                .iter()
                .find(|(l, _)| *l == label)
                .map(|(_, bytes)| *bytes)
                .unwrap_or_else(|| panic!("`{label}` must be a summed term"))
        };
        // The delegate executor (`PooledDelegateRunner`) is outside the pool
        // and has its own fixed arena, checked below.
        for (label, per_executor, executors) in [
            (
                "summary_budget_for",
                summary_budget_for(ONE_GIB, POOL),
                POOL,
            ),
            (
                "store_arena_budget_for",
                crate::wasm_runtime::engine::store_arena_budget_for(ONE_GIB, POOL),
                POOL,
            ),
        ] {
            assert_eq!(
                value(&terms, label),
                executors * per_executor,
                "`{label}` is PER-EXECUTOR, so the aggregate must count \
                 {executors} of them at pool size {POOL}. Declaring fewer copies \
                 of a budget than the node commits is #5268's defect 3, and it \
                 hides memory from the aggregate-safety checks"
            );
        }

        assert_eq!(
            value(&terms, "DELEGATE_STORE_ARENA_BYTES"),
            crate::wasm_runtime::DELEGATE_STORE_ARENA_BYTES,
            "the node's one delegate executor has its own Store, with a fixed \
             arena budget outside the pool's; it must be counted once"
        );

        // THE THREE TERMS NOTHING ELSE CHECKS. The non-zero check in the
        // sibling guard is a FLOOR, not a value: drop the `2 *` from
        // `source_code` and a declared 20 MiB term halves while every guard
        // stays green. The direction is what makes that worth an assertion
        // rather than a note -- the margin tests are inequalities, and
        // UNDER-declaring satisfies an inequality more easily, so the failure
        // is memory the aggregate-safety checks silently stop counting. That
        // is the hazard this whole change is about, arriving through the guard
        // built for it.
        assert_eq!(
            value(&terms, "SOURCE_CODE_CACHE_MAX_BYTES"),
            2 * SOURCE_CODE_CACHE_MAX_BYTES as usize,
            "there are TWO source-WASM byte caches (#5268 made them node-wide \
             and shared); declaring one is declaring half the memory the node \
             commits"
        );
        assert_eq!(
            value(&terms, "DELEGATE_MODULE_CACHE_BUDGET_DIVISOR"),
            crate::wasm_runtime::budget_for_ram(ONE_GIB)
                / crate::wasm_runtime::DELEGATE_MODULE_CACHE_BUDGET_DIVISOR,
            "the delegate module cache is a fixed fraction of the contract \
             module cache; it has no budget function of its own, so nothing \
             else pins this term"
        );
        #[cfg(feature = "redb")]
        assert_eq!(
            value(&terms, "page_cache_size_for"),
            crate::contract::storages::redb::page_cache_size_for(ONE_GIB),
            "the redb page cache must be declared at its real size"
        );
        #[cfg(not(feature = "redb"))]
        assert_eq!(
            value(&terms, "page_cache_size_for"),
            0,
            "without the `redb` feature there is no page cache to declare, and \
             the label is kept only so the discovery guard does not demand a \
             NOT_SUMMED entry that is wrong in the default build"
        );

        // ...and the node-wide ones must NOT be multiplied. Over-declaring
        // makes the aggregate-safety checks fail on hosts that actually fit:
        // wrong in the safe direction, still wrong.
        for (label, node_wide) in [
            (
                "budget_for_ram",
                crate::wasm_runtime::budget_for_ram(ONE_GIB),
            ),
            (
                "interest_delta_budget_for",
                crate::ring::interest::interest_delta_budget_for(ONE_GIB),
            ),
            (
                "parked_budget_for",
                crate::contract::delegate_park::parked_budget_for(ONE_GIB),
            ),
            (
                "QUIC_INGRESS_QUEUE_BYTES",
                crate::transport::demux::QUIC_INGRESS_QUEUE_BYTES,
            ),
            (
                "INCOMING_BUFFER_TOTAL_BYTES",
                crate::transport::quic::config::INCOMING_BUFFER_TOTAL_BYTES as usize,
            ),
            (
                "delegate_context_budget_for",
                crate::wasm_runtime::delegate_context_budget_for(ONE_GIB),
            ),
            (
                "pool_delta_budget_for",
                pool_delta_budget_for(ONE_GIB, POOL),
            ),
        ] {
            assert_eq!(
                value(&terms, label),
                node_wide,
                "`{label}` is NODE-WIDE, one per node and shared by every \
                 executor, so the aggregate must count it once"
            );
        }

        // At a shape where the delta cap binds, the ceiling declares the capped
        // figure, not the pool times the per-executor one.
        assert_eq!(
            value(
                &declared_cache_ceiling_terms(125 * ONE_GIB, 15),
                "pool_delta_budget_for"
            ),
            POOL_DELTA_CACHE_MAX_BYTES
        );
    }

    /// The margin the aggregate passes by, asserted rather than assumed.
    ///
    /// WHY THIS EXISTS AS ITS OWN TEST. `cache_byte_budgets_are_aggregate_safe`
    /// asserts `total <= limit / 2` and says nothing about by how much — so
    /// "we fixed the over-commit" and "we fixed it with under one percent to
    /// spare" are indistinguishable from its output, and they call for very
    /// different decisions about the next budget anyone adds.
    ///
    /// Adding `MAX_PARKED_BYTES` to the sum put a 1 GiB host at 566,231,032
    /// against a 536,870,912 half-limit; RAM-scaling it via `parked_budget_for`
    /// brought that under. The margin left is small, and the next term added to
    /// this sum on a 1 GiB host will very likely exceed it — which is the point
    /// of printing the number in the failure rather than leaving whoever adds
    /// it to discover the ceiling by tripping the other test.
    ///
    /// 4 workers is the binding shape: fewer means smaller per-executor terms,
    /// more means each shrinks again, so the worst case is in the middle.
    #[test]
    fn the_aggregate_margin_on_a_small_host_is_stated_not_assumed() {
        let one_gib: usize = 1024 * 1024 * 1024;
        let half = one_gib / 2;
        let total = declared_cache_ceiling(one_gib, 4);
        let margin = half.saturating_sub(total);
        assert!(
            total <= half,
            "a 1 GiB host with 4 workers declares {total} bytes against a \
             {half}-byte half-limit — over by {}. This is the shape that was \
             already over-committed before `MAX_PARKED_BYTES` was summed",
            total.saturating_sub(half)
        );
        // Deliberately loose: this pins that a margin was MEASURED, not a
        // particular value, so retuning any term moves it without a spurious
        // failure. What it forbids is the margin silently reaching zero.
        assert!(
            margin > 0,
            "the aggregate now fits EXACTLY, with no headroom at all on a 1 GiB \
             host. The next budget added to `declared_cache_ceiling` puts it \
             over"
        );
        println!(
            "1 GiB / 4 workers: declared {total}, half-limit {half}, margin {margin} bytes ({:.2}%)",
            (margin as f64 / half as f64) * 100.0
        );
    }

    /// What follows `const ` in a module-scope constant declaration of any
    /// visibility (`const`, `pub const`, `pub(crate)`, `pub(super)`,
    /// `pub(in some::path)`), or `None` for any other line.
    fn const_declaration(line: &str) -> Option<&str> {
        let rest = match line.strip_prefix("pub") {
            None => line,
            Some(after) => match after.strip_prefix('(') {
                Some(inner) => inner.split_once(')')?.1.strip_prefix(' ')?,
                None => after.strip_prefix(' ')?,
            },
        };
        rest.strip_prefix("const ")
    }

    #[test]
    fn const_declaration_reads_every_visibility() {
        for (line, want) in [
            ("const A_BYTES: usize = 1;", Some("A_BYTES: usize = 1;")),
            ("pub const A_BYTES: usize = 1;", Some("A_BYTES: usize = 1;")),
            (
                "pub(crate) const A_BYTES: usize = 1;",
                Some("A_BYTES: usize = 1;"),
            ),
            (
                "pub(super) const A_BYTES: usize = 1;",
                Some("A_BYTES: usize = 1;"),
            ),
            (
                "pub(in crate::transport) const A_BYTES: usize = 1;",
                Some("A_BYTES: usize = 1;"),
            ),
            ("    const A_BYTES: usize = 1;", None),
            ("pub fn a_bytes() -> usize {", None),
            ("pub(crate) static A_BYTES: usize = 1;", None),
        ] {
            assert_eq!(const_declaration(line), want, "{line:?}");
        }
    }

    /// The other half of `declared_cache_ceiling_names_every_budget`, and the
    /// half that was missing: that one catches a summed budget being REMOVED;
    /// this one catches a new one being ADDED and not summed.
    ///
    /// WHY THE SIBLING COULD NOT DO IT, in the form it had when this test was
    /// written. It scraped its own source with `include_str!` and was
    /// scrupulously defended against every vacuity mode its author
    /// anticipated: anchor uniqueness, a required closing brace, a
    /// region-escape check. All of that was well built, and ALL OF IT IS GONE
    /// NOW, because the scrape it defended was itself the defect. Both guards
    /// read the labels of `declared_cache_ceiling_terms` today, so neither has
    /// an anchor to defend. This paragraph praised that machinery for one
    /// commit longer than the machinery existed.
    ///
    /// What survives is the reason the two tests are not redundant. That one
    /// validates a HARDCODED LIST of names. Its doc said
    /// "every budget that consumes node memory has to appear in the sum, and a
    /// new one is added here at the same time it is added there" — which is an
    /// honour-system requirement written as though it were a check. A ninth
    /// budget (`MAX_PARKED_BYTES`, #5544) was added, was not summed, and the
    /// guard had no way to fail. At the time `resident_overhead_budget_for`
    /// derived the hosting budget as a residual from this figure, so hosting
    /// was treating 64 MiB already committed to parked delegates as free.
    /// (Since #5647 that budget is its own share of the memory limit, and this
    /// sum is test-only; a missing term is now memory the aggregate-safety
    /// tests never see.)
    ///
    /// So this DISCOVERS budgets instead of listing them. Anything it finds is
    /// either in the sum, or in `NOT_SUMMED` with a reason — an exclusion
    /// becomes a visible decision rather than an omission. And every
    /// `NOT_SUMMED` entry must still be discoverable, so the table cannot rot
    /// into a list of names that no longer exist.
    ///
    /// DISCOVERY RULES, and the residual that remains after them.
    ///
    ///  1. Module-scope (column 0) `const NAME: usize` where `NAME` ends in
    ///     `_BYTES`. Column 0 is principled rather than convenient: a budget
    ///     this function could reference must be at module scope, so a
    ///     function-local or test-local constant cannot be one.
    ///  2. Every `fn *_budget_for(`.
    ///  3. Every `fn` whose FIRST PARAMETER is `total_ram:` or
    ///     `memory_limit:`, because a function that sizes something from node
    ///     memory takes node memory as its input.
    ///
    /// RULE 3 EXISTS BECAUSE THIS RUSTDOC USED TO CLAIM SOMETHING FALSE. It
    /// said differently-named budget functions "are held by the sibling test's
    /// explicit list, which is why both tests exist" — that the two guards
    /// caught opposite things. They did not. That list is hardcoded names, so
    /// it holds the ones that exist and cannot hold a new one, and a
    /// differently-named budget function passed BOTH tests. A doc asserting
    /// coverage that was never executed, inside the test whose subject is docs
    /// asserting coverage that was never executed.
    ///
    /// Broadening rule 2 to `fn *_for(` was MEASURED rather than assumed: 42
    /// names, 6 of them budgets. Thirty-six exclusions is a table nobody reads,
    /// so rule 3 was used instead — it found 10 and needed 3 new exclusions,
    /// one of which (`wasmtime_cache_size_for_ram`) is a genuine RAM-derived
    /// budget that simply lives on disk.
    ///
    /// RESIDUAL, stated rather than closed: a budget function taking node
    /// memory under some OTHER parameter name (`ram`, `limit`, `bytes`) is
    /// caught by none of the three. Narrower than what rule 3 closed, but real
    /// — do not read the three rules as exhaustive.
    ///
    /// WHAT IT ASKS, and what it used to ask instead. It reads the LABELS of
    /// `declared_cache_ceiling_terms`, so "is this budget in the aggregate?" is
    /// answered by the slice the total is summed from. It used to ask whether
    /// the budget's name appeared anywhere in the scraped text of
    /// `declared_cache_ceiling`, which is a different question with the same
    /// answer most of the time: deleting `+ parked` from the sum while leaving
    /// `let parked = parked_budget_for(memory_limit);` above it compiles, and
    /// this guard stayed GREEN. That is the very defect the change leads with
    /// ("a budget that exists and is not in the aggregate") reproduced one
    /// level up as "a budget that is COMPUTED and not summed", inside the guard
    /// written to catch it. Found in review, not by this test.
    ///
    /// FALSIFY three ways, all verified by doing them:
    ///  * add a tenth module-scope `*_BYTES` constant anywhere under
    ///    `crates/core/src` without summing it or listing it below;
    ///  * delete a `(label, value)` entry from `declared_cache_ceiling_terms`
    ///    while leaving its `let` binding in place — the case the old scrape
    ///    could not see;
    ///  * keep the label and zero its value, which is the same hole one
    ///    indirection later and is why the non-zero check exists.
    #[test]
    fn declared_cache_ceiling_discovers_every_budget() {
        /// Budgets deliberately NOT in the aggregate, each with the reason.
        /// Adding a name here is a decision someone has to write down.
        const NOT_SUMMED: &[(&str, &str)] = &[
            // Clamps and fallbacks consumed INSIDE a summed budget function.
            // Summing them as well would double-count.
            (
                "ALLOWANCE_BYTES",
                "rate limit on punch bytes sent per minute, not memory",
            ),
            (
                "IP_ALLOWANCE_BYTES",
                "rate limit on punch bytes sent per minute, not memory",
            ),
            (
                "NODE_ALLOWANCE_BYTES",
                "rate limit on punch bytes sent per minute, not memory",
            ),
            ("SUMMARY_CACHE_MIN_BYTES", "clamp inside summary_budget_for"),
            ("SUMMARY_CACHE_MAX_BYTES", "clamp inside summary_budget_for"),
            (
                "SUMMARY_CACHE_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for summary_budget_for",
            ),
            ("DELTA_CACHE_MIN_BYTES", "clamp inside delta_budget_for"),
            ("DELTA_CACHE_MAX_BYTES", "clamp inside delta_budget_for"),
            (
                "POOL_DELTA_CACHE_MAX_BYTES",
                "clamp inside pool_delta_budget_for",
            ),
            (
                "CACHE_ABSOLUTE_FLOOR_BYTES",
                "floor shared by the clamps above",
            ),
            (
                "STORE_ARENA_MIN_BYTES",
                "clamp inside store_arena_budget_for",
            ),
            (
                "STORE_ARENA_MAX_BYTES",
                "clamp inside store_arena_budget_for",
            ),
            (
                "STORE_ARENA_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for store_arena_budget_for",
            ),
            ("PAGE_CACHE_MIN_BYTES", "clamp inside page_cache_size_for"),
            ("PAGE_CACHE_MAX_BYTES", "clamp inside page_cache_size_for"),
            (
                "PAGE_CACHE_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for page_cache_size_for",
            ),
            (
                "INTEREST_DELTA_CACHE_MIN_BYTES",
                "clamp inside interest_delta_budget_for",
            ),
            (
                "INTEREST_DELTA_CACHE_MAX_BYTES",
                "clamp inside interest_delta_budget_for",
            ),
            (
                "INTEREST_DELTA_CACHE_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for interest_delta_budget_for",
            ),
            (
                "PEER_INTEREST_HASH_CACHE_MAX_BYTES",
                "digest-first Interests hash cache (#5157), flat 2 MiB ceiling at any host size (like VERDICT_CACHE_MAX_BYTES), so there is no host-size scaling to sum and LRU eviction fails safe to InterestsRequest",
            ),
            (
                "PENDING_RESULTS_MAX_BYTES",
                "session actor's recent operation results, one flat 2 MiB ceiling per node at any host size (like VERDICT_CACHE_MAX_BYTES); a 1 GiB host with 4 workers has almost none of the half-limit left (`the_aggregate_margin_on_a_small_host_is_stated_not_assumed` prints it), so summing it means shrinking another budget first",
            ),
            (
                "BROADCAST_COALESCE_MAX_BYTES",
                "leading-edge BroadcastStateChange coalescer buffer in p2p_protoc, flat 2 MiB ceiling across buffered states (like VERDICT_CACHE_MAX_BYTES); exceeding the cap flushes the incoming or growing update immediately",
            ),
            (
                "VERSION_PROBE_MAX_BYTES",
                "transient read cap on one `/v1/version` probe response in the `freenet://` link handler, which runs in the `freenet open` CLI or the macOS tray/wrapper process, never in the node",
            ),
            (
                "SMALL_LEG_BYTES",
                "per-leg size cutoff for the broadcast budget's small-leg fast path (#6841), an admission threshold on egress, not memory",
            ),
            (
                "MIN_DEFAULT_MODULE_CACHE_BUDGET_BYTES",
                "clamp inside budget_for_ram",
            ),
            (
                "MAX_DEFAULT_MODULE_CACHE_BUDGET_BYTES",
                "clamp inside budget_for_ram",
            ),
            (
                "FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for budget_for_ram",
            ),
            // A SEPARATE ROW BECAUSE IT IS A SEPARATE CONSTANT. Discovery
            // collapses names into a `BTreeSet<String>`, so a second
            // module-scope `FALLBACK_TOTAL_RAM_BYTES` was silently covered by
            // the row above, which describes a different constant in a
            // different module. Both really are RAM fallbacks, so it was
            // benign, but one row standing for two things means the reason
            // text is accurate for only one of them -- and this table's whole
            // design is that an exclusion is a decision someone wrote down.
            // The park constant is renamed to match every sibling's
            // convention (`SUMMARY_CACHE_`, `PAGE_CACHE_`, `STORE_ARENA_`).
            (
                "PARKED_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for parked_budget_for",
            ),
            (
                "DELEGATE_CONTEXT_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for delegate_context_budget_for",
            ),
            (
                "MIN_DELEGATE_CONTEXT_BYTES",
                "clamp inside delegate_context_budget_for",
            ),
            (
                "MAX_DELEGATE_CONTEXT_BYTES",
                "clamp inside delegate_context_budget_for",
            ),
            (
                "CGROUP_UNLIMITED_THRESHOLD_BYTES",
                "sentinel for reading the cgroup limit, not a budget",
            ),
            (
                "contract_arena_envelope",
                "consumed inside store_arena_budget_for (the RAM share less the \
                 delegate executor's fixed arena), which is summed",
            ),
            ("MAX_PARKED_BYTES", "clamp inside parked_budget_for"),
            ("MIN_PARKED_BYTES", "clamp inside parked_budget_for"),
            (
                "ELEMENT_OVERHEAD_BYTES",
                "per-element overhead CHARGED AGAINST the park budget, which is summed \
                 via parked_budget_for",
            ),
            // Per-request / per-message limits. Bounded and released within one
            // operation, so they are not memory the node holds resident.
            ("MAX_EVIDENCE_INPUT_BYTES", "per-request input limit"),
            ("MAX_IMPORT_BUNDLE_BYTES", "per-request import limit"),
            (
                "MAX_MODULE_BYTES",
                "input size limit on WASM code offered for compilation, not retained \
                 memory; the compiled result is held in the module caches, which are \
                 budgeted",
            ),
            (
                "MAX_FUNCTION_BODY_BYTES",
                "input shape limit on one function in WASM code offered for compilation, \
                 not retained memory",
            ),
            (
                "MAX_DIAGNOSTIC_BYTES",
                "length cut applied to a parser or compiler error text before it is kept \
                 or logged; it bounds the entries of the compile-refusal cache, whose \
                 total is the next two rows",
            ),
            (
                "VERDICT_ENTRY_MAX_BYTES",
                "largest entry of the compile-refusal cache (key, expiry, refusal, cut \
                 text); with the entry capacity it gives the row below",
            ),
            (
                "VERDICT_CACHE_MAX_BYTES",
                "the compile-refusal cache at its entry capacity, under 2 MiB per backend \
                 engine (contract + delegate, 4,096 entries each cut to a few hundred \
                 bytes), so there is no host-size scaling to sum; pinned by \
                 the_largest_entry_fits_the_byte_bound",
            ),
            (
                "LEGACY_RECORD_BYTES",
                "size of one record in the previous format of the compile-accepted file, \
                 used to read it; not memory held",
            ),
            (
                "MAX_THREADS_DATA_FLOOR_BYTES",
                "memory limit given to a separate compile-check process, not node memory; the node-side figure is reserved from the service memory limit, less the node's current resident memory and the other reservations, by compile_worker::budget, which keeps the whole service under 90% of it",
            ),
            (
                "DEFAULT_DATA_CEILING_BYTES",
                "the most memory one compile-check process is given; see MAX_THREADS_DATA_FLOOR_BYTES",
            ),
            (
                "usable",
                "90% of the service memory limit: the share that the node and the compile-check processes together may reach (compile_worker::caps); the memory term for the compile-check processes, held by separate processes and not by node caches",
            ),
            (
                "available",
                "what a new compile-check reservation can still take: usable, less the node's resident memory and the reservations held (compile_worker::caps, enforced by compile_worker::budget); not a node cache budget",
            ),
            (
                "MAX_REASON_BYTES",
                "length cap on the reason text in one compile-check reply, not a memory budget",
            ),
            (
                "MAX_REQUEST_WASM_BYTES",
                "the node's module size limit applied to one compile-check request, not a memory budget",
            ),
            (
                "MAX_RESPONSE_BYTES",
                "largest compile-check reply frame, not a memory budget",
            ),
            (
                "REQUEST_HEADER_BYTES",
                "fixed size of a compile-check request header, not a memory budget",
            ),
            (
                "STDERR_TAIL_BYTES",
                "last bytes kept of a compile-check process's error output, per run",
            ),
            (
                "MAX_PREFIX_BYTES",
                "bytes skipped before a reply in test launchers only",
            ),
            (
                "HEADER_BYTES",
                "fixed size of the accepted-modules file header, not a memory budget",
            ),
            (
                "RECORD_BYTES",
                "fixed size of one accepted-modules file record, not a memory budget",
            ),
            (
                "MAX_FILE_BYTES",
                "largest accepted-modules file that is read (about 2 MiB), an on-disk bound",
            ),
            (
                "MAX_HOP_REPLY_BYTES",
                "size cap on one inter-delegate reply, held for one delegate \
                 iteration (or charged to the park budget, which is summed, while \
                 parked)",
            ),
            (
                "MAX_GUEST_ERROR_TEXT_BYTES",
                "length cap on one guest-supplied error or log string, not a memory budget",
            ),
            // Inbound stream reassembly is bounded per peer (stream count,
            // bytes, eviction; one budget shared by a peer's UDP connection
            // and QUIC path), not by a node memory budget: an explicit
            // exception to the rule that byte budgets join this aggregate
            // (`.claude/rules/bug-prevention-patterns.md`, recorded there
            // under "Recorded exception"). Node-wide it is at most the number
            // of peers times the per-peer allowance; node-wide fairness is
            // left to the transport redesign.
            (
                "MAX_STREAM_TOTAL_BYTES",
                "per-stream wire length limit; reassembly memory is bounded per \
                 peer, not by a node budget (see comment)",
            ),
            (
                "STREAM_ENVELOPE_MARGIN_BYTES",
                "term inside MAX_STREAM_TOTAL_BYTES",
            ),
            ("MAX_PULL_IMPORT_REQUEST_BYTES", "per-request limit"),
            ("MAX_PULL_STORE_BYTES", "per-user on-DISK quota, not RAM"),
            (
                "MAX_EXPORT_TOTAL_PLAINTEXT_BYTES",
                "per-export plaintext limit, streamed not retained",
            ),
            (
                "DEFAULT_PER_USER_SECRET_QUOTA_BYTES",
                "per-user on-DISK secret quota, not RAM",
            ),
            (
                "DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES",
                "per-delegate on-DISK secret quota, not RAM",
            ),
            (
                "MAX_KEY_REGISTRY_FILE_BYTES",
                "upper bound on the `.keys` file this code writes, not a resident budget",
            ),
            (
                "MAX_LEGACY_KEY_REGISTRY_FILE_BYTES",
                "per-read bound on one `.keys` file, held only while it is read",
            ),
            (
                "MAX_SECRET_KEY_BYTES",
                "per-call bound on a delegate secret key, not a resident budget",
            ),
            (
                "MAX_SECRET_VALUE_BYTES",
                "per-call bound on a delegate secret value, not a resident budget",
            ),
            (
                "PUT_TERMINAL_CAUSE_MAX_BYTES",
                "truncation limit for a log field",
            ),
            ("MIN_FULL_STATE_SAVING_BYTES", "threshold, not a budget"),
            (
                "MIN_BUCKET_CAPACITY_BYTES",
                "token-bucket floor, not a cache",
            ),
            (
                "PACED_TAKE_BYTES",
                "egress-cap take per datagram (a rate charge), not memory",
            ),
            (
                "PUNCH_BUDGET_BYTES",
                "native punch egress allowance per destination per minute (bytes sent), not memory",
            ),
            (
                "NODE_PUNCH_BUDGET_BYTES",
                "native punch egress allowance per node per minute (bytes sent), not memory",
            ),
            ("BLOOM_BYTES", "fixed size of one bloom filter"),
            (
                "CACHE_ENTRY_OVERHEAD_BYTES",
                "per-entry overhead CHARGED AGAINST the budgets above, not a budget",
            ),
            (
                "MAX_QUEUED_BYTES",
                "conformance-capture harness, not a node budget",
            ),
            (
                "MAX_BODY_BYTES",
                "per-request body limit on the native app grant routes; a request body is \
                 parsed and dropped, not retained",
            ),
            (
                "MAX_CLIENT_NAME_BYTES",
                "per-record length cap on a native app grant's display name, in a table \
                 bounded at MAX_NATIVE_GRANTS (64) rows; not a cache budget",
            ),
            // Outbound GET responses in flight (`node::outbound_budget`). A
            // node-wide bound on transfer memory, released as each stream
            // ends, NOT a cache. A recorded exception, not summed here and
            // not in `declared_caches_plus_hosting_budget_leave_room_for_the_runtime`
            // either: it is transient send memory held only while a response
            // is being sent, so the budget caps a worst case rather than
            // adding to a committed total, and its floor, which keeps a
            // multi-megabyte web app servable, does not fit the headroom of
            // the smallest hosts those two tests cover. Same kind of
            // exception as inbound reassembly (`MAX_STREAM_TOTAL_BYTES`
            // below). The hosting budget is its own share of the memory limit
            // and is not derived from this sum, so leaving this out does not
            // enlarge it. The oversize slot sits outside the budget by design
            // (`OVERSIZE_RESPONSE_MAX_BYTES`).
            (
                "outbound_payload_budget_for",
                "node-wide bound on outbound GET responses in flight; transfer memory \
                 released as streams end, not a cache (see comment)",
            ),
            (
                "for_memory_limit",
                "OutboundPayloadBudget constructor: outbound_payload_budget_for, see above",
            ),
            (
                "OVERSIZE_RESPONSE_MAX_BYTES",
                "size limit of the one oversize slot beside outbound_payload_budget_for, see above",
            ),
            (
                "OUTBOUND_PAYLOAD_BUDGET_MIN_BYTES",
                "clamp inside outbound_payload_budget_for",
            ),
            (
                "OUTBOUND_PAYLOAD_BUDGET_MAX_BYTES",
                "clamp inside outbound_payload_budget_for",
            ),
            (
                "OUTBOUND_PAYLOAD_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for outbound_payload_budget_for",
            ),
            // Chunked client requests still arriving. Transfer memory like the
            // outbound budget above: normally near zero, and dropped when a
            // request has taken `STREAM_TTL`. Not a cache, but its limit is
            // checked beside the summed budgets in
            // `declared_caches_plus_hosting_budget_leave_room_for_the_runtime`.
            (
                "chunk_reassembly_budget_for",
                "node-wide bound on unfinished chunked client requests; transfer \
                 memory, not a cache (see comment)",
            ),
            (
                "CHUNK_REASSEMBLY_MAX_BYTES",
                "clamp inside chunk_reassembly_budget_for",
            ),
            (
                "PER_CONNECTION_BYTES",
                "floor of, and one connection's limit within, chunk_reassembly_budget_for",
            ),
            (
                "PER_USER_MAX_BYTES",
                "one hosted user's limit within chunk_reassembly_budget_for",
            ),
            (
                "LARGEST_UPLOAD_BYTES",
                "floor of one hosted user's limit within chunk_reassembly_budget_for",
            ),
            // Functions.
            ("disk_budget_for", "DISK, not resident memory"),
            (
                "wasmtime_cache_size_for_ram",
                "wasmtime's ON-DISK compile cache; RAM-derived only so it cannot exceed \
                 the state budget, but not resident memory",
            ),
            (
                "combine_wasmtime_cache_size",
                "the RAM/disk combiner for that same on-disk cache",
            ),
            (
                "declared_cache_ceiling",
                "IS the sum; including it would be self-referential",
            ),
            (
                "declared_cache_ceiling_terms",
                "IS the sum's term list; including it would be self-referential",
            ),
            (
                "resident_overhead_budget_for",
                "the hosting budget: its own share of the memory limit since #5647, \
                 compared against this aggregate by the hosting-side safety test \
                 rather than summed into it",
            ),
            // FOUND BY WIDENING THE TYPE PREDICATE TO `u64`, which is the
            // point: this name existed for releases and this guard could not
            // see it. Correctly excluded, so nothing was wrong with the code
            // -- but "correctly excluded" was luck rather than a decision
            // until this row existed.
            // ---- Everything below became visible when the type predicate
            // widened to `u64`. All fourteen were legitimately excluded, which
            // is the point worth recording: nothing was WRONG, and none of it
            // was a decision anybody had written down. A guard that cannot see
            // a name cannot be said to have excluded it.
            //
            // Hosting-side terms. `resident_overhead_budget_for` and the hosting
            // state-byte budget are budgets of their own that the hosting-side
            // safety test adds to this aggregate; summing their constants here
            // would count them twice.
            (
                "MIN_RESIDENT_OVERHEAD_BUDGET_BYTES",
                "floor inside resident_overhead_budget_for, a hosting-side budget",
            ),
            (
                "MIN_DEFAULT_HOSTING_BUDGET_BYTES",
                "clamp inside the hosting state-byte budget, on the consumer side",
            ),
            (
                "MIN_STATE_DISK_FLOOR_BYTES",
                "minimum on-disk state floor when non-state disk usage exceeds disk_budget (#6636), not RAM",
            ),
            (
                "LEGACY_FLAT_HOSTING_BUDGET_BYTES",
                "migration sentinel for a pre-A2 pinned hosting budget (#4565), not a \
                 budget this node declares",
            ),
            // Clamps inside `wasmtime_cache_size_for_ram`, which is itself
            // excluded above as an ON-DISK cache.
            (
                "MIN_WASMTIME_CACHE_SIZE_BYTES",
                "clamp inside wasmtime_cache_size_for_ram, which is on-disk",
            ),
            (
                "MAX_WASMTIME_CACHE_SIZE_BYTES",
                "clamp inside wasmtime_cache_size_for_ram, which is on-disk",
            ),
            (
                "WASMTIME_CACHE_FALLBACK_TOTAL_RAM_BYTES",
                "RAM fallback for that same on-disk cache",
            ),
            // On-disk caps. RAM-derived in places, resident in none.
            (
                "DEFAULT_MAX_HOSTING_DISK_BYTES",
                "DISK cap for hosted contracts, not resident memory",
            ),
            (
                "DESKTOP_DEFAULT_MAX_HOSTING_DISK_BYTES",
                "DISK cap for hosted contracts on desktop peers, not resident memory",
            ),
            (
                "LEGACY_DEFAULT_MAX_HOSTING_DISK_BYTES",
                "old persisted DISK-cap default recognised on upgrade, not a budget",
            ),
            (
                "SHRINK_PACE_MIN_STEP_BYTES",
                "per-sweep step of a paced hosting shrink, on disk, not memory",
            ),
            (
                "SHRINK_PACE_MIN_FREE_DISK_BYTES",
                "free-DISK threshold below which a hosting shrink is not paced",
            ),
            (
                "WRITE_ADMISSION_HEADROOM_BYTES",
                "DISK pre-write admission headroom over the hosting disk budget, not memory",
            ),
            (
                "DEFAULT_MAX_TOTAL_SNAPSHOT_BYTES",
                "on-disk aggregate cap for delegate secret snapshots across all delegates/secrets, not resident memory",
            ),
            (
                "WEBAPP_CACHE_MAX_BYTES",
                "unpacked-webapp cache under the XDG CACHE dir; on disk, and by its own \
                 doc outside the node's disk accounting too, so it is not resident memory",
            ),
            (
                "MAX_UNPACKED_TOTAL_BYTES",
                "per-archive limit on one web-app unpack, written to disk; not a standing cache",
            ),
            (
                "MAX_UNPACKED_FILE_BYTES",
                "per-file limit within one web-app unpack, written to disk; not a standing cache",
            ),
            (
                "TAR_ENTRY_OVERHEAD_BYTES",
                "per-entry allowance used to derive the web-app decompressed-stream cap and \
                 charged per entry by the on-disk webapp cache; not resident memory",
            ),
            (
                "MAX_ARCHIVE_PATH_BYTES",
                "per-entry path-length limit in a web-app archive, not a memory budget",
            ),
            (
                "MAX_DECOMPRESSED_STREAM_BYTES",
                "per-unpack cap on a streaming decoder, transient and freed when the unpack ends",
            ),
            (
                "MAX_XZ_DECODER_MEM_BYTES",
                "per-unpack cap on liblzma decoder memory, transient and freed when the unpack ends",
            ),
            (
                "MAX_REWRITTEN_ASSET_BYTES",
                "per-request read bound for one .js or HTML file, transient",
            ),
            ("LOG_DIR_MAX_BYTES", "on-disk log rotation cap"),
            ("MIN_LOG_DIR_MAX_BYTES", "clamp for that log rotation cap"),
            (
                "MIN_COMPACTION_RECLAIM_BYTES",
                "threshold that decides whether redb compaction is worth running, not a budget",
            ),
            (
                "MIN_COMPACTION_FREE_DISK_BYTES",
                "minimum free disk headroom required before running redb startup compaction, not memory",
            ),
            (
                "MAX_COMPACTION_FREE_DISK_BYTES",
                "ceiling on free disk headroom required before running redb startup compaction, not memory",
            ),
            // Test-support harness, not a running node.
            (
                "STANDALONE_CONTRACT_STORE_BYTES",
                "conformance runtime-oracle harness store size, not a node budget",
            ),
            (
                "STANDALONE_DELEGATE_STORE_BYTES",
                "conformance runtime-oracle harness store size, not a node budget",
            ),
            // ---- Surfaced by the rebase onto main after #5730-#5802, each read
            // at its definition before being classified.
            (
                "pool_summary_budget_for",
                "the pool-shared summary cache (#5795), defined as \
                 summary_budget_for times the pool, which IS the summed term; \
                 summing it too would count that memory twice",
            ),
            (
                "delta_budget_for",
                "one executor's share of the pool-shared delta cache (#5795); \
                 pool_delta_budget_for, which IS the summed term, is this times \
                 the pool up to a cap, so summing it too would count that memory \
                 twice",
            ),
            (
                "HOSTED_ENTRY_BYTES",
                "per-contract charge INSIDE the hosting resident-overhead budget \
                 (#5647), a hosting-side budget the hosting safety test adds \
                 separately",
            ),
            (
                "PEER_INTEREST_ENTRY_BYTES",
                "per-record charge counted INTO the hosting resident-overhead \
                 budget (#5647), not a budget of its own",
            ),
            (
                "LEDGER_RECORD_BYTES",
                "per-record charge counted INTO the hosting resident-overhead \
                 budget, like PEER_INTEREST_ENTRY_BYTES",
            ),
            (
                "MAX_STORED_PARAMS_BYTES",
                "per-delegate cap on the parameters kept for lifecycle runs \
                 and read for node-started runs (#5616), a size limit on one \
                 entry rather than a cache budget. Stored in \
                 redb in the default build; the non-redb in-memory store can \
                 hold MAX_CAPABILITY_RECORDS of them",
            ),
            (
                "MAX_RESPONSE_BYTES",
                "CLI `report` command's read limit on one HTTP reply, not a node budget",
            ),
            (
                "CONTRACT_KEY_BYTES",
                "length of a contract id in the CLI `open` command's parser, not a budget",
            ),
            (
                "MAX_EVIDENCE_TEXT_BYTES",
                "conformance evidence field size limit, not a node memory budget",
            ),
            (
                "MAX_EVIDENCE_ENCODED_BYTES",
                "conformance evidence decode limit, not a node memory budget",
            ),
            (
                "DEFAULT_CANDIDATES_MAX_BYTES",
                "routing-dataset decision-line budget per run, written to DISK",
            ),
            (
                "PACE_BURST_BYTES",
                "routing-dataset write pacing burst, bytes written to DISK",
            ),
            (
                "DEFAULT_MAX_BYTES",
                "routing-dataset file size cap, on DISK",
            ),
            (
                "EVENT_BYTES",
                "compile-time size bound on one hierarchical-router struct; the \
                 router's whole working set is about 1.5 MB plus a per-peer level \
                 table, sized by its own published budget",
            ),
            (
                "PREPARED_BYTES",
                "compile-time size bound on one hierarchical-router struct",
            ),
            (
                "PEER_NODE_BYTES",
                "compile-time size bound on one hierarchical-router struct",
            ),
            (
                "LEVEL_BYTES",
                "compile-time size bound on one hierarchical-router struct",
            ),
            (
                "CONTRACT_NODE_BYTES",
                "compile-time size bound on one hierarchical-router struct",
            ),
            (
                "WAKE_DATAGRAM_BYTES",
                "egress-cap wake threshold for a QUIC datagram (a rate quantity), not memory",
            ),
            // A QUIC data path's flow-control windows are set per connection:
            // at the floor windows a path is charged its floor grant
            // (quic::budget::floor_grant), part of the path's fixed charge, and
            // growth above that comes from the node's buffer budget
            // (quic_buffer_budget_for, listed below). These are the bounds and
            // terms inside the two, not budgets of their own.
            (
                "floor_window_bytes",
                "the floor window of one QUIC connection, inside each data path's \
                 floor grant, which is per path and not in quic_buffer_budget_for",
            ),
            (
                "STAGING_BUFFER_OVERHEAD_BYTES",
                "the overhead charged per staging buffer of ONE QUIC stream \
                 (quic::path::inbound), against its connection's staging cap, \
                 inside the path's floor grant and its growth charged to \
                 quic_buffer_budget_for",
            ),
            (
                "INITIAL_RECEIVE_WINDOW_BYTES",
                "the window ONE QUIC connection starts with before a data path's \
                 meter raises it; part of the fixed charge per connection",
            ),
            (
                "MIN_WINDOW_BYTES",
                "floor of one QUIC connection's window, inside each data path's \
                 floor grant (per path, not in quic_buffer_budget_for)",
            ),
            (
                "MIN_WINDOW_SMALL_HOST_BYTES",
                "floor of one QUIC connection's window under 2 GiB, inside each \
                 data path's floor grant (per path, not in quic_buffer_budget_for)",
            ),
            (
                "MAX_WINDOW_BYTES",
                "the largest window one QUIC connection grows to; its growth above \
                 the floor grant is charged to quic_buffer_budget_for (per \
                 connection, not summed)",
            ),
            (
                "GAP_BYTES",
                "the charge per received gap of one QUIC connection, inside the \
                 path's floor grant and its growth charged to quic_buffer_budget_for",
            ),
            (
                "WAITING_SHORT_BYTES",
                "one waiting one-packet Short body on ONE QUIC data path, inside \
                 CONTROL_BUFFER_BYTES",
            ),
            (
                "CONTROL_BUFFER_BYTES",
                "the control and short buffers of one QUIC data path, inside its \
                 floor grant (per path, not in quic_buffer_budget_for)",
            ),
            (
                "INCOMING_BUFFER_BYTES",
                "quinn's buffer for ONE pending QUIC connection attempt, inside \
                 INCOMING_BUFFER_TOTAL_BYTES",
            ),
            // Measurements of QUIC connection terms (quic::config), inputs to
            // the per-path ceiling (memory gate M2, #5940), not ceilings
            // themselves. The quic::config module doc lists what was not
            // measured.
            (
                "QUIC_CONNECTION_FIXED_BYTES",
                "a measurement of one QUIC connection term (idle connection state, \
                 jemalloc-rounded on linux-gnu), not a ceiling; an input to the \
                 per-path ceiling (memory gate M2, #5940), plus the unmeasured terms \
                 in the quic::config module doc; a term inside \
                 QUIC_CONNECTION_CHARGE_BYTES, which the QUIC transport share sums",
            ),
            (
                "QUIC_ACK_TAIL_BYTES",
                "a measurement of one QUIC connection term (ACK-only records after \
                 the last ack-eliciting send), not a ceiling; the per-path ceiling \
                 (memory gate M2, #5940) must re-check it against quinn-proto's \
                 behaviour, plus the unmeasured terms in the quic::config module \
                 doc; a term inside QUIC_CONNECTION_CHARGE_BYTES, which the QUIC \
                 transport share sums",
            ),
            // Buffer-budget terms (#5940): the fixed charge per QUIC connection
            // and the node-wide budget for what scales with the windows. Both
            // are summed in the QUIC transport share
            // (`quic::config::quic_memory_ceiling_terms`, budget + cap x
            // (charge + floor grant)), which the aggregate test adds to these
            // caches and the hosting budget; the caches keep their own
            // half-of-memory rule here.
            (
                "QUIC_OPEN_STREAM_BYTES",
                "a measurement of one QUIC connection term (one open stream, both \
                 sides), not a ceiling; a term inside QUIC_CONNECTION_CHARGE_BYTES",
            ),
            (
                "QUIC_HANDSHAKE_PHASE_CHARGE_BYTES",
                "the charge one native joiner takes from the QUIC connection cap \
                 (#6297), not a ceiling; joiners draw permit units from the same \
                 cap total as paths, so their memory is inside the QUIC transport \
                 share (cap x QUIC_CONNECTION_CHARGE_BYTES), which is summed",
            ),
            (
                "PERMIT_UNIT_BYTES",
                "the unit the QUIC connection cap counts in (#6297), not a budget; \
                 the cap's total is limit x the path charge in these units, which \
                 the QUIC transport share already sums",
            ),
            (
                "QUIC_STOPPED_ENTRY_BYTES",
                "a measurement of one QUIC connection term (one entry of quinn's \
                 stopped map), not a ceiling; a term inside \
                 QUIC_CONNECTION_CHARGE_BYTES",
            ),
            (
                "QUIC_CRYPTO_BUFFER_BYTES",
                "quinn's CRYPTO reassembly limit for ONE QUIC connection; a term \
                 inside QUIC_CONNECTION_CHARGE_BYTES",
            ),
            (
                "QUIC_CRYPTO_HOLD_BYTES",
                "quinn's CRYPTO assembler worst case for ONE QUIC connection's \
                 1-RTT space, derived; a term inside QUIC_CONNECTION_CHARGE_BYTES",
            ),
            (
                "QUIC_CONNECTION_CHARGE_BYTES",
                "the fixed charge per QUIC connection; summed at the QUIC connection \
                 cap in the QUIC transport share (quic::config::quic_memory_ceiling), \
                 which declared_caches_plus_hosting_budget_leave_room_for_the_runtime \
                 adds to these caches and the hosting budget",
            ),
            (
                "FLOOR_GATE_STATE_BYTES",
                "the bound on ONE FloorGate's estimator state (one QUIC connection's \
                 congestion controller); the node holds at most quic_floor_slots of them, \
                 paid for out of the QUIC buffer budget (quic_window_budget_for)",
            ),
            (
                "quic_buffer_budget_for",
                "the node-wide QUIC buffer budget (memory / 16): the data paths' \
                 window growth above their floor grants (quic::budget), which are \
                 not in it; summed in the QUIC transport share \
                 (quic::config::quic_memory_ceiling) with the fixed charge and floor \
                 grant per connection at the QUIC connection cap",
            ),
            (
                "quic_floor_slots",
                "a COUNT of FloorGate slots, not bytes; their bytes are \
                 quic_floor_pool_bytes",
            ),
            (
                "quic_floor_pool_bytes",
                "the FloorGate slot pool's bytes, taken out of quic_buffer_budget_for \
                 (quic_window_budget_for is the rest), so already inside the QUIC \
                 transport share",
            ),
            (
                "quic_window_budget_for",
                "the part of quic_buffer_budget_for the data paths' windows grow into \
                 (the budget less the FloorGate pool); a split of that budget, not \
                 memory on top of it",
            ),
            (
                "QUIC_ACK_WAIT_BYTES",
                "a measurement of one QUIC acknowledgement wait (task, boxed stopped() \
                 future, stopped map entry); a term inside QUIC_CONNECTION_CHARGE_BYTES \
                 and QUIC_SHADOW_CONNECTION_CHARGE_BYTES, which the QUIC transport share sums",
            ),
            (
                "QUIC_SHADOW_CONNECTION_CHARGE_BYTES",
                "what ONE shadow QUIC path may hold, from what it grants; summed at the \
                 default connection limit in the QUIC transport share's data-off case \
                 (quic::config::quic_shadow_memory_ceiling)",
            ),
            (
                "quic_connection_cap",
                "a COUNT of QUIC connections (how many fit an eighth of memory), not \
                 bytes; the node's connection limit is lowered to it while it may \
                 carry QUIC data, and quic_memory_ceiling sums the bytes at it",
            ),
            (
                "quic_memory_ceiling_terms",
                "the QUIC transport share itself (budget + cap x (charge + floor \
                 grant)); summed with these caches and the hosting budget by \
                 declared_caches_plus_hosting_budget_leave_room_for_the_runtime, \
                 not in this cache sum, which keeps its own half-of-memory rule",
            ),
            (
                "quic_memory_ceiling",
                "the sum of quic_memory_ceiling_terms, the QUIC transport share; \
                 summed with these caches and the hosting budget by \
                 declared_caches_plus_hosting_budget_leave_room_for_the_runtime",
            ),
            (
                "MAX_CONTROL_BYTES",
                "length limit on ONE QUIC path control frame (quic::framing), a \
                 per-message bound inside a per-connection channel, not a node budget",
            ),
            (
                "XEDDSA_RANDOM_BYTES",
                "the 64 random bytes one QUIC handshake signature draws, on the stack, \
                 not memory the node holds",
            ),
            (
                "MIN_FREE_BYTES",
                "free-DISK threshold the state directory must have before the node stages \
                 a release (#5791), not memory",
            ),
            (
                "SHARE_MIN_BYTES",
                "QUIC loss gate: bytes a round trip must acknowledge or lose before its \
                 loss share is sampled (quic::recycle::loss_gate), a threshold, not memory",
            ),
            (
                "WIRE_ZSTD_MIN_BYTES",
                "minimum payload length before attempting zstd wire compression \
                 (transport::wire_compression), a threshold, not memory",
            ),
            (
                "WIRE_ZSTD_MIN_SAVINGS_BYTES",
                "minimum byte savings required to emit a zstd wire frame \
                 (transport::wire_compression), a threshold, not memory",
            ),
            (
                "STREAM_DECOMPRESS_SCRATCH_BYTES",
                "64 KiB per-stream scratch buffer inside ZstdStreamDecompressor while an \
                 active StreamZstd is reading (transport::wire_compression), bounded by \
                 MAX_UNI_STREAMS and accounted under per-stream receive overhead",
            ),
            (
                "STREAM_ZSTD_LEN_PREFIX_BYTES",
                "8-byte big-endian uncompressed length prefix on QUIC StreamZstd frames \
                 (transport::wire_compression), a wire header size, not memory",
            ),
            (
                "MAX_ZSTD_PENDING_BYTES",
                "per-stream cap on out-of-order compressed chunks inside \
                 ZstdStreamDecompressor (transport::wire_compression), charged directly to \
                 InboundStreamBudget alongside the stream's uncompressed length",
            ),
            (
                "MAX_REQUEST_BYTES",
                "4 KiB body limit on one local HTTP POST /v{1,2}/config/bandwidth-limit \
                 request (server::client_api::bandwidth_limit), transient per-request bound, \
                 not a node cache budget",
            ),
            (
                "MAX_CONTRACT_RESULT_BYTES",
                "per-call transient deserialization ceiling on a single contract WASM \
                 export return (wasm_runtime::contract), not a resident cache",
            ),
            (
                "MAX_BUNDLE_BYTES",
                "per-file transient decode ceiling for offline conformance replay bundles \
                 (conformance::bundle), not a resident node cache",
            ),
            (
                "MAX_BROADCAST_STREAM_BYTES",
                "per-stream wire admission ceiling on one BroadcastStreamingPayload \
                 (operations::update::op_ctx_task), bounded in aggregate by \
                 InboundStreamBudget, not a resident node cache",
            ),
            (
                "MAX_ARCHIVE_BYTES",
                "512 MiB per-file download cap for a single release archive in the \
                 self-updater and pre-stager (bin::commands::update), streamed to disk, \
                 not resident node memory",
            ),
            (
                "MAX_RELEASE_JSON_BYTES",
                "4 MiB transient body cap for one GitHub release API JSON response \
                 during freenet update (bin::commands::update), not a resident node cache",
            ),
            (
                "MAX_API_ERROR_BODY_BYTES",
                "64 KiB transient body cap for one non-2xx GitHub API error response \
                 during freenet update (bin::commands::update), not a resident node cache",
            ),
            (
                "DESKTOP_MEMORY_LIMIT_BYTES",
                "effective RAM cap applied by MemoryProfile::Desktop before feeding the \
                 summed cache budget functions (config::MemoryProfile); never applied to \
                 the hosting budget (ring::hosting::hosting_memory_limit); not a separate \
                 budget on top of them",
            ),
            (
                "DESKTOP_QUIC_MEMORY_LIMIT_BYTES",
                "effective RAM cap applied by MemoryProfile::Desktop before feeding \
                 quic_buffer_budget_for and quic_connection_cap (config::MemoryProfile); \
                 not a separate budget on top of the QUIC transport share",
            ),
            (
                "new_delegate_context_cache_with_memory_limit",
                "DelegateContextCache constructor wrapping delegate_context_budget_for, \
                 which is already summed",
            ),
            (
                "MIN_RUNTIME_COMPILE_CACHE_FLOOR_BYTES",
                "on-disk wasmtime compile-cache retention floor during tight-disk reclamation \
                 (ring::hosting::disk_usage), disk cache threshold, not resident memory",
            ),
            (
                "COMPILE_CACHE_PRUNE_HEADROOM_BYTES",
                "on-disk hysteresis headroom trimmed when reclaiming the wasmtime compile cache \
                 under sustained tight disk (ring::hosting::disk_usage), not resident memory",
            ),
            (
                "WASM_MEMORY_RESERVATION_BYTES",
                "per-instance virtual address space reservation for bounded contract wasmtime \
                 memories (PROT_NONE / MEM_RESERVE, zero physical/resident memory charge; \
                 accessible memory is capped by ResourceLimiter and retired RSS is budgeted by \
                 store_arena_budget_for)",
            ),
            (
                "WASM_MEMORY_GUARD_BYTES",
                "per-instance virtual guard region (64 KiB PROT_NONE) for bounded contract \
                 wasmtime memories; virtual address space only, zero resident memory charge",
            ),
            (
                "DELEGATE_MEMORY_RESERVATION_BYTES",
                "per-instance 4 GiB virtual address space reservation for guard-elided delegate \
                 wasmtime memories (PROT_NONE / MEM_RESERVE, zero resident/commit charge; \
                 accessible memory stays capped at 256 MiB and the Store refreshes after every \
                 call via DELEGATE_STORE_REFRESH_THRESHOLD = 1, #6690)",
            ),
            (
                "DELEGATE_MEMORY_GUARD_BYTES",
                "per-instance 32 MiB virtual pre/post guard region (PROT_NONE / PAGE_NOACCESS) \
                 for guard-elided delegate wasmtime memories; virtual address space only, zero \
                 resident memory charge (#6690)",
            ),
            (
                "HTTP_PROBE_MAX_BYTES",
                "transient 8 KiB read cap for the startup client-API port conflict probe; \
                 allocated only when a bind fails and dropped before the node starts (#6842)",
            ),
        ];

        // WHAT THE SUM ACTUALLY CONSUMED, not what its source text mentions.
        //
        // This read `body.contains(name)` against the scraped text of
        // `declared_cache_ceiling` until a reviewer pointed out that textual
        // presence is not membership of the total: deleting `+ parked` from
        // the sum while leaving `let parked = parked_budget_for(memory_limit);`
        // in place compiles and left this guard GREEN, because the name was
        // still in the body. "A budget that exists and is not in the
        // aggregate" is the defect this whole change leads with; "a budget
        // that is COMPUTED and not summed" is the same defect one level up,
        // sitting inside the guard written to catch it.
        //
        // `declared_cache_ceiling_terms` exists so that this question has a
        // real answer. A term reaches the total only by being in that slice.
        const ONE_GIB: usize = 1024 * 1024 * 1024;
        let terms = declared_cache_ceiling_terms(ONE_GIB, 4);
        let summed: std::collections::BTreeSet<&str> =
            terms.iter().map(|(label, _)| *label).collect();

        // A LABEL WITH A ZEROED VALUE IS THE NEXT VERSION OF THE SAME HOLE.
        // Keeping `("parked_budget_for", 0)` would satisfy every membership
        // check above while contributing nothing to the aggregate the safety
        // tests compare against memory, so require each term to be non-zero on a
        // representative host. The one legitimate zero is written down rather
        // than tolerated by a `>= 0`.
        const LEGITIMATELY_ZERO: &[(&str, &str)] = &[(
            "page_cache_size_for",
            "zero when the `redb` feature is off; the label stays so the \
                 discovery check below does not demand a NOT_SUMMED entry that \
                 would be wrong in the default build",
        )];
        for (label, bytes) in &terms {
            if *bytes > 0 {
                continue;
            }
            assert!(
                LEGITIMATELY_ZERO.iter().any(|(l, _)| l == label),
                "`{label}` is summed by `declared_cache_ceiling` but contributes \
                 ZERO bytes on a 1 GiB / 4-worker host. A term present as a label \
                 and absent from the total is the same defect as one missing \
                 altogether, one indirection later. If the zero is deliberate, \
                 add it to LEGITIMATELY_ZERO with the reason."
            );
        }
        for (label, reason) in LEGITIMATELY_ZERO {
            assert!(
                summed.contains(label),
                "LEGITIMATELY_ZERO excuses `{label}` ({reason}) but nothing by \
                 that name is summed any more — a stale exemption is how this \
                 table stops describing the code it constrains"
            );
        }

        // Walk the crate's sources.
        fn rs_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("readable source directory") {
                let path = entry.expect("readable entry").path();
                if path.is_dir() {
                    rs_files(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        rs_files(&root, &mut files);
        assert!(
            files.len() > 50,
            "the scrape found only {} source files — it is measuring nothing",
            files.len()
        );

        let mut found: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for file in &files {
            let text = std::fs::read_to_string(file).expect("readable source file");
            let lines: Vec<&str> = text.lines().collect();
            for (i, line) in lines.iter().copied().enumerate() {
                // Module scope only: an indented declaration is inside a
                // function or a test module and cannot be a node-wide budget.
                // Any visibility, `pub(in path)` included: a fixed list of
                // prefixes dropped `MIN_BUCKET_CAPACITY_BYTES` from discovery
                // when it became `pub(in crate::transport)`, leaving its
                // `NOT_SUMMED` entry naming nothing.
                if let Some(rest) = const_declaration(line)
                    && let Some((name, tail)) = rest.split_once(':')
                    // `ByteCount` as well as `usize`: a budget does not stop
                    // being a budget because its type became safer. This guard
                    // caught its own author changing `ELEMENT_OVERHEAD_BYTES`
                    // to the saturating newtype, which under a `usize`-only
                    // rule would have silently dropped it from discovery while
                    // leaving a stale `NOT_SUMMED` entry behind — a guard
                    // narrowing itself as a side effect of an unrelated fix.
                    && {
                        // `u64` AS WELL, because a real summed budget was
                        // already invisible to this scan:
                        // `SOURCE_CODE_CACHE_MAX_BYTES` is `u64`. The guard
                        // whose job is catching a NEWLY ADDED budget could not
                        // see one that had been in the sum for releases, and
                        // the RESIDUAL paragraph above named only the
                        // parameter-name gap, so the doc understated it too.
                        let ty = tail.trim_start();
                        ty.starts_with("usize")
                            || ty.starts_with("u64")
                            || ty.starts_with("ByteCount")
                    }
                    && name.ends_with("_BYTES")
                {
                    found.insert(name.to_string());
                }
                if let Some(idx) = line.find("fn ")
                    && line[..idx]
                        .trim()
                        .chars()
                        .all(|c| c.is_alphabetic() || "()".contains(c))
                    && let Some(name) = line[idx + 3..].split('(').next()
                    && name.ends_with("_budget_for")
                {
                    found.insert(name.to_string());
                }
                // RULE 3, which closes the gap rule 2 left: a function that
                // SIZES something from node memory takes node memory as its
                // input. `budget_for_ram`, `page_cache_size_for` and
                // `wasmtime_cache_size_for_ram` are all real budgets none of
                // which is named `*_budget_for`. Broadening rule 2 to
                // `fn *_for(` instead was MEASURED and rejected: 42 names, 6
                // of them budgets, so 36 exclusions and a table nobody reads.
                if let Some(idx) = line.find("fn ")
                    && line[..idx]
                        .trim()
                        .chars()
                        .all(|c| c.is_alphabetic() || "()".contains(c))
                    && let Some(name) = line[idx + 3..].split('(').next()
                {
                    let rest = &line[idx + 3 + name.len()..];
                    // Same line, or the first parameter of a wrapped signature.
                    let params = if rest.trim() == "(" {
                        lines.get(i + 1).copied().unwrap_or("")
                    } else {
                        rest
                    };
                    let params = params.trim().trim_start_matches('(').trim();
                    if params.starts_with("total_ram:") || params.starts_with("memory_limit:") {
                        found.insert(name.to_string());
                    }
                }
            }
        }
        assert!(
            found.contains("MAX_PARKED_BYTES") && found.contains("summary_budget_for"),
            "the discovery did not find budgets it is known to contain, so it \
             is measuring nothing; found {found:?}"
        );

        for name in &found {
            if summed.contains(name.as_str()) {
                continue;
            }
            assert!(
                NOT_SUMMED.iter().any(|(n, _)| n == name),
                "`{name}` looks like a node memory budget and is neither summed \
                 by `declared_cache_ceiling` nor listed in NOT_SUMMED. \
                 A budget missing from that sum is memory the aggregate-safety \
                 tests never see. Add it to the sum, or add it to NOT_SUMMED \
                 with the reason it does not belong."
            );
        }

        for (name, reason) in NOT_SUMMED {
            assert!(
                found.contains(*name),
                "NOT_SUMMED lists `{name}` ({reason}) but nothing by that name \
                 exists any more. A stale exclusion is how this table stops \
                 describing the code it is meant to constrain — remove it."
            );
        }
    }

    #[test]
    fn desktop_memory_profile_declared_ceiling_stays_compact() {
        const MIB: usize = 1024 * 1024;
        let limit = crate::config::DESKTOP_MEMORY_LIMIT_BYTES;
        let pool_size = crate::config::DESKTOP_MAX_RUNTIME_POOL_SIZE;
        let caches = declared_cache_ceiling(limit, pool_size);
        // At 512 MiB / 2 workers, declared caches (~260 MiB) stay compact
        // compared to multi-GiB ceilings on an uncapped 64 GiB server.
        assert!(
            caches <= 270 * MIB,
            "desktop declared cache ceiling ({caches}) must stay under 270 MiB"
        );
        assert!(
            caches < declared_cache_ceiling(64 * 1024 * MIB, 16),
            "desktop cache ceiling must be strictly smaller than an uncapped 64 GiB server"
        );
    }

    #[cfg(feature = "redb")]
    #[tokio::test]
    async fn get_stores_wires_desktop_memory_profile_to_redb_page_cache() {
        let dir = tempfile::tempdir().unwrap();
        let args = crate::config::ConfigArgs {
            mode: Some(OperationMode::Local),
            config_paths: crate::config::ConfigPathsArgs {
                config_dir: Some(dir.path().to_path_buf()),
                data_dir: Some(dir.path().to_path_buf()),
                log_dir: Some(dir.path().to_path_buf()),
            },
            ..Default::default()
        };
        let desktop_cfg = args.build().await.unwrap();
        assert_eq!(
            desktop_cfg.memory_profile(),
            crate::config::MemoryProfile::Desktop
        );
        let (_, _, _, state_store) = Executor::<Runtime>::get_stores(&desktop_cfg)
            .await
            .expect("open desktop stores");
        assert_eq!(
            state_store.storage().page_cache_bytes(),
            crate::contract::storages::redb::page_cache_size_for(
                desktop_cfg.effective_memory_limit_bytes(
                    crate::contract::storages::redb::PAGE_CACHE_FALLBACK_TOTAL_RAM_BYTES,
                )
            ),
            "Executor::get_stores must wire the desktop memory profile into ReDb's page cache"
        );
        assert_eq!(state_store.storage().page_cache_bytes(), 16 * 1024 * 1024);
    }

    /// Below roughly a 1 GiB limit the aggregate is dominated by floors this PR
    /// does not own — chiefly the 64 MiB module-cache MINIMUM, which alone is the
    /// whole budget on a 128 MiB host.
    ///
    /// Asserted rather than omitted so the boundary is a stated property instead
    /// of an untested gap: a future change that lowers those floors should see
    /// this test and extend the matrix above, and one that RAISES a per-worker
    /// floor will trip the multiplier bound here.
    #[test]
    fn small_host_ceiling_is_dominated_by_floors_this_pr_does_not_own() {
        let tiny: usize = 128 * 1024 * 1024;
        let module_floor = crate::wasm_runtime::budget_for_ram(tiny);
        assert!(
            module_floor >= tiny / 2,
            "the module-cache floor ({module_floor}) is already half a {tiny}-byte              host — no composition of the budgets around it can bring the              aggregate under half the limit"
        );

        // What this PR DOES own on such a host stays proportionate: the
        // per-worker terms it introduces or composes must not, multiplied by the
        // pool, exceed the memory limit on their own.
        for pool_size in [1, 4, 16] {
            let per_worker = summary_budget_for(tiny, pool_size)
                + delta_budget_for(tiny, pool_size)
                + crate::wasm_runtime::engine::store_arena_budget_for(tiny, pool_size);
            assert!(
                pool_size * per_worker <= tiny,
                "per-worker terms at {pool_size} workers total {} bytes, which must                  not exceed the {tiny}-byte limit by themselves",
                pool_size * per_worker
            );
        }
    }

    /// The per-executor budgets must shrink as the pool grows, because the pool
    /// size is CPU-derived and the memory limit does not constrain CPU count.
    ///
    /// Pins the actual mechanism rather than only its aggregate consequence: a
    /// future change that restored a flat per-executor budget would still satisfy
    /// `cache_byte_budgets_are_aggregate_safe` if the envelope happened to be
    /// generous, but would fail here.
    #[test]
    fn per_executor_budgets_shrink_as_the_pool_grows() {
        let peer_limit: usize = 2 * 1024 * 1024 * 1024;
        let one = summary_budget_for(peer_limit, 1) + delta_budget_for(peer_limit, 1);
        let sixteen = summary_budget_for(peer_limit, 16) + delta_budget_for(peer_limit, 16);
        assert!(
            sixteen < one,
            "a 16-worker 2 GiB peer must get a smaller per-executor budget ({sixteen}) \
             than a 1-worker one ({one})"
        );

        // An unconstrained host keeps exactly the ceilings it had: the envelope
        // is wide enough there that the RAM-scaled clamps still bind.
        let big: usize = 125 * 1024 * 1024 * 1024;
        assert_eq!(summary_budget_for(big, 16), SUMMARY_CACHE_MAX_BYTES);
        assert_eq!(delta_budget_for(big, 16), DELTA_CACHE_MAX_BYTES);
        // So does a single-worker 2 GiB peer (vega's shape: 2 cores → 1 worker).
        assert_eq!(summary_budget_for(peer_limit, 1), SUMMARY_CACHE_MAX_BYTES);
        assert_eq!(delta_budget_for(peer_limit, 1), DELTA_CACHE_MAX_BYTES);

        // Never composed away to nothing.
        assert!(summary_budget_for(64 * 1024 * 1024, 16) >= CACHE_ABSOLUTE_FLOOR_BYTES);
        assert!(delta_budget_for(64 * 1024 * 1024, 16) >= CACHE_ABSOLUTE_FLOOR_BYTES);
    }

    /// The shared delta cache must not grow with the CPU count past a fixed
    /// size: a 16-core gateway resolved it to 960 MiB and kept it full for
    /// hours. Hosts below the cap keep exactly `pool × per-executor`.
    #[test]
    fn pool_delta_budget_is_capped_whatever_the_worker_count() {
        const MIB: usize = 1024 * 1024;
        let big = 125 * 1024 * MIB;

        // The live gateway's shape, and one past any real pool size.
        assert_eq!(pool_delta_budget_for(big, 15), 256 * MIB);
        assert_eq!(pool_delta_budget_for(big, 16), 256 * MIB);
        assert_eq!(pool_delta_budget_for(big, usize::MAX), 256 * MIB);

        // At and below the cap nothing changes; the first worker past it is
        // where the clamp starts to bind.
        for pool_size in 1..=4 {
            assert_eq!(pool_delta_budget_for(big, pool_size), pool_size * 64 * MIB);
        }
        assert_eq!(pool_delta_budget_for(big, 5), 256 * MIB);
        // Zero workers is treated as one rather than as an empty cache.
        assert_eq!(pool_delta_budget_for(big, 0), 64 * MIB);

        // A memory-constrained host is limited by its envelope, not the cap.
        let small = 2 * 1024 * MIB;
        assert_eq!(
            pool_delta_budget_for(small, 16),
            16 * delta_budget_for(small, 16)
        );
        assert!(pool_delta_budget_for(small, 16) < 256 * MIB);

        // One executor's budget is the largest entry the shared cache admits,
        // so it must always fit.
        for ram in [64 * MIB, small, 7_600 * MIB, big] {
            for pool_size in [1, 2, 4, 5, 16] {
                assert!(delta_budget_for(ram, pool_size) <= pool_delta_budget_for(ram, pool_size));
            }
        }
    }

    /// Boundary coverage for [`summary_cache_count_target`], the clamp + round-up
    /// math that sizes the summary/delta caches from the live hosted count. Covers
    /// the edges testing.md requires (zero, one, the clamp bounds, a mid value that
    /// rounds up, and overflow) that the integration test (fixed 1024/3000/5000
    /// hosted counts) never reaches.
    #[test]
    fn summary_cache_count_target_boundaries() {
        // Zero / one (cold start): margin (256) < MIN (1024), so both clamp up to MIN.
        assert_eq!(summary_cache_count_target(0), SUMMARY_CACHE_COUNT_MIN);
        assert_eq!(summary_cache_count_target(1), SUMMARY_CACHE_COUNT_MIN);

        // Largest hosted count whose +margin still lands exactly at MIN stays at MIN;
        // one more rounds up to the next power of two. Margin is added BEFORE the
        // clamp, so feeding MIN itself does NOT yield MIN (asserted just below).
        assert_eq!(
            summary_cache_count_target(SUMMARY_CACHE_COUNT_MIN - SUMMARY_CACHE_COUNT_MARGIN),
            SUMMARY_CACHE_COUNT_MIN
        ); // 768 + 256 == 1024 == MIN, already a power of two
        assert_eq!(
            summary_cache_count_target(SUMMARY_CACHE_COUNT_MIN - SUMMARY_CACHE_COUNT_MARGIN + 1),
            2048
        ); // 769 + 256 == 1025 -> next_power_of_two == 2048

        // Feeding MIN itself: 1024 + 256 == 1280 -> next_power_of_two == 2048.
        assert_eq!(summary_cache_count_target(SUMMARY_CACHE_COUNT_MIN), 2048);

        // A mid value rounds up to the enclosing power of two:
        // 2600 + 256 == 2856, and next_power_of_two(2856) == 4096.
        assert_eq!(summary_cache_count_target(2600), 4096);

        // At and above MAX everything clamps to MAX; usize::MAX must not overflow or
        // panic (saturating_add plus clamp-before-next_power_of_two guarantee this).
        assert_eq!(
            summary_cache_count_target(SUMMARY_CACHE_COUNT_MAX),
            SUMMARY_CACHE_COUNT_MAX
        );
        assert_eq!(
            summary_cache_count_target(SUMMARY_CACHE_COUNT_MAX + 10_000),
            SUMMARY_CACHE_COUNT_MAX
        );
        assert_eq!(
            summary_cache_count_target(usize::MAX),
            SUMMARY_CACHE_COUNT_MAX
        );
    }

    mod executor_error_tests {
        use super::*;

        /// The params-mismatch classification comes from the typed runtime
        /// error, never from the message: a delegate's own error whose text is
        /// identical to the refusal is not classified as one.
        ///
        /// FALSIFY by classifying on the message prefix again: the delegate
        /// error is classified as a refusal.
        #[test]
        fn params_mismatch_is_classified_from_the_typed_error_not_its_text() {
            use crate::wasm_runtime::{ContractError, DelegateExecError, RuntimeInnerError};
            let key = DelegateKey::new(
                [0x21; 32],
                freenet_stdlib::prelude::CodeHash::new([0x22; 32]),
            );

            let refused: ContractError =
                RuntimeInnerError::DelegateParamsMismatch(key.clone()).into();
            let refused =
                ExecutorError::execution(refused, Some(InnerOpError::Delegate(key.clone())));
            assert!(refused.is_params_mismatch());

            let same_text: ContractError = RuntimeInnerError::DelegateExecError(
                DelegateExecError::DelegateError(freenet_stdlib::prelude::DelegateError::Other(
                    format!("{} {key}", crate::wasm_runtime::DELEGATE_PARAMS_MISMATCH),
                )),
            )
            .into();
            let same_text =
                ExecutorError::execution(same_text, Some(InnerOpError::Delegate(key.clone())));
            assert_eq!(
                same_text.to_string(),
                refused.to_string(),
                "the delegate error must carry the refusal's exact text for this test to mean anything"
            );
            assert!(
                !same_text.is_params_mismatch(),
                "a delegate's own error text must not be classified as a node refusal"
            );
        }

        #[test]
        fn test_executor_error_other_is_not_request() {
            let err = ExecutorError::other(anyhow::anyhow!("some error"));
            assert!(!err.is_request());
            assert!(!err.is_fatal());
        }

        #[test]
        fn test_executor_error_request_is_request() {
            let err = ExecutorError::request(StdContractError::Put {
                key: test_fixtures::make_contract_key(),
                cause: "test".into(),
            });
            assert!(err.is_request());
            assert!(!err.is_fatal());
        }

        #[test]
        fn test_executor_error_internal_error() {
            let err = ExecutorError::internal_error();
            assert!(!err.is_request());
            assert!(!err.is_fatal());
            assert!(err.to_string().contains("internal error"));
        }

        #[test]
        fn test_executor_error_display_left() {
            let err = ExecutorError::request(StdContractError::Put {
                key: test_fixtures::make_contract_key(),
                cause: "test cause".into(),
            });
            let display = err.to_string();
            assert!(display.contains("test cause") || display.contains("Put"));
        }

        #[test]
        fn test_executor_error_display_right() {
            let err = ExecutorError::other(anyhow::anyhow!("custom error message"));
            assert!(err.to_string().contains("custom error message"));
        }

        #[test]
        fn test_executor_error_from_request_error() {
            let request_err = RequestError::ContractError(StdContractError::Put {
                key: test_fixtures::make_contract_key(),
                cause: "from conversion".into(),
            });
            let err: ExecutorError = request_err.into();
            assert!(err.is_request());
        }

        #[test]
        fn test_executor_error_from_boxed_request_error() {
            let request_err = Box::new(RequestError::ContractError(StdContractError::Put {
                key: test_fixtures::make_contract_key(),
                cause: "boxed".into(),
            }));
            let err: ExecutorError = request_err.into();
            assert!(err.is_request());
        }

        #[test]
        fn test_unwrap_request_succeeds_for_request_error() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::Put {
                key,
                cause: "unwrap test".into(),
            });
            let _unwrapped = err.unwrap_request(); // Should not panic
        }

        #[test]
        #[should_panic]
        fn test_unwrap_request_panics_for_other_error() {
            let err = ExecutorError::other(anyhow::anyhow!("not a request"));
            let _unwrapped = err.unwrap_request(); // Should panic
        }

        #[test]
        fn test_contract_exec_rejection_for_update_error() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "New state version 100 must be higher than current version 100",
            ));
            assert!(
                err.is_contract_exec_rejection(),
                "Update exec errors should be recognized as contract exec rejections"
            );
        }

        #[test]
        fn test_contract_exec_rejection_false_for_missing_parameters() {
            // This is the "missing contract parameters" case from runtime.rs:2681
            // where auto-fetch IS needed — must return false.
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::Update {
                key,
                cause: "missing contract parameters".into(),
            });
            assert!(
                !err.is_contract_exec_rejection(),
                "Missing parameters errors should NOT be recognized as exec rejections"
            );
        }

        #[test]
        fn test_contract_exec_rejection_false_for_missing_contract() {
            let key = test_fixtures::make_contract_key();
            let err =
                ExecutorError::request(StdContractError::MissingContract { key: (*key.id()) });
            assert!(
                !err.is_contract_exec_rejection(),
                "MissingContract errors should NOT be recognized as exec rejections"
            );
        }

        #[test]
        fn test_contract_exec_rejection_false_for_other_error() {
            let err = ExecutorError::other(anyhow::anyhow!("some other error"));
            assert!(
                !err.is_contract_exec_rejection(),
                "Non-request errors should NOT be recognized as exec rejections"
            );
        }

        #[test]
        fn delegate_deser_is_classified_from_typed_variant_not_text() {
            use crate::wasm_runtime::{ContractError, DelegateExecError, RuntimeInnerError};
            use freenet_stdlib::prelude::{CodeHash, DelegateError as StdExecDelegateError};
            let key = DelegateKey::new([0x61; 32], CodeHash::new([0x62; 32]));
            let deser_ce: ContractError = RuntimeInnerError::DelegateExecError(
                DelegateExecError::DelegateError(StdExecDelegateError::Deser("bad cbor".into())),
            )
            .into();
            let deser_err =
                ExecutorError::execution(deser_ce, Some(InnerOpError::Delegate(key.clone())));
            assert!(
                deser_err.is_delegate_deser(),
                "typed DelegateError::Deser must classify as is_delegate_deser()"
            );

            let spoofed_ce: ContractError =
                RuntimeInnerError::DelegateExecError(DelegateExecError::DelegateError(
                    StdExecDelegateError::Other("de/serialization error: bad cbor".into()),
                ))
                .into();
            let spoofed_err =
                ExecutorError::execution(spoofed_ce, Some(InnerOpError::Delegate(key)));
            assert!(
                !spoofed_err.is_delegate_deser(),
                "DelegateError::Other text must NOT spoof is_delegate_deser()"
            );
        }

        // Tests for `is_invalid_update_rejection` : the tighter predicate that
        // gates log severity (issue #3914). It must match ONLY the contract's
        // typed `InvalidUpdate{,WithInfo}` rejections, NOT runtime failures
        // like OOG/timeout/traps even though those flow through the same
        // `update_exec_error` wrapper.

        #[test]
        fn test_invalid_update_rejection_for_invalid_update() {
            let key = test_fixtures::make_contract_key();
            // Production cause string from issue #3914.
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "invalid contract update, reason: New state version 100 must be higher than current version 100",
            ));
            assert!(
                err.is_invalid_update_rejection(),
                "Contract InvalidUpdateWithInfo rejection MUST be recognized as benign"
            );
            assert!(
                err.is_contract_exec_rejection(),
                "The benign case must also satisfy the broader predicate (auto-fetch gate)"
            );
        }

        #[test]
        fn test_invalid_update_rejection_false_for_out_of_gas() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "The operation ran out of gas. This might be caused by an infinite loop or an inefficient computation.",
            ));
            assert!(
                !err.is_invalid_update_rejection(),
                "Out-of-gas MUST NOT be classified as a benign invalid-update rejection (it's a real WASM fault)"
            );
            assert!(
                err.is_contract_exec_rejection(),
                "Out-of-gas IS a contract-exec error (broader predicate matches), so auto-fetch is correctly skipped"
            );
        }

        #[test]
        fn test_invalid_update_rejection_false_for_max_compute_time() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "The operation exceeded the maximum allowed compute time",
            ));
            assert!(
                !err.is_invalid_update_rejection(),
                "Max-compute-time MUST NOT be classified as a benign invalid-update rejection"
            );
        }

        #[test]
        fn test_invalid_update_rejection_false_for_double_put() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                format!(
                    "Attempted to perform a put for an already put contract ({key}), use update instead"
                ),
            ));
            assert!(
                !err.is_invalid_update_rejection(),
                "DoublePut MUST NOT be classified as a benign invalid-update rejection"
            );
        }

        #[test]
        fn test_invalid_update_rejection_false_for_missing_parameters() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::Update {
                key,
                cause: "missing contract parameters".into(),
            });
            assert!(
                !err.is_invalid_update_rejection(),
                "Missing parameters is a real failure, not a benign rejection"
            );
        }

        #[test]
        fn test_max_compute_time_exceeded_is_not_fatal() {
            use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
            let contract_err: ContractError =
                RuntimeInnerError::ContractExecError(ContractExecError::MaxComputeTimeExceeded)
                    .into();
            let err = ExecutorError::execution(contract_err, None);
            assert!(
                !err.is_fatal(),
                "MaxComputeTimeExceeded must not be fatal - it would kill the entire contract handler"
            );
        }

        // ── is_wasm_timeout predicate (#4861) ─────────────────────────────
        //
        // Selects the longer Timeout-class merge-failure backoff. Must match
        // ONLY the compute-time-exceeded case, distinct from OOG / invalid
        // update / queue-full, all of which flow through similar wrappers.

        /// #4864 round-9 (Codex P1, the load-bearing fix): a contract CANNOT forge
        /// the Timeout classification by RETURNING a rejection whose cause text
        /// contains "maximum allowed compute time". `is_wasm_timeout` now gates on
        /// the unforgeable host-provenance marker, not the `Update{cause}` string.
        /// Only a HOST-originated timeout (classify_result → MaxComputeTimeExceeded
        /// → execution) is a wasm timeout; a contract-supplied string that happens
        /// to contain the phrase is NOT (else it could earn the contract-wide,
        /// trip-at-one, up-to-2h Timeout quarantine and suppress honest peers).
        #[test]
        fn contract_cannot_forge_wasm_timeout_via_cause_string() {
            let key = test_fixtures::make_contract_key();

            // FORGED: a contract-returned rejection whose text contains the
            // compute-time phrase (this is exactly what a malicious update_state
            // could produce through update_exec_error). MUST NOT be a wasm timeout.
            let forged = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "rejected: your update mentioned the maximum allowed compute time, nice try",
            ));
            assert!(
                !forged.is_wasm_timeout(),
                "a contract-forged cause string MUST NOT classify as a host wasm timeout \
                 (#4864 round-9) — otherwise a contract could self-inflict the harsh \
                 Timeout-class quarantine on honest peers"
            );
            assert!(
                !forged.is_scheduler_timeout(),
                "nor forge the scheduler-timeout class"
            );
            // It is still a contract-exec rejection (the string gate is harmless —
            // it only suppresses auto-fetch, correct for a contract that IS present)
            // and not a benign invalid-update rejection.
            assert!(forged.is_contract_exec_rejection());
            assert!(!forged.is_invalid_update_rejection());

            // HOST-originated: the real timeout the merge path produces. This IS a
            // wasm timeout, and keeps its exec-rejection classification.
            let real = ExecutorError::test_host_compute_timeout(key);
            assert!(
                real.is_wasm_timeout(),
                "a host-originated MaxComputeTimeExceeded MUST classify as a wasm timeout"
            );
            assert!(real.is_contract_exec_rejection());
            assert!(!real.is_invalid_update_rejection());
        }

        #[test]
        fn test_wasm_timeout_via_execution_conversion_on_upsert() {
            use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
            let key = test_fixtures::make_contract_key();
            let contract_err: ContractError =
                RuntimeInnerError::ContractExecError(ContractExecError::MaxComputeTimeExceeded)
                    .into();
            // The UPDATE merge path constructs the ExecutorError with
            // op = Some(Upsert(key)), routing through update_exec_error.
            let err = ExecutorError::execution(
                contract_err,
                Some(super::super::InnerOpError::Upsert(key)),
            );
            assert!(
                err.is_wasm_timeout(),
                "MaxComputeTimeExceeded on the Upsert path MUST classify as a wasm timeout"
            );
        }

        /// #4864 round-6: a SCHEDULER timeout (the merge closure sat queued on a
        /// saturated blocking pool past the deadline and the guest NEVER ran)
        /// must be a distinct classification from a real compute-time timeout.
        /// It flows `ContractExecError::SchedulerOverloaded` → `update_exec_error`
        /// (op = Some(Upsert(key))), so it carries the "execution error:" prefix
        /// and stays a contract-exec rejection (contract IS present ⇒ no
        /// auto-fetch), yet the op_ctx_task record site excludes it from the
        /// merge-failure backoff via `!err.is_scheduler_timeout()`. Crucially it
        /// is DISJOINT from `is_wasm_timeout`: the guest never executed, so it
        /// must NOT earn the Timeout-class quarantine a runaway merge does.
        #[test]
        fn test_scheduler_timeout_is_distinct_transient_classification() {
            use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
            let key = test_fixtures::make_contract_key();
            let contract_err: ContractError =
                RuntimeInnerError::ContractExecError(ContractExecError::SchedulerOverloaded).into();
            let err = ExecutorError::execution(
                contract_err,
                Some(super::super::InnerOpError::Upsert(key)),
            );
            assert!(
                err.is_scheduler_timeout(),
                "SchedulerOverloaded on the Upsert path MUST classify as a scheduler timeout"
            );
            assert!(
                !err.is_wasm_timeout(),
                "a scheduler timeout MUST be disjoint from a real wasm timeout — the \
                 guest never ran, so it must not pick the Timeout-class quarantine"
            );
            assert!(
                err.is_contract_exec_rejection(),
                "a scheduler timeout IS an exec rejection (contract present ⇒ no auto-fetch); \
                 the backoff record site excludes it via the && !is_scheduler_timeout() gate"
            );

            // The two are disjoint from the OTHER side too: a genuine
            // MaxComputeTimeExceeded (guest ran and blew the deadline) is a real
            // wasm timeout and is NOT a scheduler timeout. Built via the HOST path
            // (#4864 round-9) — a plain update_exec_error string would no longer
            // classify, by design.
            let real_timeout = ExecutorError::test_host_compute_timeout(key);
            assert!(
                real_timeout.is_wasm_timeout(),
                "a real compute-time timeout stays a wasm timeout"
            );
            assert!(
                !real_timeout.is_scheduler_timeout(),
                "a real compute-time timeout MUST NOT be misclassified as a scheduler timeout"
            );
        }

        /// #4864 round-5 (Codex P1): a GUEST-ENTRY epoch interrupt (a runaway
        /// module start function in `create_instance`, or the allocator in
        /// `initiate_buffer`) surfaces as `WasmError::Timeout` at the engine layer
        /// (the engine test `epoch_interrupt_during_instantiation_classifies_as_timeout`
        /// asserts that). The runtime routes it through `classify_result`, which
        /// normalizes it to the SAME `MaxComputeTimeExceeded` the blocking merge
        /// path produces — so the resulting `ExecutorError::is_wasm_timeout()` is
        /// true and the merge-failure backoff picks the contract-wide Timeout
        /// class, not per-sender Invalid. Before the fix the guest-entry
        /// `WasmError::Timeout` went through the generic conversion ("execution
        /// timeout"), which `is_wasm_timeout` does NOT match.
        #[test]
        fn guest_entry_timeout_classifies_as_wasm_timeout() {
            let key = test_fixtures::make_contract_key();
            // The runtime's classify_result normalizes a guest-entry Timeout.
            let contract_err = crate::wasm_runtime::classify_result::<i64>(Err(
                crate::wasm_runtime::engine::WasmError::Timeout,
            ))
            .expect_err("a WasmError::Timeout must classify as an error");
            let err = ExecutorError::execution(
                contract_err,
                Some(super::super::InnerOpError::Upsert(key)),
            );
            assert!(
                err.is_wasm_timeout(),
                "a guest-entry epoch-interrupt timeout, normalized by classify_result, \
                 MUST classify as a wasm timeout (contract-wide Timeout backoff, not Invalid)"
            );
        }

        /// Source-scrape pin (#4864 round-5): EVERY guest-entry engine call in the
        /// runtime (`create_instance`, `initiate_buffer`) must be wrapped by
        /// `classify_result`, so an epoch-interrupt Timeout normalizes to the
        /// Timeout class. A future refactor that adds an unwrapped guest-entry
        /// call would silently reintroduce the misclassification.
        #[test]
        fn guest_entry_calls_route_through_classify_result() {
            let src = include_str!("../wasm_runtime/runtime.rs");
            let create_calls = src.matches("engine.create_instance(").count();
            let create_wrapped = src
                .matches("classify_result(engine.create_instance(")
                .count();
            assert!(
                create_calls > 0 && create_calls == create_wrapped,
                "every engine.create_instance call in runtime.rs must be wrapped in \
                 classify_result ({create_wrapped}/{create_calls} wrapped)"
            );
            let buffer_calls = src.matches("engine.initiate_buffer(").count();
            let buffer_wrapped = src
                .matches("classify_result(self.engine.initiate_buffer(")
                .count();
            assert!(
                buffer_calls > 0 && buffer_calls == buffer_wrapped,
                "every initiate_buffer call in runtime.rs must be wrapped in \
                 classify_result ({buffer_wrapped}/{buffer_calls} wrapped)"
            );
        }

        /// #4864 round-7 (Codex P1): a validation-phase WASM error (a runaway
        /// `validate_state` that blows the deadline, or a queue-saturation
        /// scheduler timeout) MUST classify exactly like a merge-phase error. The
        /// UPDATE-path validation helpers previously wrapped these with `op = None`,
        /// which routes a `WasmError`/`ContractExecError` to `ExecutorError::other`
        /// (`Either::Right`) — so `is_contract_exec_rejection`, `is_wasm_timeout`,
        /// and `is_scheduler_timeout` all returned false and the UPDATE driver
        /// recorded NOTHING, letting a contract whose runaway half is
        /// `validate_state` burn the full budget per broadcast without ever backing
        /// off. With `op = Some(Upsert(key))` (the fix) the SAME error routes
        /// through `update_exec_error` and classifies.
        #[test]
        fn validation_phase_exec_errors_with_upsert_op_classify() {
            use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
            let key = test_fixtures::make_contract_key();
            let mk = |exec: ContractExecError| -> ContractError {
                RuntimeInnerError::ContractExecError(exec).into()
            };

            // FIXED wrapper (op = Some(Upsert(key))): a runaway validate_state that
            // blew the deadline classifies as a real wasm timeout, and stays a
            // contract-exec rejection (contract present ⇒ no auto-fetch).
            let timeout_fixed = ExecutorError::execution(
                mk(ContractExecError::MaxComputeTimeExceeded),
                Some(super::super::InnerOpError::Upsert(key)),
            );
            assert!(
                timeout_fixed.is_wasm_timeout(),
                "validation-phase MaxComputeTimeExceeded on the Upsert path MUST be a wasm timeout"
            );
            assert!(timeout_fixed.is_contract_exec_rejection());

            // A queue-saturation scheduler timeout during validation classifies as
            // the transient scheduler class (excluded from the backoff), NOT a real
            // timeout — same as the merge-phase scheduler timeout.
            let sched_fixed = ExecutorError::execution(
                mk(ContractExecError::SchedulerOverloaded),
                Some(super::super::InnerOpError::Upsert(key)),
            );
            assert!(
                sched_fixed.is_scheduler_timeout(),
                "validation-phase SchedulerOverloaded on the Upsert path MUST be a scheduler timeout"
            );
            assert!(!sched_fixed.is_wasm_timeout());
            assert!(sched_fixed.is_contract_exec_rejection());

            // The bug the round-7 fix closes: with op = None the error stays on the
            // `other`/Either::Right path, so it is NOT a contract-exec rejection →
            // the backoff RECORD gate (is_contract_exec_rejection && !is_scheduler_
            // timeout) skips it. THAT is why the validation sites must pass Upsert.
            let timeout_bug =
                ExecutorError::execution(mk(ContractExecError::MaxComputeTimeExceeded), None);
            assert!(
                !timeout_bug.is_contract_exec_rejection(),
                "op = None leaves the error off the Update path, so the backoff record \
                 gate (is_contract_exec_rejection) skips it — the reason validation \
                 must pass Upsert"
            );
            // Post-#4864-round-9, is_wasm_timeout is HOST-provenance and
            // op-INDEPENDENT, so the typed timeout class is set even for op=None.
            // (That alone does not make the driver record — the exec-rejection gate
            // does, and it needs the Upsert path above.)
            assert!(
                timeout_bug.is_wasm_timeout(),
                "is_wasm_timeout is host-provenance (op-independent) post round-9"
            );
        }

        /// #4864 round-9 item 4: a shared validation helper serves both UPDATE and
        /// fresh-PUT callers. A fresh PUT's validate_state exec failure must surface
        /// as a `Put` variant (PutResponse semantics), NOT an `Update` — while an
        /// UPDATE's stays `Update` and keeps its is_wasm_timeout classification. The
        /// host-timeout provenance is set for BOTH (op-independent, round-9 item 1).
        #[test]
        fn put_op_validation_error_is_put_variant_update_op_is_update() {
            use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
            let key = test_fixtures::make_contract_key();
            let mk = || -> ContractError {
                RuntimeInnerError::ContractExecError(ContractExecError::MaxComputeTimeExceeded)
                    .into()
            };

            // Fresh PUT op → Put variant. NOT a contract-exec rejection (which matches
            // only Update), so a fresh PUT does not look like an UPDATE-side
            // auto-fetchable rejection. Host-timeout provenance still classifies.
            let put_err =
                ExecutorError::execution(mk(), Some(super::super::InnerOpError::Put(key)));
            assert!(
                put_err.is_wasm_timeout(),
                "host-timeout provenance classifies even on the Put op"
            );
            assert!(
                !put_err.is_contract_exec_rejection(),
                "a Put variant is NOT an UPDATE-side exec rejection"
            );
            let put_request_err = put_err.unwrap_request();
            let RequestError::ContractError(StdContractError::Put { .. }) = &put_request_err else {
                panic!("fresh-PUT validation error must be a Put variant, got {put_request_err:?}");
            };

            // UPDATE op → Update variant, is_contract_exec_rejection true, timeout true.
            let upd_err =
                ExecutorError::execution(mk(), Some(super::super::InnerOpError::Upsert(key)));
            assert!(upd_err.is_wasm_timeout());
            assert!(upd_err.is_contract_exec_rejection());
            let upd_request_err = upd_err.unwrap_request();
            let RequestError::ContractError(StdContractError::Update { .. }) = &upd_request_err
            else {
                panic!(
                    "UPDATE validation error must be an Update variant, got {upd_request_err:?}"
                );
            };
        }

        /// Source-scrape pin (#4864 round-7 Codex P1, updated round-9 item 4): the
        /// UPDATE-path validation helpers must CLASSIFY `validate_state` failures
        /// (never `op = None`, which would make the driver record nothing for a
        /// contract whose runaway half is `validate_state`). The base
        /// `fetch_related_for_validation` still hardcodes the Upsert op; the shared
        /// `fetch_related_for_validation_network` now classifies via the
        /// caller-supplied op kind (`validation_op.op_for`) so a fresh PUT gets a
        /// `Put` variant — but STILL never `op = None`.
        #[test]
        fn update_path_validation_sites_classify_never_op_none() {
            // (source, fn-signature-needle, expected-classification-needle).
            let cases: [(&str, &str, &str); 2] = [
                (
                    include_str!("executor/runtime/executor_impl.rs"),
                    "async fn fetch_related_for_validation(",
                    "Some(InnerOpError::Upsert(*key))",
                ),
                (
                    include_str!("executor/runtime/contract_ops.rs"),
                    "async fn fetch_related_for_validation_network(",
                    "Some(validation_op.op_for(*key))",
                ),
            ];
            for (src, sig, expected) in cases {
                let start = src
                    .find(sig)
                    .unwrap_or_else(|| panic!("validation helper `{sig}` not found"));
                // Bound the body at the NEXT method in the impl block (any
                // visibility), so the negative assertion below can't overrun into a
                // different function that legitimately uses `execution(e, None)`.
                let rest = &src[start + sig.len()..];
                let end = [
                    "\n    fn ",
                    "\n    async fn ",
                    "\n    pub(super) fn ",
                    "\n    pub(super) async fn ",
                    "\n    pub(crate) fn ",
                    "\n    pub(crate) async fn ",
                    "\n    pub(in crate::contract::executor) async fn ",
                ]
                .iter()
                .filter_map(|needle| rest.find(needle))
                .min()
                .map(|i| start + sig.len() + i)
                .unwrap_or(src.len());
                let body = &src[start..end];

                assert!(
                    body.contains("validate_state"),
                    "`{sig}` must call validate_state (scrape anchor)"
                );
                assert!(
                    body.contains(expected),
                    "`{sig}` must classify validate_state failures via `{expected}` \
                     so a validation-phase timeout reaches the merge-failure backoff \
                     (#4864 round-7/9)"
                );
                assert!(
                    !body.contains("execution(e, None)"),
                    "`{sig}` must NOT wrap a validate_state failure with op = None — \
                     that escapes classification and the UPDATE driver records \
                     nothing (#4864 round-7)"
                );
            }
        }

        /// #4864 round-9 item 4 pin: the fresh-PUT path
        /// (`verify_and_store_contract`) must validate with `ValidationOpKind::Put`
        /// so its validation error keeps PutResponse semantics (a Put variant), not
        /// Update. A regression to Update would mislabel a fresh PUT's validation
        /// failure as an UPDATE error.
        #[test]
        fn fresh_put_validation_uses_put_op_kind() {
            let src = include_str!("executor/runtime/contract_ops.rs");
            let start = src
                .find("async fn verify_and_store_contract(")
                .expect("verify_and_store_contract not found");
            let rest = &src[start + 1..];
            let end = rest
                .find("\n    async fn ")
                .or_else(|| rest.find("\n    fn "))
                .map(|i| i + 1)
                .unwrap_or(rest.len());
            let body = &src[start..start + 1 + end];
            assert!(
                body.contains("ValidationOpKind::Put"),
                "verify_and_store_contract (fresh PUT) must validate with \
                 ValidationOpKind::Put — a fresh PUT's validation error must be a Put \
                 variant, not Update (#4864 round-9 item 4)"
            );
        }

        /// Pin (#4861 review): the DESERIALIZATION-poison class — a contract's
        /// `update_state` returning `ContractError::Deser` for a malformed
        /// circulating delta (the `FBFRDjxV…` production case) — MUST reach the
        /// merge-failure backoff. It routes `ContractExecError::ContractError`
        /// through `update_exec_error`, so the cause carries the
        /// "execution error:" prefix and `is_contract_exec_rejection` (the
        /// backoff recording gate) matches; it is neither a timeout nor an
        /// invalid-update rejection.
        #[test]
        fn test_deser_poison_classifies_as_exec_rejection_for_backoff() {
            use crate::wasm_runtime::{ContractError, ContractExecError, RuntimeInnerError};
            let key = test_fixtures::make_contract_key();
            let deser = freenet_stdlib::prelude::ContractError::Deser(
                "Semantic(None, \"invalid type: null, expected map\")".to_string(),
            );
            let contract_err: ContractError =
                RuntimeInnerError::ContractExecError(ContractExecError::from(deser)).into();
            let err = ExecutorError::execution(
                contract_err,
                Some(super::super::InnerOpError::Upsert(key)),
            );
            assert!(
                err.is_contract_exec_rejection(),
                "a contract-returned Deser error on the Upsert path must satisfy \
                 the backoff recording gate"
            );
            assert!(!err.is_wasm_timeout(), "deser poison is not a timeout");
            assert!(
                !err.is_invalid_update_rejection(),
                "deser poison is not the benign invalid-update rejection"
            );
        }

        #[test]
        fn test_wasm_timeout_false_for_out_of_gas() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "The operation ran out of gas. This might be caused by an infinite loop or an inefficient computation.",
            ));
            assert!(
                !err.is_wasm_timeout(),
                "out-of-gas MUST NOT be classified as a wasm timeout"
            );
        }

        #[test]
        fn test_wasm_timeout_false_for_invalid_update() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "invalid contract update, reason: stale",
            ));
            assert!(
                !err.is_wasm_timeout(),
                "benign invalid-update rejection MUST NOT be a wasm timeout"
            );
        }

        #[test]
        fn test_wasm_timeout_false_for_queue_full() {
            let err = ExecutorError::other(ContractQueueFull);
            assert!(
                !err.is_wasm_timeout(),
                "queue-full backpressure MUST NOT be a wasm timeout"
            );
        }

        // ── ContractQueueFull predicate (issue #4251) ─────────────────────
        //
        // The marker must be cleanly distinguishable from every other error
        // class so amplification suppression fires only on queue-full.

        #[test]
        fn test_contract_queue_full_true_for_marker_error() {
            let err = ExecutorError::other(ContractQueueFull);
            assert!(
                err.is_contract_queue_full(),
                "ContractQueueFull marker MUST be recognized by is_contract_queue_full"
            );
            // Display message preserved for human-readable surface (logs, etc.)
            assert!(err.to_string().contains("contract queue full"));
        }

        #[test]
        fn test_contract_queue_full_false_for_anyhow_string_lookalike() {
            // Predicate is typed (downcast), not string-matched: a similarly-
            // worded anyhow error must not inherit queue-full semantics.
            let err = ExecutorError::other(anyhow::anyhow!("contract queue full, try again later"));
            assert!(
                !err.is_contract_queue_full(),
                "Anyhow string with matching prose must NOT satisfy the typed predicate"
            );
        }

        #[test]
        fn test_contract_queue_full_false_for_invalid_update() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::update_exec_error(
                key,
                "invalid contract update, reason: stale",
            ));
            assert!(
                !err.is_contract_queue_full(),
                "Benign WASM invalid-update rejection is not queue-full"
            );
        }

        #[test]
        fn test_contract_queue_full_false_for_missing_parameters() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::Update {
                key,
                cause: "missing contract parameters".into(),
            });
            assert!(
                !err.is_contract_queue_full(),
                "Missing contract parameters is not queue-full"
            );
        }

        // ── is_missing_contract_parameters over BOTH variants (issue #3279) ──
        //
        // The predicate MUST match "missing contract parameters" whether it
        // arrives as a `ContractError::Update` (delta / update-only path) or a
        // `ContractError::Put` (full-state upsert path in executor_impl.rs). A
        // cross-node non-delta UPDATE surfaces as `Put`; matching only `Update`
        // silently suppressed the auto-fetch recovery for that case — the exact
        // #3279 regression.

        #[test]
        fn test_missing_contract_parameters_true_for_update_variant() {
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::Update {
                key,
                cause: "missing contract parameters".into(),
            });
            assert!(
                err.is_missing_contract_parameters(),
                "Update-variant missing-params MUST be recognized"
            );
        }

        #[test]
        fn test_missing_contract_parameters_true_for_put_variant() {
            // Regression guard for issue #3279: the full-state upsert path
            // (executor_impl.rs) raises the `Put` variant. Before the fix the
            // predicate only matched `Update`, so this returned false and the
            // full-state cross-node UPDATE stayed permanently stuck.
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::Put {
                key,
                cause: "missing contract parameters".into(),
            });
            assert!(
                err.is_missing_contract_parameters(),
                "Put-variant missing-params MUST be recognized (issue #3279); \
                 the full-state cross-node UPDATE path raises this variant and \
                 the auto-fetch recovery gates on this predicate"
            );
        }

        #[test]
        fn test_missing_contract_parameters_false_for_other_put_cause() {
            // A Put failure with a DIFFERENT cause must NOT trip the predicate:
            // broadening to the Put variant must stay scoped to the exact
            // missing-params cause, or unrelated PUT failures would spuriously
            // trigger auto-fetch storms.
            let key = test_fixtures::make_contract_key();
            let err = ExecutorError::request(StdContractError::Put {
                key,
                cause: "state size 999 bytes exceeds maximum allowed".into(),
            });
            assert!(
                !err.is_missing_contract_parameters(),
                "Only the missing-params cause may match, not every Put error"
            );
        }

        #[test]
        fn test_contract_queue_full_disjoint_from_other_predicates() {
            // Load-bearing property used by the gating in op_ctx_task.rs:
            // the queue-full marker must trip its own predicate and no other.
            let err = ExecutorError::other(ContractQueueFull);
            assert!(err.is_contract_queue_full());
            assert!(!err.is_request());
            assert!(!err.is_contract_exec_rejection());
            assert!(!err.is_invalid_update_rejection());
            assert!(!err.is_missing_contract_parameters());
            assert!(!err.is_missing_delegate());
            assert!(!err.is_fatal());
        }
    }

    mod test_fixtures_tests {
        use super::*;

        #[test]
        fn test_make_contract_key_is_consistent() {
            let key1 = test_fixtures::make_contract_key();
            let key2 = test_fixtures::make_contract_key();
            assert_eq!(key1, key2);
        }

        #[test]
        fn test_make_contract_key_with_different_code() {
            let key1 = test_fixtures::make_contract_key_with_code(&[1, 2, 3]);
            let key2 = test_fixtures::make_contract_key_with_code(&[4, 5, 6]);
            assert_ne!(key1, key2);
        }

        #[test]
        fn test_make_state() {
            let state = test_fixtures::make_state(&[1, 2, 3, 4]);
            assert_eq!(state.as_ref(), &[1, 2, 3, 4]);
        }

        #[test]
        fn test_make_params() {
            let params = test_fixtures::make_params(&[10, 20]);
            assert_eq!(params.as_ref(), &[10, 20]);
        }

        #[test]
        fn test_make_delta() {
            let delta = test_fixtures::make_delta(&[100, 200]);
            assert_eq!(delta.as_ref(), &[100, 200]);
        }
    }
}
