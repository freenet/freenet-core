use super::*;

/// Where `resolve_related_verified` may look for related-contract state.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RelatedResolveMode {
    /// Local store only; never fetches.
    LocalOnly,
    /// Local store only; the caller defers the fetch off the serial loop.
    Defer,
    /// Local store, then this node's own fetch.
    Network,
}

/// Verdict on the stored state for the corrupted-state recovery check.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::contract::executor) enum LocalVerdict {
    Valid,
    Invalid,
    Unknown,
}

/// Classify an error from `validate_state` run on the STORED state.
///
/// `Invalid` only for a failure the guest itself produced about those bytes:
/// an error the contract returned (`ContractExecError::ContractError`, which
/// includes deserialization and invalid-state errors) or a guest trap
/// (`WasmError::Runtime`). Every other class is the host failing to reach a
/// verdict and is `Unknown`: timeouts, scheduler overload, a host-side compute
/// budget (`OutOfGas`, `WasmError::OutOfGas`), instantiation / compile / memory
/// / IO / store errors, a missing contract, a malformed guest result
/// (`UnexpectedResult`, `InvalidGuestMemory`) and anything not named here.
/// Recovery replaces the stored state, so it needs a definite verdict.
fn classify_validate_error(e: &crate::wasm_runtime::ContractError) -> LocalVerdict {
    use crate::wasm_runtime::engine::WasmError;
    use crate::wasm_runtime::{ContractExecError, RuntimeInnerError};
    #[allow(clippy::wildcard_enum_match_arm)] // every other class is Unknown by design
    match e.deref() {
        RuntimeInnerError::ContractExecError(ContractExecError::ContractError(_)) => {
            LocalVerdict::Invalid
        }
        RuntimeInnerError::WasmError(WasmError::Runtime(_)) => LocalVerdict::Invalid,
        _ => LocalVerdict::Unknown,
    }
}

/// Outcome of `resolve_related_verified`.
enum RelatedResolution {
    Resolved(HashMap<ContractInstanceId, Option<State<'static>>>),
    Missing(Vec<ContractInstanceId>),
}

// ============================================================================
// Single Executor Implementation
// ============================================================================

// ============================================================================
// Bridged methods - shared production logic for Runtime and MockWasmRuntime
// ============================================================================

/// Tracks newly written contract artifacts during new-contract puts so every
/// error path before initial state persistence rolls them back uniformly.
#[derive(Default)]
pub(super) struct PendingNewContractRollback {
    pub(super) remove_contract: bool,
    pub(super) charged_wasm: Option<usize>,
    pub(super) init_started: bool,
}

impl PendingNewContractRollback {
    pub(super) fn disarm(&mut self) {
        self.remove_contract = false;
        self.charged_wasm = None;
        self.init_started = false;
    }
}

#[allow(private_bounds)]
impl<R, S> Executor<R, S>
where
    R: crate::wasm_runtime::ContractRuntimeBridge + Send + Sync,
    S: crate::wasm_runtime::StateStorage + Send + Sync + 'static,
    <S as crate::wasm_runtime::StateStorage>::Error: Into<anyhow::Error>,
{
    /// This node's contract-exec WASM counters, or `None` for an executor with
    /// no `OpManager` (unit-test and local-only executors have no `Ring` to
    /// attribute the work to, and nothing reads the counters there).
    ///
    /// Returns a borrow rather than an `Arc` clone so a counter bump on the
    /// contract-handling loop costs one `Relaxed` `fetch_add` and nothing else —
    /// see `ring::contract_exec_metrics` for the cost note and for why an
    /// undifferentiated handler-entry span could not answer the storm question.
    #[inline]
    pub(super) fn contract_exec_metrics(
        &self,
    ) -> Option<&crate::ring::contract_exec_metrics::ContractExecMetrics> {
        self.op_manager
            .as_ref()
            .map(|om| om.ring.contract_exec_metrics())
    }

    /// Grow the summary/delta caches' COUNT target to cover the node's live
    /// hosted-contract count before a summarize/delta computation, so the
    /// interest-heartbeat's hosted working set stays cached across cycles (no
    /// cold-module recompile). Tied to the real count via
    /// `Ring::hosting_contracts_count()`, clamped `[COUNT_MIN, COUNT_MAX]`. The
    /// byte budget (fixed at construction) is the independent hard RAM backstop —
    /// this only moves the COUNT target.
    ///
    /// This covers the hosted set; the small tail of contracts that are in use but
    /// already evicted from the hosted set (evicted-but-in-use, #4610) can make the
    /// true summarize working set — `(is_hosting || contract_in_use) &&
    /// state_present` — slightly exceed `hosting_contracts_count()`. The
    /// `COUNT_MARGIN` slack absorbs the common case; any residual simply recomputes
    /// harmlessly on the slow path.
    ///
    /// O(1) when already sized (the common case after warm-up): a count read plus a
    /// compare. `LruCache::resize` grows lazily (no preallocation), so memory
    /// tracks actual entries, not the cap.
    fn ensure_cache_covers_hosted_set(&mut self) {
        use std::num::NonZeroUsize;

        let Some(om) = self.op_manager.as_ref() else {
            return;
        };
        let hosted = om.ring.hosting_contracts_count();
        let needed = crate::contract::executor::summary_cache_count_target(hosted);
        // needed >= SUMMARY_CACHE_COUNT_MIN > 0 by construction (summary_cache_count_target clamps); unwrap_or is just panic-proofing.
        // Each lock is held for one compare-and-grow only (see
        // `SharedSummaryCache`'s locking rule).
        use crate::contract::executor::lock_fast_path_cache;
        {
            let mut summary_cache = lock_fast_path_cache(&self.summary_cache);
            if needed > summary_cache.cap().get() {
                summary_cache.grow(NonZeroUsize::new(needed).unwrap_or(NonZeroUsize::MIN));
            }
        }
        let mut delta_cache = lock_fast_path_cache(&self.delta_cache);
        if needed > delta_cache.cap().get() {
            delta_cache.grow(NonZeroUsize::new(needed).unwrap_or(NonZeroUsize::MIN));
        }
    }

    pub(in crate::contract::executor) fn bridged_lookup_key(
        &self,
        instance_id: &ContractInstanceId,
    ) -> Option<ContractKey> {
        let code_hash = self.runtime.code_hash_from_id(instance_id)?;
        Some(ContractKey::from_id_and_code(*instance_id, code_hash))
    }

    /// The stored parameters for `key`, but only if they are the parameters its
    /// instance id was derived from.
    ///
    /// The params row is keyed by instance id alone, and every operation that
    /// arrives without code runs the contract with what it finds there. A row
    /// whose parameters do not derive the instance id, under the code hash the
    /// instance->code index holds for it, is treated as absent rather than
    /// used. The next verified container for the instance rewrites it.
    ///
    /// With no index row there is no code hash to check against and nothing to
    /// protect: every path that runs or serves a contract resolves its code
    /// through that index, so such a contract cannot be run either way. The
    /// params are returned unchecked, which keeps that case's existing errors.
    /// That relies on one contract's operations being serialized node-wide (the
    /// contract-handling loop runs them one at a time), so the instance cannot
    /// gain an index row part-way through an operation that read its parameters
    /// here, such as the initial-state install that writes them back.
    pub(in crate::contract::executor) async fn verified_stored_params(
        &self,
        key: &ContractKey,
    ) -> Result<Option<Parameters<'static>>, ExecutorError> {
        let Some(params) = self
            .state_store
            .get_params(key)
            .await
            .map_err(ExecutorError::other)?
        else {
            return Ok(None);
        };
        let Some(code_hash) = self.runtime.code_hash_from_id(key.id()) else {
            return Ok(Some(params));
        };
        let encoded_code_hash =
            ContractKey::from_id_and_code(*key.id(), code_hash).encoded_code_hash();
        match ContractKey::from_params(encoded_code_hash.clone(), params.clone()) {
            Ok(derived) if derived.id() == key.id() => Ok(Some(params)),
            _ => {
                // WARN, not debug: a row that fails this check means the node was
                // holding parameters it cannot vouch for, which an operator should
                // be able to see in a release build. Once per contract per process,
                // because the refusal repeats on every read (summaries run on each
                // interest heartbeat). Bounded; past the bound it keeps warning
                // rather than going quiet.
                const REPORTED_CAP: usize = 4096;
                static REPORTED: std::sync::LazyLock<
                    crate::util::CompactDashSet<ContractInstanceId>,
                > = std::sync::LazyLock::new(crate::util::CompactDashSet::new);
                let first_report = REPORTED.len() >= REPORTED_CAP || REPORTED.insert(*key.id());
                if first_report {
                    tracing::warn!(
                        contract = %key,
                        code_hash = %encoded_code_hash,
                        params_len = params.as_ref().len(),
                        "Stored parameters for this contract do not derive its instance id, \
                         so this node will not run or serve it. Re-PUT the contract (for \
                         example `fdev publish` of the same contract) to repair them"
                    );
                } else {
                    tracing::debug!(
                        contract = %key,
                        "Stored contract parameters still do not derive the instance id"
                    );
                }
                Ok(None)
            }
        }
    }

    pub(in crate::contract::executor) async fn bridged_fetch_contract(
        &mut self,
        key: ContractKey,
        return_contract_code: bool,
    ) -> Result<(Option<WrappedState>, Option<ContractContainer>), ExecutorError> {
        tracing::debug!(
            contract = %key,
            return_code = return_contract_code,
            "fetching contract"
        );
        let result = self.perform_contract_get(return_contract_code, key).await;
        if let Ok((Some(ref state), ref code)) = result {
            let hash = blake3::hash(state.as_ref());
            tracing::debug!(
                contract = %key,
                state_size = state.as_ref().len(),
                state_hash = %hash,
                has_code = code.is_some(),
                "fetched contract state"
            );
        }
        match result {
            Ok((state, code)) => Ok((state, code)),
            Err(err) => Err(err),
        }
    }

    /// Cleans up any partial state persisted by `StateStore::store` when a
    /// new-contract store errors (for example if `store_params` failed after
    /// state committed). If deletion fails, disarms code and wasm-charge
    /// rollback so partial state is not stranded without code while leaving
    /// `init_started` intact for `rollback_pending_new_contract`.
    pub(super) async fn cleanup_partial_state_on_store_err(
        &mut self,
        key: &ContractKey,
        pending: &mut PendingNewContractRollback,
    ) {
        if let Err(del_err) = self.state_store.delete(key).await {
            tracing::warn!(
                contract = %key,
                error = %del_err,
                "failed to delete partial state after state_store.store error; \
                 keeping contract code and index"
            );
            pending.remove_contract = false;
            pending.charged_wasm = None;
        }
    }

    /// Rolls back newly stored contract code, its disk-budget wasm charge, and
    /// any active `init_tracker` entry when a new-contract put fails before
    /// persisting state.
    pub(super) fn rollback_pending_new_contract(
        &mut self,
        key: &ContractKey,
        pending: PendingNewContractRollback,
    ) {
        // Code that does not compile leaves nothing in the compile cache, so
        // its assumed compiled size must not stay charged.
        if let (Some(blob_len), Some(op_manager)) = (pending.charged_wasm, &self.op_manager)
            && !self.runtime.code_compiled(key.code_hash())
        {
            op_manager.ring.release_uncompiled_code(blob_len);
        }
        if pending.remove_contract {
            let removed_ok = match self.runtime.remove_contract(key) {
                Ok(()) => true,
                Err(e) => {
                    tracing::warn!(
                        contract = %key,
                        error = %e,
                        "failed to remove contract during upsert rollback"
                    );
                    false
                }
            };
            // Reverse the wasm disk-budget charge (#4683) only when the blob was
            // actually deleted from disk (if another instance now references the
            // same code hash or removal failed, the blob remains on disk).
            if let (Some(blob_len), Some(op_manager)) = (pending.charged_wasm, &self.op_manager) {
                if removed_ok && !self.runtime.code_blob_stored(key.code_hash()) {
                    op_manager.ring.record_wasm_removed(blob_len);
                }
            }
        }
        if pending.init_started {
            if let Some(dropped_count) = self.init_tracker.fail_initialization(key) {
                tracing::warn!(
                    contract = %key,
                    dropped_operations = dropped_count,
                    "Contract initialization failed, dropping queued operations"
                );
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(in crate::contract::executor) async fn bridged_upsert_contract_state(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
    ) -> Result<UpsertResult, ExecutorError> {
        self.bridged_upsert_contract_state_inner(
            key,
            update,
            related_contracts,
            code,
            false,
            super::UpsertBroadcastPolicy::Always,
        )
        .await
    }

    pub(in crate::contract::executor) async fn bridged_upsert_contract_state_with_policy(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
        broadcast_policy: super::UpsertBroadcastPolicy,
    ) -> Result<UpsertResult, ExecutorError> {
        self.bridged_upsert_contract_state_inner(
            key,
            update,
            related_contracts,
            code,
            false,
            broadcast_policy,
        )
        .await
    }

    /// Inner implementation of [`bridged_upsert_contract_state`].
    ///
    /// `defer_related_fetch` controls what happens when validation/merge needs
    /// a related contract that is not held locally:
    /// - `false` (the default, used by `upsert_contract_state`): fetch it from
    ///   the network inline, awaiting the GET (legacy behavior).
    /// - `true` (used by `upsert_contract_state_deferrable`): do NOT fetch
    ///   inline. Roll back any partial work via the normal error path and
    ///   return [`ExecutorError::defer_related_fetch`] carrying the missing ids,
    ///   so the caller can off-load the GET from the serial event loop and
    ///   re-run the upsert with the states supplied. See issue #4391.
    ///
    /// `broadcast_policy` controls leg 4 (`BroadcastStateChange`) of
    /// `finalize_state_commit`. Local fan-out legs always run.
    pub(in crate::contract::executor) async fn bridged_upsert_contract_state_inner(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
        defer_related_fetch: bool,
        broadcast_policy: super::UpsertBroadcastPolicy,
    ) -> Result<UpsertResult, ExecutorError> {
        // CRITICAL: When a ContractContainer is provided, use its key instead of the passed-in key.
        let key = if let Some(ref container) = code {
            let container_key = container.key();
            if key.id() != container_key.id() {
                tracing::error!(
                    passed_key = %key,
                    container_key = %container_key,
                    "CRITICAL: Contract key instance ID mismatch - passed key doesn't match container"
                );
                return Err(ExecutorError::other(anyhow::anyhow!(
                    "contract key instance ID mismatch"
                )));
            }
            container_key
        } else {
            // #4978: with no container in hand the caller's code hash is all we
            // have, and UPDATE is the one verb whose wire type carries a full
            // `ContractKey` — so a client that can only supply an instance id
            // hands us a code hash that names no blob, and the
            // `code_blob_stored(key.code_hash())` gate below rejects the UPDATE
            // with `MissingContract` even though this node holds the contract.
            // GET and SUBSCRIBE never hit this because they carry only an
            // instance id and are resolved by `lookup_key`.
            //
            // Concretely that is `fdev update`, which fills in an all-zero
            // `CodeHash` placeholder, and any other client that sends a
            // well-formed but wrong 32-byte hash. It is NOT yet the TypeScript
            // SDK's `fromInstanceId()`: that emits a present-but-EMPTY code
            // vector, which stdlib 0.8.5's `ContractKey::try_decode_fbs`
            // refuses at the wire boundary, so it never reaches this function.
            // Relaxing that decode to `Option<CodeHash>` is the stdlib half,
            // deliberately sequenced after this one — this is the core-side
            // resolution that makes a `None` answerable.
            //
            // Resolve the same way the rest of the store already does
            // (`ContractStore::fetch_contract`, `Runtime::contract_module_inner`):
            // the instance id is derived from the code hash and the parameters,
            // so the store's instance->code row is the authoritative answer and
            // a correct caller-supplied hash resolves to itself. This is also
            // what keeps a placeholder hash out of the DURABLE hosting-metadata
            // row, which `storages/redb.rs` and `storages/sqlite.rs` write from
            // `key.code_hash()` and read back to rebuild the key on restart.
            //
            // When this node has no row for the instance (it does not hold the
            // contract) the caller's key is kept unchanged, so the existing
            // `MissingContract` / auto-fetch behaviour is untouched.
            match self.bridged_lookup_key(key.id()) {
                Some(resolved) => resolved,
                None => {
                    // Worth a line: after this change an unresolvable instance
                    // is the ONLY way to reach the `MissingContract` below with
                    // a caller-supplied hash, and `ContractKey`'s `Display` is
                    // instance-only, so nothing else in the log distinguishes
                    // "no index row for this instance" from "this hash names no
                    // blob".
                    tracing::debug!(
                        contract = %key,
                        caller_code_hash = ?key.code_hash(),
                        "update: no instance->code row for this contract; keeping \
                         the caller's code hash (this node does not hold it)"
                    );
                    key
                }
            }
        };

        // Opportunistically clean up any stale initializations to prevent resource leaks
        let now = now_nanos();
        let stale = self
            .init_tracker
            .cleanup_stale_initializations(STALE_INIT_THRESHOLD, now);
        for info in stale {
            tracing::warn!(
                contract = %info.key,
                age_secs = info.age.as_secs(),
                dropped_ops = info.dropped_ops,
                "Cleaned up stale contract initialization (possible bug or timeout)"
            );
        }

        // Check if this contract is currently being initialized
        match self.init_tracker.check_and_maybe_queue(
            &key,
            code.is_some(),
            update.clone(),
            related_contracts.clone(),
            now,
        ) {
            InitCheckResult::NotInitializing => {
                // Continue with normal processing below
            }
            InitCheckResult::PutDuringInit => {
                return Err(ExecutorError::request(StdContractError::Put {
                    key,
                    cause: "contract is already being initialized".into(),
                }));
            }
            InitCheckResult::QueueFull => {
                tracing::warn!(
                    contract = %key,
                    limit = MAX_QUEUED_OPS_PER_CONTRACT,
                    "Contract initialization queue full, rejecting operation"
                );
                // Use the typed `ContractQueueFull` marker so the same
                // amplification suppression and DEBUG log severity that
                // the per-contract fair queue gets via
                // `send_queue_full_response` also applies here. Without
                // the typed marker, an init-queue-full looks like a
                // generic StdContractError::Update to callers and
                // re-enters the `try_auto_fetch_contract` /
                // `ResyncRequest` paths. Issue #4251.
                return Err(ExecutorError::other(super::ContractQueueFull));
            }
            InitCheckResult::Queued { queue_size } => {
                tracing::info!(
                    contract = %key,
                    queue_size,
                    "Operation queued during contract initialization"
                );
                return Ok(UpsertResult::NoChange);
            }
        }
        if let Either::Left(ref state) = update {
            let hash = blake3::hash(state.as_ref());
            tracing::debug!(
                contract = %key,
                state_size = state.as_ref().len(),
                state_hash = %hash,
                phase = "upsert_start",
                "Upserting contract state"
            );
        }
        // Existing contracts persist verified container params via `ensure_params`
        // after `store_contract`; new contracts persist params atomically via
        // `state_store.store()` once validated.
        let params = if let Some(code) = &code {
            code.params()
        } else {
            self.verified_stored_params(&key).await?.ok_or_else(|| {
                tracing::warn!(
                    contract = %key,
                    is_delta = matches!(update, Either::Right(_)),
                    "Contract parameters not found in state_store"
                );
                ExecutorError::request(StdContractError::Put {
                    key,
                    cause: "missing contract parameters".into(),
                })
            })?
        };

        // Classify new vs existing contract BEFORE mutating `contract_store`,
        // disk accounting, or `init_tracker`. Non-`MissingContract` storage
        // errors are propagated immediately so an inconclusive read can never
        // arm new-contract rollback against an already-hosted contract.
        let is_new_contract = match self.state_store.get(&key).await {
            Ok(_) => false,
            Err(StateStoreError::MissingContract(_)) => true,
            Err(
                err @ (StateStoreError::Any(_)
                | StateStoreError::StateTooLarge { .. }
                | StateStoreError::ParametersTooLarge { .. }),
            ) => {
                return Err(ExecutorError::other(err));
            }
        };

        // A delta cannot initialize a contract that has no persisted state yet.
        // Reject before storing code or starting initialization so we neither
        // write an orphan blob nor enter `init_tracker` on a path that can
        // never reach `complete_initialization`.
        if is_new_contract && matches!(update, Either::Right(_)) {
            tracing::warn!(
                contract = %key,
                phase = "upsert_failed",
                "Missing contract for delta upsert"
            );
            return Err(ExecutorError::request(StdContractError::MissingContract {
                key: key.into(),
            }));
        }

        // Parameter size bound for a contract new to this node, checked before
        // its code, state or parameters are stored. This is the chokepoint every
        // network path reaches (PUT store, GET-reply caching, auto-fetch); an
        // already-stored contract is never checked, so parameters stored before
        // the bound existed keep working.
        if is_new_contract {
            if let Err(too_large) = crate::wasm_runtime::check_new_contract_parameters(&params) {
                tracing::warn!(
                    contract = %key,
                    size_bytes = too_large.size,
                    limit_bytes = too_large.limit,
                    "Rejecting new contract: parameters too large"
                );
                return Err(ExecutorError::request(StdContractError::Put {
                    key,
                    cause: too_large.to_string().into(),
                }));
            }
        }

        let instance_already_indexed = self.bridged_lookup_key(key.id()).is_some();

        let mut pending = PendingNewContractRollback::default();
        let result: Result<UpsertResult, ExecutorError> = async {
            // Track if we stored a new contract. `pending` records newly stored
            // contract code, its disk-budget wasm charge (#4683), and any active
            // `init_tracker` slot so every error path before initial state
            // persistence rolls them back uniformly.
            let contract_was_provided =
                // Dedup probe keyed by CODE HASH, not instance id (#4218): a new
                // instance of already-stored code (same code hash, different params)
                // must take the "already in store" branch below so it is only
                // indexed — never re-stored and never charged against the disk
                // budget a second time. The old `fetch_contract_code` probe was
                // instance-keyed and reported such a second instance as absent,
                // double-counting the shared blob (visible across pool executors,
                // whose instance indexes previously diverged).
                if !self.runtime.code_blob_stored(key.code_hash()) {
                    if let Some(ref contract_code) = code {
                        tracing::debug!(
                            contract = %key,
                            phase = "store_contract",
                            "Storing new contract"
                        );

                        // Disk-budget admission gate for the NEW (deduped) code blob
                        // (#4683): the code was not already on disk
                        // (`fetch_contract_code` returned None), so charge its bytes.
                        // Reject before the store so nothing lands; no rollback of the
                        // blob is needed since it was never written.
                        let blob_len = contract_code.data().len();
                        let compiled = self.runtime.code_compiled(key.code_hash());
                        if let Some(op_manager) = &self.op_manager {
                            if let Err(over) = op_manager.ring.admit_wasm_write(blob_len, compiled) {
                                tracing::warn!(
                                    contract = %key,
                                    %over,
                                    "Rejecting PUT: disk budget exceeded (contract code)"
                                );
                                return Err(ExecutorError::request(StdContractError::Put {
                                    key,
                                    cause: over.to_string().into(),
                                }));
                            }
                        }

                        self.runtime
                            .store_contract(contract_code.clone())
                            .map_err(ExecutorError::other)?;
                        // Charge the newly-written blob to the disk tracker NOW
                        // (#4683), before the state gate runs later in this same
                        // PUT. This (a) makes the state gate's aggregate include the
                        // wasm just stored, so a single PUT can't pass both the wasm
                        // and state gates independently and overshoot the budget, and
                        // (b) makes a burst of distinct-code PUTs visible to each
                        // other's admission check within one 60s du-walk window. The
                        // next `refresh_wasm` reconciles the counter against ground
                        // truth. Rolled back via `pending` if a new-contract PUT
                        // fails before initial state persistence.
                        let charged = if let Some(op_manager) = &self.op_manager {
                            op_manager.ring.record_wasm_write(blob_len, compiled);
                            Some(blob_len)
                        } else {
                            None
                        };
                        if is_new_contract {
                            pending.remove_contract = true;
                            pending.charged_wasm = charged;
                        }
                        true
                    } else {
                        // Bug #2306: This should never happen for PUT operations because they
                        // always provide the contract code. If we hit this path during a PUT,
                        // it indicates the contract code was lost somewhere in the flow.
                        tracing::error!(
                            contract = %key,
                            key_code_hash = ?key.code_hash(),
                            code_provided = code.is_some(),
                            is_delta = matches!(update, Either::Right(_)),
                            phase = "missing_contract_error",
                            "Contract not in store and no code provided"
                        );
                        return Err(ExecutorError::request(StdContractError::MissingContract {
                            key: key.into(),
                        }));
                    }
                } else if let Some(ref contract_code) = code {
                    // Contract code already on disk, but this may be a NEW instance of
                    // it: instances that reuse the same WASM with different parameters
                    // (e.g. different River rooms) each need their own
                    // instance→code row, or `lookup_key()` fails for the new
                    // instance id. See issue #2380.
                    //
                    // This goes through `store_contract`, NOT through a bare
                    // index-write helper, and that is the point. `store_contract` is
                    // the store's ONE guarded ingress: it verifies that the key is
                    // derived from the code and parameters in hand (see
                    // `ContractStore::verify_contract_identity`) before it writes
                    // anything, and its own fast paths then do exactly the
                    // "just index this instance" work this branch needs — the blob is
                    // already on disk, so no blob is rewritten and no byte is
                    // re-charged against the disk budget.
                    //
                    // It used to call `ContractStore::ensure_key_indexed` directly,
                    // which wrote the durable instance→code row with no derivation
                    // check at all. That made this — the COMMON path, since any
                    // contract reusing an already-stored binary lands here — an
                    // unverified second ingress to the same index that
                    // `store_contract` guards. Two writers of one durable row, one
                    // guarded and one not, is the structure to avoid; do NOT
                    // reintroduce a direct index write here.
                    //
                    // Only reached when code was provided in this request. With no
                    // code this is a state-only update to a contract that is already
                    // indexed, and there is nothing to verify against.
                    self.runtime
                        .store_contract(contract_code.clone())
                        .map_err(ExecutorError::other)?;
                    if is_new_contract && !instance_already_indexed {
                        pending.remove_contract = true;
                    }
                    true
                } else {
                    false
                };

            // For already-persisted contracts (`!is_new_contract`), persist
            // verified container params now because the merge path calls
            // `state_store.update()` (which writes state only). New contracts
            // persist params atomically via `state_store.store()` once validated.
            if !is_new_contract && code.is_some() {
                match self.state_store.ensure_params(key, params.clone()).await {
                    // Charge the parameters just written (a held contract with
                    // a missing params row), so the disk accounting and the
                    // hosting cache's next refresh count them. Idempotent.
                    Ok(()) => {
                        if let Some(op_manager) = &self.op_manager {
                            op_manager.ring.record_params_write(&key, params.size());
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            contract = %key,
                            error = %e,
                            "Failed to persist contract parameters to state_store"
                        );
                    }
                }
            }

            // A contract that declares `__frnt__update_validates` checks its own
            // input and output in `update_state`. For such a contract, with a state
            // already stored that this process has verified, the checks the node
            // would repeat around `update_state` are skipped. A fresh store is
            // always validated in full.
            //
            // The one-time check of the stored state (see
            // `verified_stored_state_hash`) is intentionally one extra
            // `validate_state` per (key, stored-state hash) per process. It returns
            // the hash of the bytes it verified, and every skip below also requires
            // the state `update_state` merges into (`current_state`, read later) to
            // hash to exactly that value; otherwise the full path runs.
            let verified_hash = if is_new_contract {
                None
            } else {
                self.verified_stored_state_hash(&key, &params).await
            };
            self.apply_test_replace_after_gate(&key).await?;
            // Whether the incoming state's own validation is skipped. Confirmed
            // against `current_state` below; if the stored state changed since it
            // was verified, the validation is performed there instead.
            let incoming_validation_skipped = verified_hash.is_some();

            // Applied-payload record (`crate::ring::applied_payloads`). The hash is
            // taken here, before `update` is consumed, and recorded ONLY at the
            // commit points below: a merge that committed a changed state, and an
            // incoming state byte-identical to the stored one, are recorded. A
            // merge that left the state unchanged is NOT (it may be a silent
            // refusal), nor is a refused, failed, deferred or init-queued merge,
            // so all of those can be retried. A non-merge
            // replacement (initial install, corrupted-state recovery) resets the
            // record instead. Local-mode paths without an `op_manager` skip all of
            // it.
            let applied_payloads = self
                .op_manager
                .as_ref()
                .map(|m| m.ring.applied_payloads.clone());
            let applied_hash = applied_payloads.as_ref().map(|set| match &update {
                Either::Left(state) => set.payload_hash(false, state.as_ref()),
                Either::Right(delta) => set.payload_hash(true, delta.as_ref()),
            });
            let record_absorbed = |applied_payloads: &Option<
                std::sync::Arc<crate::ring::applied_payloads::AppliedPayloads>,
            >| {
                if let (Some(set), Some(hash)) = (applied_payloads, applied_hash) {
                    set.record_absorbed(&key, hash);
                }
            };

            // Save the incoming full state (if any) for potential corrupted-state recovery.
            // When the stored state is corrupted, WASM merge fails. If we have a validated
            // incoming full state, we can replace the corrupted state with it.
            let incoming_full_state = match &update {
                Either::Left(state) => Some(state.clone()),
                Either::Right(_) => None,
            };

            // If this is a new contract being stored with full state, mark it as initializing
            if is_new_contract && contract_was_provided && matches!(update, Either::Left(_)) {
                tracing::debug!(
                    contract = %key,
                    "Starting contract initialization - queueing subsequent operations"
                );
                if let Err(e) = self.init_tracker.start_initialization(key, now_nanos()) {
                    tracing::warn!(
                        contract = %key,
                        error = %e,
                        limit = MAX_CONCURRENT_INITIALIZATIONS,
                        "Too many concurrent initializations, rejecting PUT"
                    );
                    return Err(ExecutorError::request(StdContractError::Put {
                        key,
                        cause: "node is too busy: too many contracts initializing simultaneously, \
                                try again later"
                            .into(),
                    }));
                }
                pending.init_started = true;
            }

            let mut updates = match update {
                Either::Left(incoming_state) => {
                    // Fast-reject oversized state before expensive WASM validation.
                    // A malicious contract could return `Valid` for any state, so this check must
                    // happen at the node level before any WASM execution.
                    let incoming_size = incoming_state.as_ref().len();
                    if incoming_size > MAX_STATE_SIZE {
                        crate::contract::record_state_size_rejection(
                            crate::contract::StateSizeRejectionStage::PreWasmFullState,
                            incoming_size,
                        );
                        tracing::warn!(
                            contract = %key,
                            size_bytes = incoming_size,
                            limit_bytes = MAX_STATE_SIZE,
                            "Rejecting oversized state before WASM validation"
                        );
                        return Err(ExecutorError::request(StdContractError::Put {
                            key,
                            cause: format!(
                                "state size {incoming_size} bytes exceeds maximum allowed \
                                 {MAX_STATE_SIZE} bytes"
                            )
                            .into(),
                        }));
                    }

                    let result = if incoming_validation_skipped {
                        // The contract's `update_state` validates the incoming
                        // state itself, and the stored state it merges into has
                        // been verified.
                        ValidateResult::Valid
                    } else {
                        self.fetch_related_for_validation(
                            &key,
                            &params,
                            &incoming_state,
                            defer_related_fetch,
                        )
                        .await?
                    };
                    match result {
                        ValidateResult::Valid => {
                            tracing::debug!(
                                contract = %key,
                                phase = "validation_complete",
                                "Incoming state is valid"
                            );

                            if is_new_contract {
                                tracing::debug!(
                                    contract = %key,
                                    phase = "store_initial_state",
                                    "Contract is new, storing initial state"
                                );
                                let state_to_store = incoming_state.clone();
                                let written_bytes = state_to_store.as_ref().len();
                                // Disk-budget admission gate (#4683): reject BEFORE
                                // the store if this write would push aggregate disk
                                // past the budget. No bytes have landed yet, so the
                                // unified error rollback removes the contract code
                                // we just stored and clears the init tracker; the
                                // rejection rides `PutMsg::Error` to the client and
                                // network via the non-fatal `StdContractError::Put`.
                                if let Some(op_manager) = &self.op_manager {
                                    if let Err(over) =
                                        op_manager.ring.admit_state_write(
                                            &key,
                                            written_bytes,
                                            params.size(),
                                        )
                                    {
                                        tracing::warn!(
                                            contract = %key,
                                            %over,
                                            "Rejecting PUT: disk budget exceeded"
                                        );
                                        return Err(ExecutorError::request(StdContractError::Put {
                                            key,
                                            cause: over.to_string().into(),
                                        }));
                                    }
                                }
                                // Initial install: the state is about to be
                                // replaced without a merge, so nothing recorded
                                // before (for example ahead of an eviction whose
                                // reset was missed) describes it. Reset BEFORE the
                                // store: clearing early only loses skips, while a
                                // reset after the store would leave a window in
                                // which a stale record describes the new state.
                                if let Some(set) = &applied_payloads {
                                    set.reset(&key);
                                }
                                if let Some(op_manager) = &self.op_manager {
                                    op_manager.broadcast_dedup_cache.remove_contract(&key);
                                }
                                self.stored_state_verified
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .invalidate(&key);
                                if let Err(err) = self
                                    .state_store
                                    .store(key, state_to_store, params.clone())
                                    .await
                                {
                                    self.cleanup_partial_state_on_store_err(&key, &mut pending)
                                        .await;
                                    return Err(ExecutorError::other(err));
                                }
                                // State and params are now durably persisted; disarm
                                // error rollback and complete initialization below.
                                pending.disarm();
                                // State-write chokepoint: delegate the three
                                // mandatory side effects (bump generation,
                                // refresh hosting-cache snapshot, report
                                // StateBytesWritten) to `Ring::commit_state_write`.
                                // See its rustdoc and `RuntimePool::remove_contract`
                                // for the EvictContract re-host race this closes.
                                if let Some(op_manager) = &self.op_manager {
                                    // Parameters first, so the hosting-cache
                                    // refresh in `commit_state_write` charges them.
                                    op_manager.ring.record_params_write(&key, params.size());
                                    op_manager.ring.commit_state_write(&key, written_bytes);
                                }

                                let completion_now = now_nanos();
                                // The state this node ends up holding. Starts as
                                // the incoming state and advances as queued
                                // operations replay onto it below, so the fan-out
                                // at the end of this branch reports what was
                                // actually installed. Before this was hoisted, the
                                // branch fanned out the PRE-replay state AFTER each
                                // replay had already fanned out a newer one, so the
                                // last thing a subscriber saw was the oldest state
                                // (harmless for peers, which CRDT-merge, but not
                                // for a delegate handed a full state).
                                let mut installed_state = incoming_state.clone();
                                // Set when a queued-operation replay commits. Each
                                // replay goes through `commit_state_update`, which
                                // runs the full fan-out itself, so the finalize at
                                // the end of this branch would emit `installed_state`
                                // a SECOND time — re-running every subscribed
                                // delegate on a state that did not change, and
                                // duplicating the WS and network notifications
                                // (found by the external review pass).
                                let mut replay_committed = false;
                                if let Some(completion_info) = self
                                    .init_tracker
                                    .complete_initialization(&key, completion_now)
                                {
                                    let init_duration = completion_info.init_duration;
                                    if init_duration > SLOW_INIT_THRESHOLD {
                                        tracing::warn!(
                                            contract = %key,
                                            queued_operations = completion_info.queued_ops.len(),
                                            init_duration_ms = init_duration.as_millis(),
                                            threshold_ms = SLOW_INIT_THRESHOLD.as_millis(),
                                            "Contract initialization took longer than expected"
                                        );
                                    } else {
                                        tracing::info!(
                                            contract = %key,
                                            queued_operations = completion_info.queued_ops.len(),
                                            init_duration_ms = init_duration.as_millis(),
                                            "Contract initialization complete"
                                        );
                                    }

                                    // Replay queued operations that arrived during initialization.
                                    // These were UPDATE operations that couldn't proceed while the
                                    // contract was being initialized. Now that initialization is
                                    // complete, we apply them in order to the stored state.
                                    replay_committed = self
                                        .replay_queued_ops(
                                            key,
                                            &params,
                                            &mut installed_state,
                                            completion_info.queued_ops,
                                            completion_now,
                                        )
                                        .await;
                                }

                                tracing::info!(
                                    contract = %key,
                                    new_size_bytes = installed_state.as_ref().len(),
                                    phase = "update_complete",
                                    event = "initial_state_installed",
                                    "Contract initial state installed"
                                );
                                // The very first state install for a contract on
                                // this node owes the SAME post-store fan-out the
                                // merge path performs, and this branch is the one
                                // a ResyncResponse-driven apply takes whenever the
                                // `state_store` entry is missing — so a consumer
                                // dropped here misses every cross-node delivery
                                // that recovers via resync. Hand-inlining a subset
                                // is how #5481 happened (delegates were the
                                // dropped leg, after WS clients had already been
                                // the dropped leg once before). Call the helper;
                                // do not re-inline.
                                if replay_committed {
                                    if let Some(op_manager) = &self.op_manager {
                                        op_manager.broadcast_coverage.no_fan_out(key.id());
                                    }
                                    // The last successful replay already ran the
                                    // full fan-out with exactly this state via
                                    // `commit_state_update`. Emitting it again
                                    // would run every subscribed delegate twice on
                                    // an unchanged state.
                                    tracing::debug!(
                                        contract = %key,
                                        event = "install_fan_out_skipped_after_replay",
                                        "Queued-operation replay already fanned out the \
                                         installed state; not emitting it twice"
                                    );
                                } else {
                                    let in_use = self
                                        .op_manager
                                        .as_ref()
                                        .is_some_and(|op| op.ring.contract_in_use(&key));
                                    // Defensive byte-identity guard: a queued replay that
                                    // changes state sets `replay_committed` and takes the
                                    // branch above, but checking here ensures we never
                                    // suppress a fresh install whose bytes differ from input.
                                    let broadcast = in_use
                                        || broadcast_policy == super::UpsertBroadcastPolicy::Always
                                        || incoming_full_state.as_ref().is_none_or(|inc| {
                                            installed_state.as_ref() != inc.as_ref()
                                        });
                                    self.finalize_state_commit(
                                        &key,
                                        &params,
                                        &installed_state,
                                        broadcast,
                                    )
                                    .await;
                                }

                                // NOTE: the RETURN value stays `incoming_state`
                                // rather than `installed_state` — that is
                                // pre-existing behaviour with its own callers
                                // (PUT-response summary), and changing it is a
                                // separate, client-visible decision. The fan-out
                                // above is what subscribers observe, and that is
                                // now the state this node actually holds.
                                return Ok(UpsertResult::Updated(incoming_state));
                            }
                        }
                        ValidateResult::Invalid => {
                            return Err(ExecutorError::request(StdContractError::invalid_put(key)));
                        }
                        ValidateResult::RequestRelated(_) => {
                            // fetch_related_for_validation resolves RequestRelated internally.
                            // If this is reached, it indicates a logic error in the helper.
                            return Err(ExecutorError::request(StdContractError::Put {
                                key,
                                cause: "unexpected RequestRelated after related contract resolution"
                                    .into(),
                            }));
                        }
                    }

                    vec![UpdateData::State(incoming_state.clone().into())]
                }
                Either::Right(delta) => {
                    let delta_size = delta.as_ref().len();
                    if delta_size > MAX_STATE_SIZE {
                        tracing::warn!(
                            contract = %key,
                            size_bytes = delta_size,
                            limit_bytes = MAX_STATE_SIZE,
                            "Rejecting oversized delta before WASM update"
                        );
                        return Err(ExecutorError::request(StdContractError::Put {
                            key,
                            cause: format!(
                                "delta size {delta_size} bytes exceeds maximum allowed \
                                 {MAX_STATE_SIZE} bytes"
                            )
                            .into(),
                        }));
                    }
                    vec![UpdateData::Delta(delta)]
                }
            };

            let current_state = match self.state_store.get(&key).await {
                Ok(s) => s,
                Err(StateStoreError::MissingContract(_)) => {
                    tracing::warn!(
                        contract = %key,
                        phase = "upsert_failed",
                        "Missing contract for upsert"
                    );
                    return Err(ExecutorError::request(StdContractError::MissingContract {
                        key: key.into(),
                    }));
                }
                Err(StateStoreError::Any(err)) => return Err(ExecutorError::other(err)),
                Err(
                    err @ (StateStoreError::StateTooLarge { .. }
                    | StateStoreError::ParametersTooLarge { .. }),
                ) => {
                    return Err(ExecutorError::other(err));
                }
            };

            // Trust applies only to the exact bytes that were verified.
            let trusted_stored = verified_hash
                .is_some_and(|hash| *blake3::hash(current_state.as_ref()).as_bytes() == hash);
            if incoming_validation_skipped && !trusted_stored {
                tracing::debug!(
                    contract = %key,
                    event = "stored_state_changed_since_verified",
                    "Stored state changed after it was verified; using the full validation path"
                );
                if let Some(incoming) = &incoming_full_state {
                    let result = self
                        .fetch_related_for_validation(
                            &key,
                            &params,
                            incoming,
                            defer_related_fetch,
                        )
                        .await?;
                    // Same rejections as the incoming-state validation on the
                    // normal path.
                    match result {
                        ValidateResult::Valid => {}
                        ValidateResult::Invalid => {
                            return Err(ExecutorError::request(StdContractError::invalid_put(key)));
                        }
                        ValidateResult::RequestRelated(_) => {
                            return Err(ExecutorError::request(StdContractError::Put {
                                key,
                                cause: "unexpected RequestRelated after related contract resolution"
                                    .into(),
                            }));
                        }
                    }
                }
            }

            for (id, state) in related_contracts
                .states()
                .filter_map(|(id, c)| c.as_ref().map(|c| (id, c)))
            {
                updates.push(UpdateData::RelatedState {
                    related_to: *id,
                    state: state.clone(),
                });
            }

            // Short-circuit: if the incoming state is byte-identical to the stored
            // state, there is nothing to merge and no WASM call is needed.  This
            // is the dominant case for idempotent re-broadcasts (a peer re-pushes
            // the state it already received) and avoids the spurious
            // `merge_rejected_valid_local` INFO log that was firing every time the
            // dedup cache missed an already-current state.  See issue #4151.
            if let Some(ref full_incoming) = incoming_full_state {
                if full_incoming.as_ref() == current_state.as_ref() {
                    // Deterministic (zero-sampling) idempotency check on the
                    // identical-input case, cooldown-bounded — see the method's
                    // rustdoc. Runs BEFORE the NoChange fast-path return so a
                    // non-idempotent contract is flagged on the first identical
                    // re-push instead of waiting for the 1/32 sampled probe.
                    self.probe_identical_input_idempotency(&key, &params, &current_state);
                    tracing::debug!(
                        contract = %key,
                        state_size = current_state.size(),
                        event = "merge_skipped_identical",
                        "Incoming state is byte-identical to stored state — skipping WASM update_state"
                    );
                    // The incoming state IS the stored state: absorbed.
                    record_absorbed(&applied_payloads);
                    return Ok(UpsertResult::NoChange);
                }
            }

            let mut recovery_performed = false;
            // Set when the merge needed related state fetched in a second attempt;
            // its result then depends on inputs the probe's re-apply would not have.
            let mut related_retry_performed = false;
            let updated_state = match self
                .attempt_state_update(&params, &current_state, &key, &updates)
                .await
            {
                Ok(Either::Left(s)) => s,
                Ok(Either::Right(missing_related)) => {
                    // Contract's `update_state` returned `UpdateModification::requires(...)`,
                    // listing related contracts it needs to apply the delta. Try to
                    // fetch each one (local first, then network when op_manager is
                    // wired) and re-attempt the update with the fetched states
                    // surfaced as `UpdateData::RelatedState` entries — the same
                    // pattern the validate-side `fetch_related_for_validation`
                    // helper uses. Without this, every cross-node UPDATE that
                    // references a related contract not yet cached locally would
                    // fail with `MissingRelated` even though we could resolve it.
                    //
                    // Apply the same abuse-prevention guards the validate-side
                    // path enforces (see `contracts.md` Abuse prevention):
                    //   * Reject empty list (a contract MUST signal Valid via
                    //     a populated state, not an empty `requires`).
                    //   * Reject self-reference (no contract may ask for its
                    //     own state through this path).
                    //   * Cap at MAX_RELATED_CONTRACTS_PER_REQUEST so a
                    //     misbehaving contract can't fan out 50 network GETs.
                    //   * Dedup IDs so repeated declarations don't multiply
                    //     the fetch count.
                    if missing_related.is_empty() {
                        tracing::warn!(
                            contract = %key,
                            "update_state returned requires() with empty list"
                        );
                        return Err(ExecutorError::request(StdContractError::Update {
                            key,
                            cause: "contract requested related contracts but provided empty list"
                                .into(),
                        }));
                    }
                    let self_id = key.id();
                    if missing_related
                        .iter()
                        .any(|c| &c.contract_instance_id == self_id)
                    {
                        tracing::warn!(
                            contract = %key,
                            "update_state requires() included self-reference"
                        );
                        return Err(ExecutorError::request(StdContractError::Update {
                            key,
                            cause: "contract cannot request itself as a related contract".into(),
                        }));
                    }
                    let unique_ids: crate::util::DecisionHashSet<ContractInstanceId> = missing_related
                        .iter()
                        .map(|c| c.contract_instance_id)
                        .collect();
                    if unique_ids.len() > MAX_RELATED_CONTRACTS_PER_REQUEST {
                        tracing::warn!(
                            contract = %key,
                            requested = unique_ids.len(),
                            limit = MAX_RELATED_CONTRACTS_PER_REQUEST,
                            "update_state requires() exceeded MAX_RELATED_CONTRACTS_PER_REQUEST"
                        );
                        return Err(ExecutorError::request(StdContractError::Update {
                            key,
                            cause: format!(
                                "contract requested {} related contracts, limit is {}",
                                unique_ids.len(),
                                MAX_RELATED_CONTRACTS_PER_REQUEST
                            )
                            .into(),
                        }));
                    }

                    let mut fetched_updates = updates.clone();

                    if defer_related_fetch {
                        // DEFERRABLE mode (serial `contract_handling` loop): resolve
                        // LOCAL-ONLY. This path MUST NEVER call
                        // `fetch_related_via_network` (an inline network GET on the
                        // serial loop). Resolve each id from the local state_store;
                        // anything missing is surfaced via `DeferRelated` so the
                        // caller off-loads the fetch. On resume this re-enters with
                        // the state supplied as a `RelatedState` update entry (so
                        // `requires()` no longer lists it), OR — if a misbehaving
                        // contract keeps requiring it — hits the one-deferral cap →
                        // MissingRelated, never an inline network GET. See #4391.
                        //
                        // Like the validate-side resolver, this consults only the
                        // local state_store. A well-behaved contract's `requires()`
                        // does not list an id whose state was already folded into
                        // `updates` as `UpdateData::RelatedState`; one that
                        // re-requires it defers once, then the one-deferral cap
                        // converts the second `DeferRelated` to `MissingRelated`.
                        // Either way the no-inline-fetch invariant holds.
                        let mut missing = Vec::new();
                        for id in &unique_ids {
                            let resolved = if let Some(full_key) = self.bridged_lookup_key(id) {
                                self.state_store.get(&full_key).await.ok()
                            } else {
                                None
                            };
                            match resolved {
                                Some(state) => fetched_updates.push(UpdateData::RelatedState {
                                    related_to: *id,
                                    state: State::from(state.as_ref().to_vec()),
                                }),
                                None => missing.push(*id),
                            }
                        }
                        if !missing.is_empty() {
                            return Err(ExecutorError::defer_related_fetch(missing));
                        }
                    } else {
                        // NON-deferrable mode: parallel fetch — each related contract
                        // goes through its own GET sub-op concurrently. Previously
                        // serial under a single 10s wall-clock budget, so a contract
                        // requesting N>1 related ids could time out at ~10s/N
                        // effective per fetch. Fan-out via `join_all` turns the
                        // budget back into 10s _per id_ in the common case (network
                        // bandwidth, not CPU, is the constraint). See
                        // freenet/freenet-core#4077.
                        let fetch_results: Vec<(
                            ContractInstanceId,
                            Result<State<'static>, ExecutorError>,
                        )> = {
                            // Reborrow as `&Self` so the per-id futures all share
                            // an immutable borrow; this releases the outer
                            // `&mut self` only for the duration of `fetch_all`,
                            // which is fully awaited before the next `&mut self`
                            // call (`attempt_state_update` below).
                            let this: &Self = &*self;
                            futures::future::join_all(unique_ids.iter().map(|id| {
                                let id = *id;
                                async move {
                                    if let Some(full_key) = this.bridged_lookup_key(&id) {
                                        if let Ok(state) = this.state_store.get(&full_key).await {
                                            return (id, Ok(State::from(state.as_ref().to_vec())));
                                        }
                                    }
                                    let outcome =
                                        fetch_related_via_network(this.op_manager.as_ref(), &id)
                                            .await
                                            .map(|state| State::from(state.as_ref().to_vec()));
                                    (id, outcome)
                                }
                            }))
                            .await
                        };
                        let mut failed_id: Option<ContractInstanceId> = None;
                        for (id, res) in fetch_results {
                            match res {
                                Ok(state) => fetched_updates.push(UpdateData::RelatedState {
                                    related_to: id,
                                    state,
                                }),
                                Err(err) => {
                                    tracing::warn!(
                                        contract = %key,
                                        related_id = %id,
                                        error = %err,
                                        "Failed to fetch related contract for update_state requires()"
                                    );
                                    failed_id.get_or_insert(id);
                                }
                            }
                        }
                        if let Some(id) = failed_id {
                            return Err(ExecutorError::request(StdContractError::MissingRelated {
                                key: id,
                            }));
                        }
                    }
                    related_retry_performed = true;
                    match self
                        .attempt_state_update(&params, &current_state, &key, &fetched_updates)
                        .await
                    {
                        Ok(Either::Left(s)) => s,
                        Ok(Either::Right(mut r)) => {
                            // Contract still demanding more after one round → reject
                            // (depth limit, matching the validate-side behavior).
                            let Some(c) = r.pop() else {
                                return Err(ExecutorError::internal_error());
                            };
                            tracing::warn!(
                                contract = %key,
                                related_id = %c.contract_instance_id,
                                "update_state still requires() after first fetch round \
                                 (depth>1 not supported)"
                            );
                            return Err(ExecutorError::request(StdContractError::MissingRelated {
                                key: c.contract_instance_id,
                            }));
                        }
                        Err(retry_err) => return Err(retry_err),
                    }
                }
                Err(merge_err) => {
                    // Merge failed. If we have a validated full incoming state, try to recover
                    // by replacing the (likely corrupted) local state. The incoming state was
                    // already validated at entry to this function.
                    let Some(ref valid_incoming) = incoming_full_state else {
                        // Delta update failed and we don't have a full state to recover with.
                        // Propagate the error (the caller may send a ResyncRequest).
                        return Err(merge_err);
                    };

                    // Before assuming local state is corrupted, validate it. If the local
                    // state is valid, the merge failure is legitimate (e.g., the incoming
                    // state is older and the contract's merge function correctly rejected
                    // it). Only trigger recovery when the local state itself fails
                    // validation. See issue #3109.
                    //
                    // A trusted stored state is known valid, so the merge failure
                    // is legitimate and the stored state is not validated again.
                    let verdict = if trusted_stored {
                        LocalVerdict::Valid
                    } else {
                        self.classify_local_for_recovery(&key, &params, &current_state)
                            .await
                    };
                    let local_valid = verdict == LocalVerdict::Valid;

                    // The local state cannot be judged (related state not held,
                    // malformed request, host timeout): recovery requires a
                    // definite verdict, so keep the stored state.
                    if verdict == LocalVerdict::Unknown {
                        tracing::debug!(
                            contract = %key,
                            error = %merge_err,
                            local_state_size = current_state.size(),
                            incoming_state_size = valid_incoming.size(),
                            event = "corrupted_state_recovery_indeterminate",
                            "Merge failed and local state could not be validated - not replacing"
                        );
                        return Err(merge_err);
                    }

                    // Local state is valid — the merge failure is legitimate, not corruption.
                    if local_valid {
                        // Downgrade to DEBUG for idempotent re-pushes where the contract's
                        // merge function correctly rejected the incoming state because its
                        // version is not newer (e.g. "New state version X must be higher
                        // than current version X"). These fire on every re-broadcast that
                        // misses the dedup cache and are not operator-actionable. Any other
                        // merge failure (OOG, WASM trap, etc.) keeps the INFO level because
                        // it may indicate a real problem. See issue #4151.
                        if merge_err.is_invalid_update_rejection() {
                            tracing::debug!(
                                contract = %key,
                                error = %merge_err,
                                local_state_size = current_state.size(),
                                incoming_state_size = valid_incoming.size(),
                                event = "merge_rejected_valid_local",
                                "Merge rejected incoming state (idempotent re-push, \
                                 incoming version not newer) - not replacing"
                            );
                        } else {
                            tracing::info!(
                                contract = %key,
                                error = %merge_err,
                                local_state_size = current_state.size(),
                                incoming_state_size = valid_incoming.size(),
                                event = "merge_rejected_valid_local",
                                "Merge rejected incoming state but local state is valid - \
                                 not replacing (incoming state may be stale)"
                            );
                        }
                        return Err(merge_err);
                    }

                    // Local state failed validation — it's likely corrupted.

                    // Check and mark recovery in a single lock acquisition.
                    let already_recovered = {
                        let mut guard = self
                            .recovery_guard
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if guard.contains(&key) {
                            true
                        } else {
                            guard.insert(key);
                            false
                        }
                    };

                    if already_recovered {
                        tracing::error!(
                            contract = %key,
                            error = %merge_err,
                            event = "corrupted_state_recovery_exhausted",
                            "State recovery already attempted, contract is broken - not retrying"
                        );
                        return Err(merge_err);
                    }

                    tracing::warn!(
                        contract = %key,
                        error = %merge_err,
                        incoming_state_size = valid_incoming.size(),
                        event = "corrupted_state_recovery",
                        "Merge failed with validated incoming state and local state is invalid - \
                         replacing corrupted local state with incoming state"
                    );

                    recovery_performed = true;
                    valid_incoming.clone()
                }
            };

            // Clear the recovery guard for this contract on a successful merge
            // (NOT on the same call that performed recovery — the guard must persist
            // so a subsequent failure is detected as a broken contract).
            if incoming_full_state.is_some() && !recovery_performed {
                self.recovery_guard
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
            }

            // A merge that left the stored state unchanged needs no validation: those
            // bytes were validated when they were stored, and validating them again
            // costs a full `validate_state` (and possibly a related-contract fetch)
            // on every duplicate or replayed update (#6050).
            //
            // Consequence: a stored state that has become invalid since it was stored
            // (post-write corruption that still decodes, a time-dependent
            // `validate_state`, a related contract that changed) no longer makes a
            // no-op update fail with "invalid outcome state". It is surfaced by the
            // next update that changes it. No repair depended on the old error: it
            // re-fired on every update and never replaced the state.
            if updated_state.as_ref() == current_state.as_ref() {
                // Recovery installs the incoming full state, and an incoming state
                // identical to the stored one already returned at the byte-identical
                // short-circuit above, so a recovery cannot end here.
                debug_assert!(
                    !recovery_performed,
                    "a corrupted-state recovery produced the stored state"
                );
                // Deliberately NOT recorded. A merge that leaves the state
                // unchanged may be a silent refusal rather than an absorption: a
                // contract can drop part of a payload under a condition that later
                // clears (an entry whose prerequisite has not arrived yet) and
                // return its old state instead of an error. Recording it would
                // skip the same bytes when they are offered again after the
                // condition cleared. See `crate::ring::applied_payloads`.
                return Ok(UpsertResult::NoChange);
            }

            let result = if trusted_stored && !recovery_performed {
                // The contract's `update_state` returns an error unless its output
                // is valid, so the result is not validated a second time.
                ValidateResult::Valid
            } else {
                self.fetch_related_for_validation(
                    &key,
                    &params,
                    &updated_state,
                    defer_related_fetch,
                )
                .await?
            };

            if result != ValidateResult::Valid {
                return Err(Self::validation_error(key, result));
            }
            // Sampled re-apply probe. With low probability, re-apply the
            // incoming full state to `updated_state`. A re-apply that changes
            // the content is a strict associativity failure on (S, X, X); the
            // contract is flagged only when the conformance verifier's heal
            // step shows the merge does not settle (a mutate-on-every-apply or
            // cycling contract, which storms the network), not when it changes
            // once and reconciles. See `reapply_probe` and
            // `crate::ring::broken_invariants`.
            //
            // `RelatedState` inputs are skipped: re-applying a cross-
            // contract state hint isn't required to be a no-op by the
            // contract ABI, so probing it can produce false positives.
            // Not after a corrupted-state recovery: there `updated_state` is the
            // incoming state rather than a merge with the stored one, so the
            // probe's premise does not hold. Not after a related-state retry
            // either: there `updated_state` was computed with fetched
            // `RelatedState` entries that the probe's re-apply would lack.
            if !recovery_performed && !related_retry_performed {
                self.maybe_probe_idempotency(&key, &params, &current_state, &updated_state, &updates)
                    .await;
            }

            // A corrupted-state recovery replaces the stored state with the
            // incoming one instead of merging, so the applied-payload record no
            // longer describes it. Reset BEFORE the commit, like the initial
            // install: clearing early only loses skips, and a reset after the
            // write would leave a window in which a stale record describes the
            // replaced state.
            if recovery_performed {
                if let Some(set) = &applied_payloads {
                    set.reset(&key);
                }
                if let Some(op_manager) = &self.op_manager {
                    op_manager.broadcast_dedup_cache.remove_contract(&key);
                }
            }
            // Forget the verified record before the write so a failed commit cannot
            // leave a record describing a state that was not stored. A stored
            // state that the contract did not vouch for (full validation path,
            // recovery, fresh store) is verified again by the one-time check.
            self.stored_state_verified
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .invalidate(&key);
            // Existing-contract updates (merges, stale-state overwrites, and
            // corrupted-state recoveries) ALWAYS emit `BroadcastStateChange`:
            // `SuppressFreshInstall` applies only to fresh initial installs so
            // downstream subscribers never stay stuck on stale state.
            self.commit_state_update(&key, &params, &updated_state)
                .await?;
            if trusted_stored && !recovery_performed {
                // The new stored state came from an update the contract vouches
                // for, on exactly the stored bytes that were verified.
                self.stored_state_verified
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .record(key, *blake3::hash(updated_state.as_ref()).as_bytes());
            }
            if !recovery_performed {
                record_absorbed(&applied_payloads);
            }
            Ok(UpsertResult::Updated(updated_state))
        }
        .await;
        if result.is_err() {
            self.rollback_pending_new_contract(&key, pending);
        } else {
            debug_assert!(
                !pending.init_started,
                "upsert returned Ok while init_tracker slot was still armed"
            );
        }
        result
    }

    pub(in crate::contract::executor) fn bridged_register_contract_notifier(
        &mut self,
        instance_id: ContractInstanceId,
        cli_id: ClientId,
        notification_ch: tokio::sync::mpsc::Sender<crate::client_events::HostNotification>,
        summary: Option<StateSummary<'_>>,
        user: Option<crate::wasm_runtime::UserId>,
    ) -> Result<(), Box<RequestError>> {
        // Check if already registered (immutable borrow)
        let already_registered = self
            .update_notifications
            .get(&instance_id)
            .and_then(|channels| {
                channels
                    .binary_search_by_key(&cli_id, |entry| entry.client_id)
                    .ok()
                    .map(|i| (i, channels[i].sender.same_channel(&notification_ch)))
            });

        if let Some((idx, same_channel)) = already_registered {
            if !same_channel {
                tracing::info!(
                    contract = %instance_id,
                    client = %cli_id,
                    "Client already subscribed, updating notification channel"
                );
                // Safety: `already_registered` was derived from `self.update_notifications.get(&instance_id)`
                // succeeding, so the entry is guaranteed to exist.
                //
                // This keeps the read-index / re-acquire / write shape that the
                // `RuntimePool` twin deliberately collapsed (#5040). It is
                // exempt, not overlooked: this map is a plain `HashMap` behind
                // `&mut self` with no `.await` between the two lookups, so no
                // other code can run in the window and the entry cannot vanish.
                // The pool twin works through `Arc<DashMap>`, where that
                // guarantee does not hold. Do NOT copy this shape there.
                if let Some(channels) = self.update_notifications.get_mut(&instance_id) {
                    // Preserve original `user` ownership so channel refresh cannot
                    // move an existing subscription to another user or evade the
                    // per-user cap.
                    channels[idx].sender = notification_ch;
                }
            }
        } else {
            // New subscriber: enforce per-contract limit. Hosted registrations
            // (which carry a per-user token) share a higher ceiling so popular
            // hosted contracts can serve concurrent visitors; non-hosted
            // callers stay bounded by `MAX_SUBSCRIBERS_PER_CONTRACT`.
            let contract_limit = if user.is_some() {
                super::MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT
            } else {
                super::MAX_SUBSCRIBERS_PER_CONTRACT
            };
            let (contract_sub_count, user_sub_count) = self
                .update_notifications
                .get(&instance_id)
                .map_or((0, 0), |ch| {
                    let user_count =
                        user.map_or(0, |uid| ch.iter().filter(|e| e.user == Some(uid)).count());
                    (ch.len(), user_count)
                });
            if contract_sub_count >= contract_limit {
                if let Some(suppressed) = super::CONTRACT_CAP_LOG.permit() {
                    tracing::warn!(
                        client = %cli_id,
                        contract = %instance_id,
                        limit = contract_limit,
                        suppressed,
                        "Subscriber limit reached for contract, rejecting registration (logged at most once a minute)"
                    );
                }
                let key = self
                    .bridged_lookup_key(&instance_id)
                    .unwrap_or_else(|| synthetic_key(instance_id));
                return Err(subscriber_limit_error(
                    key,
                    &format!("subscriber limit ({contract_limit}) reached for contract"),
                ));
            }

            // The hosted contract cap is shared across all visitors, so bound
            // each hosted user to what an ordinary node allows so one user's
            // tabs cannot exhaust the shared cap.
            if user.is_some() && user_sub_count >= super::MAX_SUBSCRIBERS_PER_CONTRACT {
                if let Some(suppressed) = super::USER_CONTRACT_CAP_LOG.permit() {
                    tracing::warn!(
                        client = %cli_id,
                        contract = %instance_id,
                        limit = super::MAX_SUBSCRIBERS_PER_CONTRACT,
                        suppressed,
                        "Per-user subscriber limit reached for contract, rejecting registration (logged at most once a minute)"
                    );
                }
                let key = self
                    .bridged_lookup_key(&instance_id)
                    .unwrap_or_else(|| synthetic_key(instance_id));
                return Err(subscriber_limit_error(
                    key,
                    &format!(
                        "per-user subscriber limit ({}) reached for contract",
                        super::MAX_SUBSCRIBERS_PER_CONTRACT
                    ),
                ));
            }

            // Enforce per-client subscription limit using O(1) counter
            let client_sub_count = self
                .client_subscription_counts
                .get(&cli_id)
                .copied()
                .unwrap_or(0);
            if client_sub_count >= super::MAX_SUBSCRIPTIONS_PER_CLIENT {
                if let Some(suppressed) = super::CLIENT_CAP_LOG.permit() {
                    tracing::warn!(
                        client = %cli_id,
                        contract = %instance_id,
                        limit = super::MAX_SUBSCRIPTIONS_PER_CLIENT,
                        current = client_sub_count,
                        suppressed,
                        "Per-client subscription limit reached, rejecting registration (logged at most once a minute)"
                    );
                }
                let key = self
                    .bridged_lookup_key(&instance_id)
                    .unwrap_or_else(|| synthetic_key(instance_id));
                return Err(subscriber_limit_error(
                    key,
                    &format!(
                        "per-client subscription limit ({}) reached",
                        super::MAX_SUBSCRIPTIONS_PER_CLIENT
                    ),
                ));
            }

            // Insert in sorted order for efficient lookup (matches pool path)
            let channels = self.update_notifications.entry(instance_id).or_default();
            let insert_pos = channels.partition_point(|entry| entry.client_id < cli_id);
            channels.insert(
                insert_pos,
                super::SubscriberEntry::new(cli_id, notification_ch, user),
            );
            *self.client_subscription_counts.entry(cli_id).or_insert(0) += 1;
        }

        if self
            .subscriber_summaries
            .entry(instance_id)
            .or_default()
            .insert(cli_id, summary.map(StateSummary::into_owned))
            .is_some()
        {
            tracing::debug!(
                contract = %instance_id,
                client = %cli_id,
                "Contract already registered for client, replaced summary"
            );
        }
        Ok(())
    }

    /// Standalone twin of `RuntimePool::remove_client`.
    pub(in crate::contract::executor) fn bridged_remove_client(&mut self, cli_id: ClientId) {
        let mut removal = super::pool::ClientRemoval::new(cli_id);
        self.update_notifications
            .retain(|_contract, channels| removal.retain_channels(channels));
        self.subscriber_summaries
            .retain(|_contract, summaries| removal.retain_summaries(summaries));
        if removal.finish() {
            self.client_subscription_counts.remove(&cli_id);
        }
    }

    /// Standalone twin of `RuntimePool::remove_client_subscription`.
    pub(in crate::contract::executor) fn bridged_remove_client_subscription(
        &mut self,
        instance_id: ContractInstanceId,
        cli_id: ClientId,
    ) -> bool {
        let mut removed = false;
        if let Some(channels) = self.update_notifications.get_mut(&instance_id) {
            if let Ok(i) = channels.binary_search_by_key(&cli_id, |entry| entry.client_id) {
                channels.remove(i);
                removed = true;
            }
            if channels.is_empty() {
                self.update_notifications.remove(&instance_id);
            }
        }
        if let Some(summaries) = self.subscriber_summaries.get_mut(&instance_id) {
            summaries.remove(&cli_id);
            if summaries.is_empty() {
                self.subscriber_summaries.remove(&instance_id);
            }
        }
        if removed {
            if let Some(count) = self.client_subscription_counts.get_mut(&cli_id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.client_subscription_counts.remove(&cli_id);
                }
            }
        }
        removed
    }

    pub(in crate::contract::executor) async fn bridged_summarize_contract_state(
        &mut self,
        key: ContractKey,
    ) -> Result<StateSummary<'static>, ExecutorError> {
        // Size the caches' count target to the live hosted set before any
        // lookup/insert, so the interest-heartbeat's working set stays cached
        // across cycles (the byte budget stays fixed as the RAM backstop).
        self.ensure_cache_covers_hosted_set();

        // Fast path (the hot path on a busy node — tens/sec over MB-scale
        // states): if the state store holds a cheap change-detector hash for
        // this contract's CURRENT state AND we already have a summary cached
        // against that exact hash, return it WITHOUT loading the full state,
        // hashing it, or running the WASM `summarize_state`. The detector hash is
        // invalidated by every state write and (re)populated only from a
        // freshly-loaded state (see `StateStore::state_hash_cache`), so a hit
        // proves the state is byte-identical to the one that produced the cached
        // summary — the summary is therefore fresh, never stale.
        //
        // SERIALIZATION INVARIANT: the no-stale-populate guarantee depends on
        // ALL summarize/delta reads (this one) AND ALL contract-state writes
        // running on the single `&mut RuntimePool` contract-handling loop, so no
        // write can land between the slow path's state load and its detector
        // populate. Any off-loop work that holds an executor (e.g. the hosted
        // secret export) MUST stay read-only w.r.t. contract state, or it could
        // populate the detector against a state a concurrent write has changed.
        if let Some(detector_hash) = self.state_store.cached_state_hash(&key) {
            // Resolve the hit to an owned value inside one statement, so the
            // shared-cache lock (a temporary guard) is released before anything
            // else runs — never held across WASM or an `.await`.
            let hit = crate::contract::executor::lock_fast_path_cache(&self.summary_cache)
                .get(&key)
                .and_then(|(hash, summary)| (*hash == detector_hash).then(|| summary.clone()));
            if let Some(cached_summary) = hit {
                // Field-visible cache-HIT count. Without this, the only
                // production signal for this function was a handler-entry span
                // that fires identically here and on the WASM path below, so
                // every storm rate ever quoted conflated the two. See
                // `ring::contract_exec_metrics`.
                if let Some(m) = self.contract_exec_metrics() {
                    m.record_summarize_fast_hit();
                }
                return Ok(cached_summary);
            }
        }

        // Slow path: state changed, never summarized, or detector cold (after
        // restart / eviction). Load the state and recompute as before.
        let (state, _) = self.bridged_fetch_contract(key, false).await?;

        let state = state.ok_or_else(|| {
            ExecutorError::request(StdContractError::Get {
                key,
                cause: "contract state not found".into(),
            })
        })?;

        let state_hash = crate::wasm_runtime::state_hash(&state);

        // Repopulate the change-detector so the NEXT summarize of an unchanged
        // state takes the fast path. Safe under the serialized contract loop: no
        // write can interleave between the load above and here, so this hash
        // matches the state currently on disk.
        self.state_store.cache_state_hash(key, state_hash);

        // The summary may already be cached under this exact hash even when the
        // detector was cold (the detector is a bounded moka cache that can evict
        // independently, and is reset on restart). Reuse it to skip the WASM call.
        let reload_hit = crate::contract::executor::lock_fast_path_cache(&self.summary_cache)
            .get(&key)
            .and_then(|(hash, summary)| (*hash == state_hash).then(|| summary.clone()));
        if let Some(cached_summary) = reload_hit {
            // Reached the slow path (loaded + hashed the state) but still elided
            // the WASM call. Counted separately from the fast hit so a cold
            // detector is distinguishable from a cold cache.
            if let Some(m) = self.contract_exec_metrics() {
                m.record_summarize_reload_hit();
            }
            return Ok(cached_summary);
        }

        let params = self.verified_stored_params(&key).await?.ok_or_else(|| {
            ExecutorError::request(StdContractError::Get {
                key,
                cause: "contract parameters not found".into(),
            })
        })?;

        // Summarize-storm falsifier (spec step 8 / #4440): count the actual WASM
        // `summarize_state` invocation — the SLOW-path miss the state-hash cache
        // above exists to elide. A cache HIT (the fast path near the top of this
        // fn) does NOT reach here, so this counter measures exactly the expensive
        // work whose per-heartbeat × per-neighbor multiplication was the storm.
        // Under the working cache it scales with the STATE-CHANGE rate, not with
        // hosted-set size or neighbor overlap — every-hop placement's "summarize
        // load stays flat vs hosted-set size" invariant.
        //
        // TWO sinks, deliberately, because they answer to different readers and
        // neither can serve the other:
        //   * `ring.contract_exec_metrics()` is the PRODUCTION counter, read on
        //     the `router_snapshot` cadence. Always live.
        //   * `topology_registry` is the SIMULATION counter, keyed by peer
        //     address so `SimNetwork` can aggregate across nodes; it is a no-op
        //     outside a sim (the record fn reads the sim-only network-name
        //     thread-local) and its `get_own_addr()` lookup is deliberately kept
        //     off the hot path by living here on the WASM slow path. This runs on
        //     the contract-handling loop thread, not a `spawn_blocking` closure,
        //     so the thread-local is set.
        // `summarize_wasm_call_records_both_sinks` pins that they cannot drift
        // apart.
        if let Some(op_manager) = &self.op_manager {
            op_manager
                .ring
                .contract_exec_metrics()
                .record_summarize_wasm_call();
            if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr() {
                crate::ring::topology_registry::record_summarize_wasm_call(own_addr);
            }
        }

        let summary = self
            .runtime
            .summarize_state(&key, &params, &state)
            .map_err(|e| ExecutorError::execution(e, None))?;

        crate::contract::executor::lock_fast_path_cache(&self.summary_cache)
            .put(key, (state_hash, summary.clone()));
        Ok(summary)
    }

    pub(in crate::contract::executor) async fn bridged_get_contract_state_delta(
        &mut self,
        key: ContractKey,
        their_summary: StateSummary<'static>,
    ) -> Result<StateDelta<'static>, ExecutorError> {
        // Size the caches' count target to the live hosted set before any
        // lookup/insert, so the interest-heartbeat's working set stays cached
        // across cycles (the byte budget stays fixed as the RAM backstop).
        self.ensure_cache_covers_hosted_set();

        // Hash the peer's summary up front — it's a small digest, so this is
        // cheap (unlike the full state). Only the STATE component of the cache
        // key gets the cheap change-detector treatment below.
        let summary_hash = {
            use std::hash::{Hash, Hasher};
            let mut h = std::collections::hash_map::DefaultHasher::new();
            their_summary.as_ref().hash(&mut h);
            h.finish()
        };

        // Fast path: this runs per-subscriber during broadcast fan-out, so it is
        // potentially even hotter than summarize. If the state store holds a
        // change-detector hash for this contract's CURRENT state AND we already
        // cached the delta for that exact (state, their_summary) pair, return it
        // WITHOUT loading or hashing the full state, or running the WASM
        // `get_state_delta`. The detector guarantees the state is unchanged, so a
        // cached delta computed against the same peer-summary is fresh — a stale
        // delta would diverge the peer just like a stale summary.
        //
        // SERIALIZATION INVARIANT: as in `bridged_summarize_contract_state`, the
        // no-stale-populate guarantee depends on all summarize/delta reads and
        // all contract-state writes running on the single `&mut RuntimePool`
        // loop; off-loop work holding an executor must stay read-only w.r.t.
        // contract state.
        if let Some(detector_hash) = self.state_store.cached_state_hash(&key) {
            let cache_key = (key, detector_hash, summary_hash);
            // Owned within one statement so the shared-cache lock is released
            // immediately (see the summarize twin above).
            let hit = crate::contract::executor::lock_fast_path_cache(&self.delta_cache)
                .get(&cache_key)
                .cloned();
            if let Some(cached_delta) = hit {
                // Field-visible cache-HIT count; see the summarize twin above
                // and `ring::contract_exec_metrics`. This arm runs per-SUBSCRIBER
                // during broadcast fan-out, so it is the hotter of the two.
                if let Some(m) = self.contract_exec_metrics() {
                    m.record_delta_fast_hit();
                }
                return Ok(cached_delta);
            }
        }

        // Slow path: state changed, this peer-summary not seen for the current
        // state, or detector cold. Load the state and recompute as before.
        let (state, _) = self.bridged_fetch_contract(key, false).await?;

        let state = state.ok_or_else(|| {
            ExecutorError::request(StdContractError::Get {
                key,
                cause: "contract state not found".into(),
            })
        })?;

        let state_hash = crate::wasm_runtime::state_hash(&state);

        // Repopulate the change-detector so the next delta/summarize of an
        // unchanged state takes the fast path. Safe under the serialized contract
        // loop (see `bridged_summarize_contract_state`).
        self.state_store.cache_state_hash(key, state_hash);

        let cache_key = (key, state_hash, summary_hash);
        let reload_hit = crate::contract::executor::lock_fast_path_cache(&self.delta_cache)
            .get(&cache_key)
            .cloned();
        if let Some(cached_delta) = reload_hit {
            // Slow path reached (state loaded + hashed) but the WASM call was
            // still elided; see the summarize twin above.
            if let Some(m) = self.contract_exec_metrics() {
                m.record_delta_reload_hit();
            }
            return Ok(cached_delta);
        }

        let params = self.verified_stored_params(&key).await?.ok_or_else(|| {
            ExecutorError::request(StdContractError::Get {
                key,
                cause: "contract parameters not found".into(),
            })
        })?;

        // The delta twin of the summarize slow-path counter: a true cache miss
        // that actually runs the contract's WASM `get_state_delta`. Recorded at
        // the decision, immediately before the call it describes.
        if let Some(m) = self.contract_exec_metrics() {
            m.record_delta_wasm_call();
        }

        let delta = self
            .runtime
            .get_state_delta(&key, &params, &state, &their_summary)
            .map_err(|e| ExecutorError::execution(e, None))?;

        crate::contract::executor::lock_fast_path_cache(&self.delta_cache)
            .put(cache_key, delta.clone());
        Ok(delta)
    }

    // --- Helper methods ---

    pub(super) async fn perform_contract_get(
        &mut self,
        return_contract_code: bool,
        key: ContractKey,
    ) -> Result<(Option<WrappedState>, Option<ContractContainer>), ExecutorError> {
        tracing::debug!(
            contract = %key,
            return_code = return_contract_code,
            "Getting contract"
        );
        let mut got_contract: Option<ContractContainer> = None;

        if return_contract_code {
            if let Some(contract) = self.get_contract_locally(&key).await? {
                got_contract = Some(contract);
            }
        }

        let state_result = self.state_store.get(&key).await;
        tracing::debug!(
            contract = %key,
            state_found = state_result.is_ok(),
            has_contract = got_contract.is_some(),
            "Contract get result"
        );
        match state_result {
            Ok(state) => Ok((Some(state), got_contract)),
            Err(StateStoreError::MissingContract(_)) => {
                tracing::warn!(contract = %key, "Contract state not found in store");
                Ok((None, got_contract))
            }
            Err(err) => {
                tracing::error!(contract = %key, error = %err, "Failed to get contract state");
                Err(ExecutorError::request(RequestError::from(
                    StdContractError::Get {
                        key,
                        cause: format!("{err}").into(),
                    },
                )))
            }
        }
    }

    async fn get_contract_locally(
        &self,
        key: &ContractKey,
    ) -> Result<Option<ContractContainer>, ExecutorError> {
        let Some(parameters) = self.verified_stored_params(key).await? else {
            tracing::debug!(
                contract = %key,
                "No usable contract parameters in state_store, cannot fetch contract"
            );
            return Ok(None);
        };

        let Some(contract) = self.runtime.fetch_contract_code(key, &parameters) else {
            return Ok(None);
        };
        Ok(Some(contract))
    }

    /// The hash of the stored state for `key` when the node may rely on the
    /// contract to validate its own updates for it: the contract declares
    /// `__frnt__update_validates` AND the stored state has been verified.
    /// `None` means the full validation path applies.
    ///
    /// The stored state is verified with the contract's own `validate_state`,
    /// once per (key, stored-state hash) per process (see
    /// [`StoredStateVerified`]); an update that the contract vouches for
    /// records its result, so the hot path does not repeat it. The check runs
    /// with NO related contracts, so a verdict never depends on related state a
    /// caller supplied. A stored state that is not `Valid` (invalid, does not
    /// parse, needs related contracts, or an error) is not trusted and nothing
    /// is cached for it; the caller takes the full validation path including
    /// the corrupted-state recovery.
    ///
    /// A cached verdict lives for the life of the process. It relies on the
    /// contract's `validate_state` being a function of the state and
    /// parameters only; a contract whose `validate_state` reads the host clock
    /// (imports deprecated, see `warn_on_host_clock_import`) is outside that.
    async fn verified_stored_state_hash(
        &mut self,
        key: &ContractKey,
        params: &Parameters<'_>,
    ) -> Option<[u8; 32]> {
        if !self.runtime.update_validates(key, params) {
            return None;
        }
        let Ok(stored) = self.state_store.get(key).await else {
            return None;
        };
        let hash = *blake3::hash(stored.as_ref()).as_bytes();
        if self
            .stored_state_verified
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_verified(key, &hash)
        {
            return Some(hash);
        }
        let verdict =
            self.runtime
                .validate_state(key, params, &stored, &RelatedContracts::default());
        let mut verified = self
            .stored_state_verified
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if matches!(verdict, Ok(ValidateResult::Valid)) {
            verified.record(*key, hash);
            Some(hash)
        } else {
            verified.invalidate(key);
            tracing::debug!(
                contract = %key,
                event = "stored_state_not_verified",
                "Stored state did not validate; using the full validation path"
            );
            None
        }
    }

    pub(super) async fn attempt_state_update(
        &mut self,
        parameters: &Parameters<'_>,
        current_state: &WrappedState,
        key: &ContractKey,
        updates: &[UpdateData<'_>],
    ) -> Result<Either<WrappedState, Vec<RelatedContract>>, ExecutorError> {
        // Cost telemetry (cost-aware eviction, #4861): measure the elapsed
        // time of the blocking WASM `update_state` call and attribute it to
        // the contract on the `ExecCpuMicros` meter axis — INCLUDING applies
        // whose commit is later suppressed (NoChange / byte-identical merge)
        // and applies that ERROR (trap/timeout), since the CPU is burned
        // regardless of whether anything commits. Feeds the hosting sweep's
        // cost-pressure trigger so a zero-subscriber contract that dominates
        // update CPU becomes an eviction candidate. Uses the ring's injected
        // `TimeSource` (deterministic-sim discipline; under paused sim time
        // the elapsed reads 0, and sim tests inject cost via
        // `report_contract_resource_usage` directly). The report path is
        // deadlock-safe by design (brief sync lock, no channels — see
        // `Ring::report_contract_resource_usage`).
        let cost_clock = self
            .op_manager
            .as_ref()
            .map(|op_manager| op_manager.ring.time_source.clone());
        let update_started = cost_clock.as_ref().map(|clock| clock.now());
        let update_result = self
            .runtime
            .update_state(key, parameters, current_state, updates);
        if let (Some(op_manager), Some(clock), Some(started)) = (
            self.op_manager.as_ref(),
            cost_clock.as_ref(),
            update_started,
        ) {
            let elapsed = clock.now().saturating_duration_since(started);
            op_manager.ring.report_contract_resource_usage(
                *key.id(),
                crate::topology::meter::ResourceType::ExecCpuMicros,
                elapsed.as_micros() as f64,
            );
        }
        let update_modification = match update_result {
            Ok(result) => result,
            Err(err) => {
                return Err(ExecutorError::execution(
                    err,
                    Some(InnerOpError::Upsert(*key)),
                ));
            }
        };
        let UpdateModification {
            new_state, related, ..
        } = update_modification;
        let Some(new_state) = new_state else {
            if related.is_empty() {
                return Ok(Either::Left(current_state.clone()));
            } else {
                return Ok(Either::Right(related));
            }
        };
        let new_state = WrappedState::new(new_state.into_bytes());

        // Conformance capture (RFC #5320), off unless an operator sets
        // FREENET_CONFORMANCE_CAPTURE_DIR. This is the seam where the base state,
        // the update that was applied and the resulting state are all in hand,
        // which is exactly the transition an offline replay needs.
        //
        // Cost when disabled is one atomic load. When enabled it is a `try_send` on
        // a bounded channel that drops rather than waits, so a slow writer can never
        // stall a merge — capture losing observations is always preferable to
        // synchronization queueing behind it.
        if let Some(capture) = crate::conformance::capture::global() {
            // Every merge is offered here, focused or not, and that is load-bearing:
            // conformance focus weighting derives merge activity per contract from
            // these observations (`capture::observe_transition` ->
            // `capture::counts_as_activity` / `activity_digest`, #5913), including for
            // contracts not yet in focus. Two dependencies follow. Filtering by focus
            // here to save the copies would blind that count and return focus to a
            // uniform draw over mostly-cold contracts; the count would have to move
            // here first, and it is not a bare O(1) increment (it compares base and
            // result and hashes the result to drop no-ops and toggles). And the
            // observation must stay AHEAD of the `new_state == current_state`
            // short-circuit below only because `counts_as_activity` rejects those
            // no-ops itself; moving it after would be harmless, moving the no-op
            // check out of `counts_as_activity` would not.
            //
            // Measure first, copy later.
            //
            // Everything below this point that costs an allocation happens inside the
            // `observe_with` closure, which runs only after a queue slot and byte
            // budget are secured. An earlier version computed the incoming state,
            // delta and related payloads BEFORE the budget check and then claimed in
            // a comment that no byte was copied before it — which was false for
            // exactly the three largest fields, and worst for related state, since
            // that carries another contract's whole state. Under sustained load with
            // a full queue, that made the drop path pay full allocate-and-copy on the
            // merge path, which is the cost this ordering exists to avoid.
            let mut incoming_len = 0usize;
            let mut delta_len = 0usize;
            let mut related_len = 0usize;
            for update in updates {
                match update {
                    UpdateData::State(state) => incoming_len = state.as_ref().len(),
                    UpdateData::Delta(delta) => delta_len = delta.as_ref().len(),
                    UpdateData::StateAndDelta { state, delta } => {
                        incoming_len = state.as_ref().len();
                        delta_len = delta.as_ref().len();
                    }
                    UpdateData::RelatedState { state, .. }
                    | UpdateData::RelatedStateAndDelta { state, .. } => {
                        related_len += state.as_ref().len();
                    }
                    UpdateData::RelatedDelta { .. } => {}
                    // `UpdateData` is `#[non_exhaustive]`. A future variant carrying
                    // related state would be missed here and in the closure below;
                    // both sites are marked so the pair is updated together.
                    // AUDIT: new Related* variant -> update both match sites.
                    _ => {}
                }
            }

            let size_hint = parameters.as_ref().len()
                + current_state.as_ref().len()
                + new_state.as_ref().len()
                + incoming_len
                + delta_len
                + related_len;

            capture.observe_with(size_hint, || {
                let (incoming_state, delta) = updates.iter().fold((None, None), |acc, update| {
                    match update {
                        UpdateData::State(state) => (Some(state.as_ref().to_vec()), acc.1),
                        UpdateData::Delta(delta) => (acc.0, Some(delta.as_ref().to_vec())),
                        UpdateData::StateAndDelta { state, delta } => {
                            (Some(state.as_ref().to_vec()), Some(delta.as_ref().to_vec()))
                        }
                        // Related payloads are not part of THIS transition; they are
                        // collected separately below as the context the contract needs
                        // to execute at all.
                        UpdateData::RelatedState { .. }
                        | UpdateData::RelatedDelta { .. }
                        | UpdateData::RelatedStateAndDelta { .. }
                        | _ => acc,
                    }
                });

                // Only full states: a related DELTA cannot be applied without the
                // state it is relative to, which this peer may not hold.
                // AUDIT: new Related* variant -> update both match sites.
                let related: Vec<(ContractInstanceId, Vec<u8>)> = updates
                    .iter()
                    .filter_map(|update| match update {
                        UpdateData::RelatedState { related_to, state }
                        | UpdateData::RelatedStateAndDelta {
                            related_to, state, ..
                        } => Some((*related_to, state.as_ref().to_vec())),
                        UpdateData::State(_)
                        | UpdateData::Delta(_)
                        | UpdateData::StateAndDelta { .. }
                        | UpdateData::RelatedDelta { .. }
                        | _ => None,
                    })
                    .collect();

                crate::conformance::capture::Observation {
                    contract: *key.id(),
                    code_hash: crate::conformance::capture::code_hash_of(key),
                    parameters: parameters.as_ref().to_vec(),
                    base_state: current_state.as_ref().to_vec(),
                    incoming_state,
                    delta,
                    result_state: new_state.as_ref().to_vec(),
                    related,
                }
            });
        }

        if new_state.as_ref() == current_state.as_ref() {
            tracing::debug!(
                contract = %key,
                phase = "update_skipped",
                "No changes in state, avoiding update"
            );
            return Ok(Either::Left(current_state.clone()));
        }

        Ok(Either::Left(new_state))
    }

    /// Probe-sampled re-apply check. With probability
    /// [`IDEMPOTENCY_PROBE_PROBABILITY`] (currently 1/32), re-applies the
    /// incoming state to the merge result and flags the contract only when
    /// the merge is shown not to settle. The rule is
    /// [`super::reapply_probe::reapply_verdict`]: a byte-identical or
    /// reordered re-apply ends the probe (the #4295 reorder class, see
    /// [`byte_multiset_eq`]); a content change is a strict associativity
    /// failure on `(S, X, X)`, decided by the conformance verifier's heal step,
    /// and flags only when the groupings do not converge, a re-delivered input
    /// keeps moving the state, or reconciliation revisits a state. Budget
    /// exhaustion, heal-step refusals and runtime errors are inconclusive and
    /// never flag.
    ///
    /// Cost: one extra contract call when the re-apply leaves the state
    /// unchanged or reordered (none when the merge result is the incoming state
    /// itself). When it changes the content (a bounded-retention contract that
    /// changes once and settles included), up to
    /// [`super::reapply_probe::REAPPLY_PROBE_MAX_CALLS`] calls: the untimed
    /// re-apply, then heal-step calls until
    /// [`super::reapply_probe::REAPPLY_PROBE_TIME_BUDGET`] is spent, the last of
    /// which may run past it by up to the per-call execution limit. See the
    /// `reapply_probe` module doc. Sample selection uses
    /// `GlobalRng` so simulation builds remain deterministic under a fixed
    /// seed.
    ///
    /// Only a batch of exactly one `UpdateData::State(_)` is probed, which is
    /// the only shape the merge path builds for a full-state upsert (one
    /// `State` entry, to which `RelatedState` entries may be appended; those
    /// batches are exempt). `Delta`/`StateAndDelta` are exempt because
    /// operation-based CRDTs (counters, append-logs) legitimately change on
    /// re-apply; `RelatedState` because it is a cross-contract hint, not a
    /// CRDT op over this contract's state. See `crate::ring::broken_invariants`.
    pub(in crate::contract::executor) async fn maybe_probe_idempotency(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        pre_merge_state: &WrappedState,
        post_merge_state: &WrappedState,
        updates: &[UpdateData<'_>],
    ) {
        // Cheap precheck: if already flagged, no value in probing again.
        if let Some(op_manager) = &self.op_manager {
            if op_manager.ring.is_contract_broken(key) {
                return;
            }
        }

        let [UpdateData::State(incoming)] = updates else {
            return;
        };

        if !idempotency_probe_sampled() {
            return;
        }

        // Cost telemetry (cost-aware eviction, #4861): attribute the probe's
        // elapsed, heal step included, on the same `ExecCpuMicros` axis as the
        // main apply in `attempt_state_update`.
        let probe_clock = self
            .op_manager
            .as_ref()
            .map(|op_manager| op_manager.ring.time_source.clone());
        let probe_started = probe_clock.as_ref().map(|clock| clock.now());
        let verdict = self.reapply_probe_verdict(
            key,
            parameters,
            pre_merge_state,
            incoming.as_ref(),
            post_merge_state,
        );
        if let (Some(op_manager), Some(clock), Some(started)) = (
            self.op_manager.as_ref(),
            probe_clock.as_ref(),
            probe_started,
        ) {
            let elapsed = clock.now().saturating_duration_since(started);
            op_manager.ring.report_contract_resource_usage(
                *key.id(),
                crate::topology::meter::ResourceType::ExecCpuMicros,
                elapsed.as_micros() as f64,
            );
        }

        let Some(non_settling) = verdict else {
            return;
        };
        if let Some(op_manager) = &self.op_manager {
            // INFO: diagnostic only since #6190, the flag changes nothing about
            // how the contract is handled.
            tracing::info!(
                contract = %key,
                post_merge_size = post_merge_state.size(),
                verdict = non_settling.as_str(),
                event = "non_idempotent_merge_detected",
                "Contract merge does not settle on re-applying the same incoming \
                 state. Flagging contract (diagnostic only; load is bounded by \
                 ring::contract_merge_budget)."
            );
            op_manager.ring.record_broken_invariant(
                *key,
                crate::ring::BrokenInvariant::NonIdempotent,
                crate::ring::BrokenInvariantDetector::SampledReapply,
                non_settling.as_str(),
            );
        }
    }

    /// The unsampled body of [`Self::maybe_probe_idempotency`]: runs
    /// [`super::reapply_probe::reapply_verdict`] on this executor's runtime and
    /// logs the outcome. `Some` only when the merge is shown not to settle.
    pub(in crate::contract::executor) fn reapply_probe_verdict(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        stored: &WrappedState,
        incoming: &[u8],
        merged: &WrappedState,
    ) -> Option<super::reapply_probe::NonSettling> {
        use super::reapply_probe::{ReapplyVerdict, reapply_verdict};

        let clock = self
            .op_manager
            .as_ref()
            .map(|op_manager| op_manager.ring.time_source.clone());
        let mut oracle = crate::conformance::runtime_oracle::BorrowedRuntimeOracle::new(
            &mut self.runtime,
            key,
            parameters,
        );
        let verdict = reapply_verdict(
            &mut oracle,
            clock
                .as_deref()
                .map(|c| c as &dyn crate::util::time_source::TimeSource),
            stored.as_ref(),
            incoming,
            merged.as_ref(),
        );
        match verdict {
            ReapplyVerdict::NonSettling(non_settling) => Some(non_settling),
            ReapplyVerdict::Unchanged => None,
            ReapplyVerdict::Reordered => {
                tracing::debug!(
                    contract = %key,
                    size = merged.size(),
                    event = "idempotency_probe_byte_flutter_ignored",
                    "Idempotency probe saw byte-different but same-multiset re-application \
                     (serialization reordering); treating as benign, not a violation"
                );
                None
            }
            ReapplyVerdict::Settles => {
                tracing::debug!(
                    contract = %key,
                    event = "idempotency_probe_settled",
                    "Re-applying the incoming state changed the content, and the results \
                     settle on reconciliation; benign, not a violation"
                );
                None
            }
            // DEBUG, budget exhaustion included: a contract slow on every
            // sampled probe would log on each one, and its cost is already
            // charged on the ExecCpuMicros axis (see `reapply_probe`'s
            // residual notes). Release builds compile this out and nothing
            // counts these outcomes, so how often the probe cannot decide is
            // not visible in production.
            ReapplyVerdict::Inconclusive(reason) => {
                tracing::debug!(
                    contract = %key,
                    reason = ?reason,
                    event = "idempotency_probe_inconclusive",
                    "Idempotency probe could not decide; not flagging"
                );
                None
            }
        }
    }

    /// Deterministic identical-input idempotency check — the zero-sampling
    /// complement to [`Self::maybe_probe_idempotency`].
    ///
    /// Precondition (enforced by the caller): the incoming full-`State`
    /// payload is byte-identical to the stored state, so the #4151 fast
    /// path in `bridged_upsert_contract_state` is about to return
    /// `NoChange` without invoking WASM. For a CORRECT contract,
    /// `update_state(S, State(S))` must reach a FIXPOINT (CvRDT lattice
    /// join: `S ⊔ S = S`) — possibly after one canonicalization step, see
    /// below. If re-applying the contract's own output to itself keeps
    /// changing the byte MULTISET across [`IDENTITY_PROBE_MAX_APPLIES`]
    /// successive merges, the contract is PROVEN non-idempotent — no
    /// sampling, and no staleness ambiguity, because every merge input is
    /// the contract's own state. This is the self-echo shape of the
    /// production broadcast storm (a junk contract that mutates on every
    /// apply — #4251/#4279); the sampled probe only catches it at 1/32 per
    /// merge, which across many co-hosts leaves the echo alive.
    ///
    /// Why a fixpoint SEQUENCE and not a single re-apply: a correct
    /// CANONICALIZING contract normalizes a raw non-canonical state once —
    /// e.g. the stored state came from a fresh PUT (the install path stores
    /// the client's raw bytes without running `update_state`), and the
    /// first merge rewrites it into canonical form. That first re-apply is
    /// a genuine content change, but the contract then STABILIZES:
    /// re-applying the canonical output yields itself. Flagging on the
    /// first change alone would false-flag every such contract. So the
    /// probe iterates: it only flags when the output NEVER stabilizes
    /// (each of the successive re-applies changes the multiset again).
    ///
    /// Cost control: the #4151 short-circuit exists precisely because
    /// identical re-pushes are the DOMINANT dedup-miss case, so re-running
    /// the merge on EVERY one would reintroduce the per-push WASM cost
    /// that fix removed. Instead the check claims a per-contract cooldown
    /// slot (`Ring::try_claim_identity_probe`,
    /// `IDENTITY_PROBE_COOLDOWN` = 60 s): detection stays DETERMINISTIC —
    /// a violating contract is caught on the first identical apply after
    /// each cooldown, not probabilistically. Per cooldown window a healthy
    /// contract pays one extra merge (its first re-apply is already a
    /// fixpoint), a canonicalizing contract two, and only a genuinely
    /// churning contract the full [`IDENTITY_PROBE_MAX_APPLIES`].
    ///
    /// The #4295 reorder exemption applies unchanged at every step:
    /// byte-different but same-multiset output (serialization-order
    /// flutter) counts as stabilized, NOT a violation. A merge error is
    /// inconclusive, not a positive signal — a correct contract may
    /// legitimately REJECT a same-version push (`InvalidUpdateWithInfo`,
    /// the #4151 log-spam case).
    fn probe_identical_input_idempotency(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        current_state: &WrappedState,
    ) {
        let Some(op_manager) = self.op_manager.clone() else {
            // No ring wired (mock/local harness without an OpManager):
            // nothing to flag against.
            return;
        };
        if op_manager.ring.is_contract_broken(key) {
            // Already flagged; re-probing would learn nothing new.
            return;
        }
        if !op_manager.ring.try_claim_identity_probe(key) {
            return; // within cooldown — bounded cost
        }

        let mut cur = current_state.clone();
        for step in 0..IDENTITY_PROBE_MAX_APPLIES {
            let updates = [UpdateData::State(State::from(cur.as_ref().to_vec()))];
            let probe_result = self.runtime.update_state(key, parameters, &cur, &updates);
            let modification = match probe_result {
                Ok(m) => m,
                Err(err) => {
                    tracing::debug!(
                        contract = %key,
                        step,
                        error = %err,
                        event = "identity_probe_error",
                        "Identical-input idempotency probe failed to execute \
                         (e.g. same-version push rejected); inconclusive, not flagging"
                    );
                    return;
                }
            };
            let UpdateModification {
                new_state: probe_state,
                ..
            } = modification;
            let Some(probe_state) = probe_state else {
                // No state output (e.g. contract returned only
                // `requires(...)`). Inconclusive — bail.
                return;
            };
            let probe_state = WrappedState::new(probe_state.into_bytes());

            if probe_state.as_ref() == cur.as_ref() {
                // Fixpoint reached: idempotent on its own state. step > 0
                // means the contract canonicalized first — legitimate.
                if step > 0 {
                    tracing::debug!(
                        contract = %key,
                        steps_to_fixpoint = step,
                        event = "identity_probe_canonicalization_stabilized",
                        "Identical-input probe stabilized after canonicalization; \
                         benign, not a violation"
                    );
                }
                return;
            }
            if byte_multiset_eq(cur.as_ref(), probe_state.as_ref()) {
                tracing::debug!(
                    contract = %key,
                    step,
                    size = cur.size(),
                    event = "identity_probe_byte_flutter_ignored",
                    "Identical-input probe saw byte-different but same-multiset \
                     re-application (serialization reordering); benign, not a violation"
                );
                return;
            }
            cur = probe_state;
        }

        // INFO: diagnostic only since #6190.
        tracing::info!(
            contract = %key,
            state_size = current_state.size(),
            final_probe_size = cur.size(),
            applies = IDENTITY_PROBE_MAX_APPLIES,
            event = "non_idempotent_identity_merge_detected",
            "Contract violates update_state idempotency on its OWN state: \
             every one of the successive identical-input re-applies changed \
             the byte multiset (no fixpoint), deterministic proof, no \
             sampling. Flagging contract (diagnostic only; load is bounded by \
             ring::contract_merge_budget)."
        );
        op_manager.ring.record_broken_invariant(
            *key,
            crate::ring::BrokenInvariant::NonIdempotent,
            crate::ring::BrokenInvariantDetector::IdenticalInput,
            "never_settled",
        );
    }

    /// Persist an updated contract state via `state_store.update`.
    ///
    /// This is the canonical chokepoint for UPDATE-shaped writes: every
    /// in-place state update funnels through here. Bumping the per-contract
    /// state-write generation immediately after the store succeeds is what
    /// closes the EvictContract re-host race for UPDATE — see
    /// `RuntimePool::remove_contract`.
    pub(super) async fn commit_state_update(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        new_state: &WrappedState,
    ) -> Result<(), ExecutorError> {
        let state_size = new_state.as_ref().len();
        if state_size > MAX_STATE_SIZE {
            crate::contract::record_state_size_rejection(
                crate::contract::StateSizeRejectionStage::PostMergeCommit,
                state_size,
            );
            tracing::warn!(
                contract = %key,
                size_bytes = state_size,
                limit_bytes = MAX_STATE_SIZE,
                "Rejecting oversized contract state at executor layer"
            );
            return Err(ExecutorError::request(StdContractError::Update {
                key: *key,
                cause: format!(
                    "state size {state_size} bytes exceeds maximum allowed {MAX_STATE_SIZE} bytes"
                )
                .into(),
            }));
        }

        // Disk-budget admission gate (#4683): UPDATE is a mutation of an
        // already-hosted, already-counted footprint, NOT a new admission. Use the
        // GROWTH-ONLY check: a shrinking or size-holding CRDT merge (`delta <= 0`)
        // is admitted unconditionally, even when the aggregate is over budget —
        // rejecting it would stall convergence without freeing any bytes, and a
        // relayed UPDATE rejection is silently dropped (fire-and-forget, no
        // `UpdateMsg::Error`), so no one would learn of the stall. Only genuine
        // growth is subjected to the aggregate bound. Fresh PUTs keep the hard
        // `admit_state_write` gate (they are where new footprints enter and carry
        // `PutMsg::Error` propagation). Nothing has landed, so no rollback needed.
        if let Some(op_manager) = &self.op_manager {
            if let Err(over) = op_manager.ring.admit_state_update(key, state_size) {
                tracing::warn!(
                    contract = %key,
                    %over,
                    "Rejecting UPDATE: disk budget exceeded (growth over budget)"
                );
                return Err(ExecutorError::request(StdContractError::Update {
                    key: *key,
                    cause: over.to_string().into(),
                }));
            }
        }

        self.state_store
            .update(key, new_state.clone())
            .await
            .map_err(ExecutorError::other)?;
        // State-write chokepoint (UPDATE): delegate the bump + refresh +
        // report side effects to `Ring::commit_state_write`. See its
        // rustdoc and `RuntimePool::remove_contract` for the EvictContract
        // re-host race this closes; the report leg feeds the governance
        // scoring layer (`docs/design/contract-hardening.md` — Phase 3).
        if let Some(op_manager) = &self.op_manager {
            op_manager.ring.commit_state_write(key, state_size);
        }

        tracing::debug!(
            contract = %key,
            new_size_bytes = new_state.as_ref().len(),
            phase = "update_complete",
            "Contract state updated"
        );

        self.finalize_state_commit(key, parameters, new_state, true)
            .await;

        Ok(())
    }

    /// The complete post-store fan-out for a contract state this node has
    /// just committed. **Every storing path in `runtime/executor_impl.rs` and
    /// `runtime/contract_ops.rs` MUST call this** rather than hand-inlining a
    /// subset of its legs.
    ///
    /// Those two files are the scope, not the whole crate.
    /// `executor/mock_runtime.rs` stores and broadcasts directly, on a
    /// different type, and is compiled unconditionally — so the audit grep in
    /// `.claude/rules/bug-prevention-patterns.md` returns hits from it that are
    /// NOT violations. Stated here so the first person to run that grep does
    /// not have to rediscover it.
    ///
    /// One storing path in `contract_ops.rs` deliberately does NOT call this:
    /// the related-contract install in `get_updated_state`, which writes back a
    /// value it read from the local store moments earlier and so announces no
    /// transition. Its justification is at the site, and a behavioural test
    /// (`related_contract_install_does_not_fan_out_the_get_path_already_did`)
    /// goes red if a call is added there.
    ///
    /// The four legs, in order:
    ///
    /// 1. `Ring::record_contract_update` — dashboard "last updated"
    ///    telemetry. No-op when this peer does not track the contract
    ///    (e.g. a relay forwarding an UPDATE).
    /// 2. `send_update_notification` — locally-subscribed WebSocket
    ///    clients.
    /// 3. `send_delegate_contract_notifications` — locally-subscribed
    ///    delegates. Best-effort and lossy by design (`try_send`); see
    ///    that method.
    /// 4. `broadcast_state_change` — the network. Emitted non-blocking
    ///    (#4145).
    ///
    /// This exists because the legs kept getting dropped one at a time.
    /// All FOUR storing paths — the initial-state install in
    /// `bridged_upsert_contract_state_inner`, `commit_state_update` (the
    /// merge path), and both branches of `contract_ops::perform_contract_put`
    /// (the local re-PUT merge and the fresh store) — re-inlined their own
    /// subset. The initial-install branch omitted the WS-client leg once, then
    /// the delegate leg (#5481); both `perform_contract_put` branches omitted
    /// the telemetry AND delegate legs. Each time silently: the subscription
    /// is still registered, the delegate is still healthy, and no error is
    /// produced anywhere. That is the "manually-inlined originator side
    /// effects" row in `.claude/rules/bug-prevention-patterns.md`. The
    /// source-scrape pin
    /// `pool_tests::delegate_notification_tests::finalize_state_commit_is_the_only_post_store_fan_out_site`
    /// scrapes BOTH files and fails if a leg leaves this helper or a second
    /// site starts calling one directly.
    ///
    /// Every leg is best-effort: none of them can fail the commit, which
    /// has already landed on disk by the time this runs. Note this is a
    /// deliberate change for `perform_contract_put`, which previously
    /// propagated a `send_update_notification` error as a `Put` failure —
    /// i.e. reported a PUT as failed after its state had already been stored
    /// and metered, over a WASM `get_state_delta` trap for some OTHER
    /// client's subscription. The merge path has always logged and continued
    /// in exactly that situation; this makes the two agree.
    ///
    /// Local fan-out legs (telemetry, WebSocket clients, subscribed delegates)
    /// always run on every successful state commit. Leg 4 (`BroadcastStateChange`)
    /// is gated by `broadcast`, which is `false` only for
    /// [`UpsertBroadcastPolicy::SuppressFreshInstall`] on a fresh initial install
    /// whose committed bytes match the incoming payload and for which
    /// `!ring.contract_in_use(key)`.
    pub(super) async fn finalize_state_commit(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        new_state: &WrappedState,
        broadcast: bool,
    ) {
        // 1. Dashboard "last updated" telemetry.
        if let Some(op_manager) = &self.op_manager {
            op_manager.ring.record_contract_update(key);
        }

        // 2. Locally-subscribed WebSocket clients.
        if let Err(err) = self
            .send_update_notification(key, parameters, new_state)
            .await
        {
            tracing::error!(
                contract = %key,
                error = %err,
                phase = "notification_failed",
                "Failed to send update notification"
            );
        }

        // 3. Locally-subscribed delegates.
        self.send_delegate_contract_notifications(key, new_state);

        // 4. The network.
        if broadcast {
            // Summarize the new state once, here, so every fan-out leg finds the
            // summary in the shared cache instead of queueing for this loop.
            self.warm_summary_for_fan_out(key).await;
            self.broadcast_state_change(*key, new_state.clone()).await;
        } else if let Some(op_manager) = &self.op_manager {
            op_manager.broadcast_coverage.no_fan_out(key.id());
            crate::operations::update::propagation_stats::record_propagation_event(
                op_manager,
                key.id(),
                crate::operations::update::propagation_stats::PropagationEvent::SuppressedFreshInstallBroadcast,
            );
        }
    }

    /// Put the summary of the state just committed for `key` into the shared
    /// summary cache, where the broadcast legs read it without a contract-loop
    /// round-trip (`InterestManager::try_get_contract_summary`).
    ///
    /// Does nothing when no neighbour hosts `key`, as the fan-out then has no
    /// targets, or when its legs would not run (`should_summarize_or_broadcast`).
    /// When every neighbour already has the update the fan-out has no legs
    /// either, but the proactive summary notification after a relayed update
    /// uses the summary all the same. Best-effort: a leg that misses the cache
    /// asks the contract loop.
    async fn warm_summary_for_fan_out(&mut self, key: &ContractKey) {
        let may_send = self.op_manager.as_ref().is_some_and(|om| {
            !om.advertised_cohost_pub_keys(key).is_empty()
                && om.ring.should_summarize_or_broadcast(key)
        });
        if !may_send {
            return;
        }
        if let Err(error) = self.bridged_summarize_contract_state(*key).await {
            tracing::debug!(
                contract = %key,
                %error,
                "Could not summarize the committed state before its fan-out"
            );
        }
    }

    /// Send notifications to delegates subscribed to a contract's state changes.
    ///
    /// Checks the global `delegate_subscriptions` registry and sends a
    /// `DelegateNotification` for each subscribed delegate through the channel.
    ///
    /// This is a **best-effort, lossy** notification path: if the bounded channel
    /// is full, notifications are dropped rather than blocking the commit path.
    /// Delegates that require guaranteed delivery should poll contract state
    /// periodically as a fallback.
    fn send_delegate_contract_notifications(&self, key: &ContractKey, new_state: &WrappedState) {
        // On a hosted node every delegate run belongs to a user, and the node
        // runs no delegate on its own, so no notification is built or sent.
        // A delegate's subscription still keeps the contract current on the
        // node; the delegate is not run for its changes. The contract loop
        // checks again before running one (`handle_delegate_notification`).
        if self.hosted_mode {
            return;
        }
        let tx = match &self.delegate_notification_tx {
            Some(tx) => tx,
            None => return,
        };

        let instance_id = *key.id();
        // Snapshot subscribers; the registry returns an owned Vec so no shard
        // lock is held across the sends below.
        let subscribers = crate::wasm_runtime::delegate_subscriptions::subscribers_of(&instance_id);
        if subscribers.is_empty() {
            return;
        }

        tracing::debug!(
            contract = %key,
            subscriber_count = subscribers.len(),
            "Sending delegate contract notifications"
        );

        // Share one Arc allocation across all subscribers
        let shared_state = Arc::new(new_state.clone());

        for delegate_key in subscribers {
            match tx.try_send(super::DelegateNotification {
                delegate_key: delegate_key.clone(),
                contract_id: instance_id,
                new_state: Arc::clone(&shared_state),
            }) {
                Ok(()) => {
                    // Ordinary use, which is what orders cap eviction: a
                    // subscription that is actually delivering stays warm, so
                    // the one dropped under pressure is whichever this delegate
                    // has heard about least recently. Stamped on successful
                    // enqueue only — a notification dropped by a full channel is
                    // not evidence the delegate is using the subscription.
                    crate::wasm_runtime::delegate_subscriptions::note_notified(
                        &instance_id,
                        &delegate_key,
                    );
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    static DROPPED: AtomicUsize = AtomicUsize::new(0);
                    let total = DROPPED.fetch_add(1, Ordering::Relaxed) + 1;
                    tracing::warn!(
                        contract = %key,
                        delegate = %delegate_key,
                        total_dropped = total,
                        "Delegate notification channel full — notification dropped"
                    );
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    tracing::warn!(
                        contract = %key,
                        "Delegate notification channel closed — removing stale subscriptions"
                    );
                    // Receiver is gone; clean up all subscriptions for this contract
                    // to prevent repeated failed sends on future state updates,
                    // and release the interest they took (#5542).
                    //
                    // IN MEMORY ONLY. This channel closes when the node shuts
                    // down, and the persisted subscriptions must survive
                    // exactly that (#5493): erasing them here would erase every
                    // delegate's subscriptions on every clean shutdown.
                    crate::wasm_runtime::delegate_subscriptions::remove_contract(
                        &instance_id,
                        crate::wasm_runtime::delegate_subscriptions::Durability::InMemoryOnly,
                    );
                    crate::wasm_runtime::delegate_interest::release_contract(&instance_id);
                    return;
                }
            }
        }
    }

    /// Judge this node's stored state for the corrupted-state recovery check.
    ///
    /// Related state is resolved from the local store only and never fetched,
    /// and no caller-supplied map is used. Only a definite `Invalid` (including
    /// a guest-side validation error on the stored bytes) permits recovery; a
    /// host timeout, scheduler overload, unresolved or malformed related
    /// request is `Unknown`.
    pub(in crate::contract::executor) async fn classify_local_for_recovery(
        &mut self,
        key: &ContractKey,
        params: &Parameters<'_>,
        current_state: &WrappedState,
    ) -> LocalVerdict {
        let classify_err = |e: crate::wasm_runtime::ContractError| classify_validate_error(&e);
        match self
            .runtime
            .validate_state(key, params, current_state, &RelatedContracts::default())
        {
            Ok(ValidateResult::Valid) => LocalVerdict::Valid,
            Ok(ValidateResult::Invalid) => LocalVerdict::Invalid,
            Err(e) => classify_err(e),
            Ok(ValidateResult::RequestRelated(ids)) => {
                let map = match self
                    .resolve_related_verified(key, ids, RelatedResolveMode::LocalOnly)
                    .await
                {
                    Ok(RelatedResolution::Resolved(map)) => map,
                    Ok(RelatedResolution::Missing(_)) | Err(_) => return LocalVerdict::Unknown,
                };
                match self.runtime.validate_state(
                    key,
                    params,
                    current_state,
                    &RelatedContracts::from(map),
                ) {
                    Ok(ValidateResult::Valid) => LocalVerdict::Valid,
                    Ok(ValidateResult::Invalid) => LocalVerdict::Invalid,
                    Ok(ValidateResult::RequestRelated(_)) => LocalVerdict::Unknown,
                    Err(e) => classify_err(e),
                }
            }
        }
    }

    /// Replay UPDATEs that were queued while a contract was initializing onto
    /// the state just installed, in order. Returns whether a replay committed.
    ///
    /// Each operation is validated through `fetch_related_for_validation` with
    /// the deferral flag set: related state comes from this node's store only,
    /// and an operation that needs related state this node does not hold is
    /// DROPPED (logged at warn), never fetched and never parked. A definite
    /// `Valid` is required to commit. The queued operation's own related map is
    /// not used.
    pub(in crate::contract::executor) async fn replay_queued_ops(
        &mut self,
        key: ContractKey,
        params: &Parameters<'_>,
        installed_state: &mut WrappedState,
        queued_ops: Vec<crate::contract::executor::init_tracker::QueuedOperation>,
        completion_now: u64,
    ) -> bool {
        let mut replay_committed = false;
        for op in queued_ops {
            let queue_time = ContractInitTracker::queue_wait_duration(&op, completion_now);
            tracing::info!(
                contract = %key,
                queue_time_ms = queue_time.as_millis(),
                is_delta = matches!(op.update, Either::Right(_)),
                has_related = op.related_contracts.states().next().is_some(),
                "Replaying queued operation after initialization"
            );

            // Dropping an oversized queued entry with a warning (rather than
            // triggering a resync) is safe: no valid contract state or delta can
            // exceed `MAX_STATE_SIZE` under network admission rules, so any
            // entry above the cap is malformed or from a pre-guard caller.
            let replay_updates = match op.update {
                Either::Left(state) => {
                    let state_size = state.as_ref().len();
                    if state_size > MAX_STATE_SIZE {
                        tracing::warn!(
                            contract = %key,
                            size_bytes = state_size,
                            limit_bytes = MAX_STATE_SIZE,
                            "Dropping oversized queued state before WASM replay"
                        );
                        continue;
                    }
                    vec![UpdateData::State(state.into())]
                }
                Either::Right(delta) => {
                    let delta_size = delta.as_ref().len();
                    if delta_size > MAX_STATE_SIZE {
                        tracing::warn!(
                            contract = %key,
                            size_bytes = delta_size,
                            limit_bytes = MAX_STATE_SIZE,
                            "Dropping oversized queued delta before WASM replay"
                        );
                        continue;
                    }
                    vec![UpdateData::Delta(delta)]
                }
            };

            match self
                .attempt_state_update(params, &*installed_state, &key, &replay_updates)
                .await
            {
                Ok(Either::Left(new_state)) => {
                    // Validate before accepting. Related state
                    // is resolved from this node's store only
                    // (deferred fetches are skipped, not run
                    // inline); a definite Valid is required.
                    let valid = match self
                        .fetch_related_for_validation(&key, params, &new_state, true)
                        .await
                    {
                        Ok(ValidateResult::Valid) => true,
                        Ok(_) => false,
                        Err(e) => {
                            // A queued operation is dropped, not
                            // deferred, when its related state is
                            // not held (design: replay never
                            // fetches). Say so, apart from a
                            // genuinely invalid result.
                            match e.into_defer_related_fetch() {
                                Ok(missing) => tracing::warn!(
                                    contract = %key,
                                    missing = missing.len(),
                                    "Queued operation dropped: related state not held locally"
                                ),
                                Err(e) => tracing::warn!(
                                    contract = %key,
                                    error = %e,
                                    "Queued operation dropped: validation failed"
                                ),
                            }
                            continue;
                        }
                    };

                    if valid && new_state.as_ref() != installed_state.as_ref() {
                        // The caller's registration covers one fan-out, and
                        // each replayed operation has its own.
                        let op_manager = self.op_manager.clone();
                        let coverage = op_manager
                            .as_ref()
                            .map(|op_manager| op_manager.register_local_write(&key));
                        match self.commit_state_update(&key, params, &new_state).await {
                            Ok(()) => {
                                if let Some(coverage) = coverage {
                                    coverage.keep();
                                }
                                *installed_state = new_state;
                                replay_committed = true;
                            }
                            Err(e) => {
                                tracing::warn!(
                                    contract = %key,
                                    error = %e,
                                    "Failed to commit replayed queued operation"
                                );
                            }
                        }
                    } else if !valid {
                        tracing::warn!(
                            contract = %key,
                            "Queued operation produced invalid state, skipping"
                        );
                    }
                }
                Ok(Either::Right(_missing)) => {
                    tracing::warn!(
                        contract = %key,
                        "Queued operation needs related contracts, skipping"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        contract = %key,
                        error = %e,
                        "Failed to replay queued operation, skipping"
                    );
                }
            }
        }
        replay_committed
    }

    /// Test stand-in for the store write the real sub-op GET performs before it
    /// answers: caches the declared contract and the state the stub returned.
    #[cfg(test)]
    async fn test_apply_stubbed_fetch_cache(
        &mut self,
        fetched: &[(ContractInstanceId, Option<WrappedState>)],
    ) {
        for (id, answer) in fetched {
            let (Some(state), Some(container)) = (answer, super::test_fetch_cache_container(id))
            else {
                continue;
            };
            let key = container.key();
            let params = container.params().into_owned();
            self.runtime
                .store_contract(container)
                .expect("test fetch cache: store contract");
            self.state_store
                .store(key, state.clone(), params)
                .await
                .expect("test fetch cache: store state");
        }
    }

    /// Resolve the states of `requested_ids` from this node's own sources and
    /// nothing else: the local `state_store`, then (in `Network` mode only)
    /// this node's own sub-operation GET. No caller-supplied map is consulted,
    /// so every state returned here is store-backed.
    ///
    /// Shared by validation, the deferral resume path and the corrupted-state
    /// recovery check (`classify_local_for_recovery`). Rejects an empty
    /// request, a self-reference and more than
    /// `MAX_RELATED_CONTRACTS_PER_REQUEST` distinct ids.
    ///
    /// - `LocalOnly`: never fetches; ids not in the store come back as `Missing`.
    /// - `Defer`: like `LocalOnly`, the caller turns `Missing` into
    ///   `DeferRelated` so the GET runs off the serial loop (#4391).
    /// - `Network`: parallel own-GET for ids not in the store, bounded by
    ///   `RELATED_FETCH_TIMEOUT` (#4077).
    async fn resolve_related_verified(
        &mut self,
        key: &ContractKey,
        requested_ids: Vec<ContractInstanceId>,
        mode: RelatedResolveMode,
    ) -> Result<RelatedResolution, ExecutorError> {
        // Reject empty requests
        if requested_ids.is_empty() {
            tracing::warn!(
                contract = %key,
                "Contract returned RequestRelated with empty list"
            );
            return Err(ExecutorError::request(StdContractError::Put {
                key: *key,
                cause: "contract requested related contracts but provided empty list".into(),
            }));
        }

        // Reject self-reference
        let self_id = key.id();
        if requested_ids.iter().any(|id| id == self_id) {
            tracing::warn!(
                contract = %key,
                "Contract requested its own state as a related contract"
            );
            return Err(ExecutorError::request(StdContractError::Put {
                key: *key,
                cause: "contract cannot request itself as a related contract".into(),
            }));
        }

        // Dedup
        let unique_ids: crate::util::DecisionHashSet<ContractInstanceId> =
            requested_ids.into_iter().collect();

        // Reject too many
        if unique_ids.len() > MAX_RELATED_CONTRACTS_PER_REQUEST {
            tracing::warn!(
                contract = %key,
                requested = unique_ids.len(),
                limit = MAX_RELATED_CONTRACTS_PER_REQUEST,
                "Contract requested too many related contracts"
            );
            return Err(ExecutorError::request(StdContractError::Put {
                key: *key,
                cause: format!(
                    "contract requested {} related contracts, limit is {}",
                    unique_ids.len(),
                    MAX_RELATED_CONTRACTS_PER_REQUEST
                )
                .into(),
            }));
        }

        let mut related_map: HashMap<ContractInstanceId, Option<State<'static>>> =
            HashMap::with_capacity(unique_ids.len());

        if mode != RelatedResolveMode::Network {
            // LOCAL-ONLY: this path MUST NEVER call `fetch_related_via_network`
            // (which awaits a network GET inline on the serial loop). See #4391.
            let mut missing = Vec::new();
            for id in unique_ids.iter() {
                if let Some(full_key) = self.bridged_lookup_key(id) {
                    if let Ok(state) = self.state_store.get(&full_key).await {
                        related_map.insert(*id, Some(State::from(state.as_ref().to_vec())));
                        continue;
                    }
                }
                missing.push(*id);
            }
            if !missing.is_empty() {
                return Ok(RelatedResolution::Missing(missing));
            }
            return Ok(RelatedResolution::Resolved(related_map));
        }

        tracing::debug!(
            contract = %key,
            related_count = unique_ids.len(),
            "Fetching related contracts for validation"
        );

        // Network mode (delegate-driven PUTs, direct callers): try the local
        // state_store first, escalate to a network GET when the executor has an
        // `op_manager` attached. The GET is this node's own sub-operation, whose
        // result is store-backed (see `fetch_related_via_network`). Mock
        // executors that lack an `op_manager` get the legacy MissingRelated.
        //
        // Parallel fetch via `join_all`: each id races its own sub-op GET, so
        // the budget is per-id in the common case. See freenet/freenet-core#4077.
        // Step 1 (shared borrow): per id, a local hit or this node's own GET.
        // The GET's ANSWER is not trusted as state: only whether it succeeded.
        let this: &Self = &*self;
        let fetch_all = async {
            let results: Vec<(
                ContractInstanceId,
                Result<Option<WrappedState>, ExecutorError>,
            )> = futures::future::join_all(unique_ids.iter().map(|id| {
                let id = *id;
                async move {
                    if let Some(full_key) = this.bridged_lookup_key(&id) {
                        if this.state_store.get(&full_key).await.is_ok() {
                            return (id, Ok(None));
                        }
                    }
                    let outcome = fetch_related_via_network(this.op_manager.as_ref(), &id)
                        .await
                        .map(Some);
                    (id, outcome)
                }
            }))
            .await;
            let mut fetched = Vec::with_capacity(results.len());
            for (id, res) in results {
                fetched.push((id, res?));
            }
            Ok::<_, ExecutorError>(fetched)
        };

        let fetched = match tokio::time::timeout(RELATED_FETCH_TIMEOUT, fetch_all).await {
            Ok(Ok(fetched)) => fetched,
            Ok(Err(e)) => {
                tracing::warn!(
                    contract = %key,
                    error = %e,
                    "Failed to fetch related contracts"
                );
                return Err(e);
            }
            Err(_elapsed) => {
                tracing::warn!(
                    contract = %key,
                    timeout_secs = RELATED_FETCH_TIMEOUT.as_secs(),
                    total = unique_ids.len(),
                    "Timed out fetching related contracts"
                );
                return Err(ExecutorError::request(StdContractError::Put {
                    key: *key,
                    cause: "timed out fetching related contracts".into(),
                }));
            }
        };

        // Step 2 (exclusive borrow): a test stub stands in for the sub-op GET's
        // store write; production does nothing here.
        #[cfg(test)]
        self.test_apply_stubbed_fetch_cache(&fetched).await;

        // Step 3: every state handed to validation is a STORE re-read, fetched
        // or not. A fetched id that is not in the store afterwards is missing.
        for (id, _) in &fetched {
            let state = match self.bridged_lookup_key(id) {
                Some(full_key) => self.state_store.get(&full_key).await.ok(),
                None => None,
            };
            match state {
                Some(state) => {
                    related_map.insert(*id, Some(State::from(state.as_ref().to_vec())));
                }
                None => {
                    tracing::warn!(
                        contract = %key,
                        related = %id,
                        "Related contract not in the store after a successful fetch"
                    );
                    return Err(ExecutorError::missing_related(*id));
                }
            }
        }
        Ok(RelatedResolution::Resolved(related_map))
    }

    /// Validate a contract's state, resolving related contracts if requested.
    ///
    /// Related-contract state given to `validate_state` comes only from this
    /// node's `state_store` or this node's own fetch (`resolve_related_verified`);
    /// the first call always sees an empty map.
    ///
    /// Depth=1 only: the original contract may request related contract states via
    /// `RequestRelated`. Those are resolved and `validate_state` is called exactly
    /// once more. If the second call also returns `RequestRelated`, that's an
    /// error — contracts must declare all dependencies in one round.
    ///
    /// # Return value
    /// On success, returns only `Valid` or `Invalid`, never `RequestRelated`.
    /// `RequestRelated` is resolved internally or converted to an error.
    ///
    /// # Safety limits
    /// - At most `MAX_RELATED_CONTRACTS_PER_REQUEST` (10) related contracts
    /// - Self-reference (requesting own ID) is rejected
    /// - Empty `RequestRelated` is rejected
    /// - Overall timeout of `RELATED_FETCH_TIMEOUT` (10s)
    async fn fetch_related_for_validation(
        &mut self,
        key: &ContractKey,
        params: &Parameters<'_>,
        state: &WrappedState,
        defer_related_fetch: bool,
    ) -> Result<ValidateResult, ExecutorError> {
        let result = self
            .runtime
            .validate_state(key, params, state, &RelatedContracts::default())
            // #4864 round-7 (Codex P1): a validation-phase WASM error (a runaway
            // `validate_state` that blows the deadline, or a queue-saturation
            // scheduler timeout) must classify exactly like a merge-phase error.
            // With `op = Some(Upsert(*key))` it routes through `update_exec_error`
            // → `Update{cause: "execution error: ..."}`, so `is_wasm_timeout` /
            // `is_scheduler_timeout` / `is_contract_exec_rejection` all match and
            // the UPDATE driver records the backoff. `op = None` would route it to
            // `ExecutorError::other` and the driver would record NOTHING, letting a
            // contract whose runaway half is `validate_state` burn the full budget
            // per broadcast without ever backing off. `key` is in scope here, so
            // the fix is trivially correct.
            .map_err(|e| ExecutorError::execution(e, Some(InnerOpError::Upsert(*key))))?;

        let requested_ids = match result {
            ValidateResult::Valid | ValidateResult::Invalid => return Ok(result),
            ValidateResult::RequestRelated(ids) => ids,
        };

        let mode = if defer_related_fetch {
            RelatedResolveMode::Defer
        } else {
            RelatedResolveMode::Network
        };
        let related_map = match self
            .resolve_related_verified(key, requested_ids, mode)
            .await?
        {
            RelatedResolution::Resolved(map) => map,
            // Deferrable mode: anything unresolved is surfaced via `DeferRelated`
            // so the caller off-loads the fetch; on resume the fetched (store
            // re-read) state is in the store, OR (if a misbehaving contract
            // re-requests something never stored) the one-deferral cap yields
            // MissingRelated — never an inline network GET. See #4391.
            RelatedResolution::Missing(missing) => {
                return Err(ExecutorError::defer_related_fetch(missing));
            }
        };

        // Conformance capture (#5376), production path.
        //
        // Related state reaches this executor by two routes and capture used to see
        // only one. When `update_state` returns `RequestRelated`, the retry loop
        // resolves each contract and pushes it into `updates` as
        // `UpdateData::RelatedState`, so it travels inside the transition and the
        // observation in `attempt_state_update` records it. When `validate_state`
        // asks, it is answered HERE instead, used for the retry validation below, and
        // dropped — and the transition for this same operation has already been
        // observed by the time we get here, so it could not carry this.
        //
        // Missing it left contracts whose VALIDITY depends on another contract
        // unjudgeable: every replayed case dead-ends at
        // `Inconclusive::RelatedRequired`, which reads exactly like a clean result.
        //
        // There is a SECOND implementation of this same resolution,
        // `fetch_related_for_validation_network` in `contract_ops.rs`, reached only
        // from `run_local_node` — i.e. `OperationMode::Local`, which never joins the
        // ring. It carries the same call for local-mode and `fdev` runs. Both are
        // instrumented on purpose; THIS one is the path a network peer takes, and an
        // earlier version of this fix patched only the other one, which would have
        // changed nothing for any real capture.
        //
        // Costs no fetch: these states were resolved for this node's own validation,
        // local-store-first, and are already in hand. Byte-budgeted and dropped rather
        // than blocking, like every other capture path.
        if let Some(capture) = crate::conformance::capture::global() {
            let size_hint: usize = related_map
                .values()
                .flatten()
                .map(|state| state.as_ref().len())
                .sum();
            capture.observe_related_with(*key.id(), size_hint, || {
                related_map
                    .iter()
                    .filter_map(|(id, state)| state.as_ref().map(|s| (*id, s.as_ref().to_vec())))
                    .collect()
            });
        }

        let populated_related = RelatedContracts::from(related_map);
        let retry_result = self
            .runtime
            .validate_state(key, params, state, &populated_related)
            // #4864 round-7: classify the second-round validation error too (see
            // the first `validate_state` call above for the rationale).
            .map_err(|e| ExecutorError::execution(e, Some(InnerOpError::Upsert(*key))))?;

        // If the contract requests more related contracts, that's depth>1 — reject
        if let ValidateResult::RequestRelated(_) = &retry_result {
            tracing::warn!(
                contract = %key,
                "Contract returned RequestRelated after related contracts were provided (depth>1 not supported)"
            );
            return Err(ExecutorError::request(StdContractError::Put {
                key: *key,
                cause: "contract requested additional related contracts after first round (depth=1 limit exceeded)".into(),
            }));
        }

        Ok(retry_result)
    }

    /// Build an Update error for a non-Valid validation result.
    ///
    /// Used by UPDATE code paths. For PUT paths, use `validation_error_put`.
    pub(super) fn validation_error(key: ContractKey, result: ValidateResult) -> ExecutorError {
        match result {
            ValidateResult::Invalid => {
                ExecutorError::request(freenet_stdlib::client_api::ContractError::Update {
                    key,
                    cause: "invalid outcome state".into(),
                })
            }
            ValidateResult::RequestRelated(_) => {
                tracing::error!(
                    contract = %key,
                    "validation_error called with RequestRelated — expected only Invalid"
                );
                ExecutorError::request(freenet_stdlib::client_api::ContractError::Update {
                    key,
                    cause: "missing related contracts for validation".into(),
                })
            }
            ValidateResult::Valid => {
                tracing::error!(
                    contract = %key,
                    "validation_error called with Valid result — this is a bug"
                );
                ExecutorError::internal_error()
            }
        }
    }

    /// Build a Put error for a non-Valid validation result.
    ///
    /// Used by PUT code paths to preserve correct error semantics for callers.
    pub(super) fn validation_error_put(key: ContractKey, result: ValidateResult) -> ExecutorError {
        match result {
            ValidateResult::Invalid => ExecutorError::request(StdContractError::Put {
                key,
                cause: "invalid outcome state after merge".into(),
            }),
            ValidateResult::RequestRelated(_) => {
                tracing::error!(
                    contract = %key,
                    "validation_error_put called with RequestRelated — expected only Invalid"
                );
                ExecutorError::request(StdContractError::Put {
                    key,
                    cause: "missing related contracts for validation".into(),
                })
            }
            ValidateResult::Valid => {
                tracing::error!(
                    contract = %key,
                    "validation_error_put called with Valid result — this is a bug"
                );
                ExecutorError::internal_error()
            }
        }
    }

    pub(super) async fn broadcast_state_change(&self, key: ContractKey, new_state: WrappedState) {
        if let Some(op_manager) = &self.op_manager {
            // Non-blocking emit: a 30-second `notify_node_event(...).await`
            // on the commit path was the primary back-pressure source that
            // wedged both gateways on 2026-05-24 (#4145). A missed broadcast
            // heals via the next fan-out of this contract, which goes to every
            // co-host while `BroadcastCoverageStore::fan_out_dropped` remembers
            // the drop, or via
            // summary-mismatch SyncStateToPeer rounds — the executor must not
            // stall here.
            if let Err(err) =
                op_manager.try_notify_node_event(crate::message::NodeEvent::BroadcastStateChange {
                    key,
                    new_state,
                    is_retry: false,
                    is_reemit: false,
                })
            {
                // Best-effort by design (see #4145 and above).
                // Per-occurrence WARN here flooded
                // gateways under fan-out at the same rate as the
                // helper-internal log it mirrored (#4238). The
                // rate-limited `notify_node_event: Notification channel
                // full for too long` ERROR in op_state_manager.rs is the
                // sustained-back-pressure alert operators should grep for.
                tracing::debug!(
                    contract = %key,
                    error = %err,
                    "Failed to broadcast state change to network peers (best-effort)"
                );
            }
        }
    }

    pub(super) async fn send_update_notification(
        &mut self,
        key: &ContractKey,
        params: &Parameters<'_>,
        new_state: &WrappedState,
    ) -> Result<(), ExecutorError> {
        tracing::debug!(contract = %key, "notify of contract update");
        let key = *key;
        let instance_id = *key.id();

        // Set by the LOCAL fan-out arm when its channel-closed cleanup empties
        // the subscriber vec. The removal itself has to happen after the
        // if/else chain, because that arm holds `&mut` borrows of both maps for
        // its whole body. The shared arm does the equivalent inline (it works
        // through `Arc<DashMap>`, not `&mut self`), and leaves this false.
        let mut local_entry_became_empty = false;

        // Resolved before either fan-out arm takes its `&mut` borrows: both arms
        // hold two executor maps mutably for the whole loop, so the
        // `self.contract_exec_metrics()` accessor (which borrows ALL of `self`)
        // is unusable inside them.
        //
        // Deliberately the FIELD, not that accessor and not an `Arc` clone: this
        // borrows only `self.op_manager`, which is disjoint from
        // `self.update_notifications`, `self.subscriber_summaries` and
        // `self.runtime`, so the borrow checker allows it and the cost is a
        // pointer. An `Arc` clone here would instead charge two atomic RMWs to
        // every committed update on the zero-local-subscriber path — the
        // overwhelmingly common one for a contract this node hosts for the
        // network, which returns below without recording anything.
        //
        // Neither delta below has a cache in front of it, so they land on the
        // `uncached` arm — see `ring::contract_exec_metrics` for why the cached
        // and uncached WASM totals are separate counters.
        let exec_metrics = self
            .op_manager
            .as_ref()
            .map(|om| om.ring.contract_exec_metrics());

        if let (Some(shared_notifications), Some(shared_summaries)) = (
            self.shared_notifications.as_ref(),
            self.shared_summaries.as_ref(),
        ) {
            // Snapshot subscribers and release the DashMap read-lock before sending.
            // Kept as `Option` rather than collapsed to an empty Vec: ABSENT and
            // PRESENT-but-EMPTY need different handling below, and distinguishing
            // them here keeps the ABSENT path — the overwhelmingly common one —
            // a pure READ. Collapsing first and re-deriving the distinction from
            // a `remove_if` would take a shard WRITE lock on every committed
            // update for every contract with no local subscriber.
            let notifiers_snapshot: Option<Vec<super::SubscriberEntry>> = shared_notifications
                .get(&instance_id)
                .map(|notifiers| notifiers.value().clone());

            // #4681, re-scoped by #5040: an empty snapshot is TWO distinct
            // states, and only one of them is an anomaly.
            //
            // * ABSENT entry — no local client is subscribed: either none ever
            //   was, or the last one disconnected cleanly (`RuntimePool::
            //   remove_client` drops the entry outright). This is the NORMAL
            //   steady state for a contract this node hosts for the NETWORK:
            //   the network mesh is fed by `broadcast_state_change`, not by
            //   this local fan-out, so nothing is undelivered and nothing is
            //   lost. Warning per occurrence made a routine fact read as a
            //   dropped notification and buried the real signal below — one
            //   production node logged 22,413 of these in a single day, 96.6%
            //   of them for one zero-subscriber contract (#5040). PR #4773's
            //   own reviewer note predicted exactly this ("fires on the commit
            //   path for contracts with zero local subscribers (common on
            //   relays/gateways) ... a follow-up could rate-limit it if it
            //   proves noisy").
            //
            // * PRESENT but EMPTY: a subscriber's channel closed before its
            //   Disconnect reached the handler, so the failure `retain` below
            //   emptied the vec in place. That loss is already recorded at the
            //   point of loss (counted, and one DEBUG line naming the client),
            //   so this is a backstop: it is reported ONCE and the stale entry
            //   (with its already-emptied summaries sibling) is dropped, rather
            //   than re-warning on every committed update forever. The `retain`
            //   below now also removes the entry as it empties, which is the
            //   real source fix; this arm catches anything that still slips
            //   through. Both adopt the "drop the entry when it goes empty"
            //   convention the interest/subscriber maps already use
            //   (`interest.rs`, `hosting.rs`: `remove_if(.., |_, v| v.is_empty())`).
            //
            // NOTE ON VISIBILITY: `debug!` is compiled OUT of release builds by
            // `release_max_level_info` (see crates/core/Cargo.toml), so the
            // ABSENT case below is deliberately INVISIBLE in production, not
            // merely quieter. That is intended — it is the steady state and
            // carries no operator action — but it does mean a log grep can no
            // longer distinguish "no subscriber registered" from "never
            // reached", which #4681 had relied on. See #5040.
            let notifiers_snapshot = match notifiers_snapshot {
                None => {
                    if let Some(op_manager) = self.op_manager.as_ref() {
                        op_manager.ring.record_notification_no_local_subscriber();
                    }
                    tracing::debug!(
                        %instance_id,
                        registered_contracts = shared_notifications.len(),
                        "send_update_notification: no local subscriber for contract \
                         (shared storage); nothing to deliver locally"
                    );
                    return Ok(());
                }
                Some(notifiers) if notifiers.is_empty() => {
                    // Captured BEFORE the removal below, so the count describes
                    // the moment of observation rather than the moment after
                    // cleanup (which would undercount by exactly this entry).
                    let registered_contracts = shared_notifications.len();
                    // Gate the summaries removal on the notifications removal
                    // actually happening: `remove_if` re-checks emptiness under
                    // the shard lock, so if a client registered between the
                    // snapshot above and here the entry is no longer empty, the
                    // removal declines — and we must NOT then drop that new
                    // client's summary. The next committed update serves them.
                    if shared_notifications
                        .remove_if(&instance_id, |_, notifiers| notifiers.is_empty())
                        .is_some()
                    {
                        // Unconditional, NOT `remove_if(.., is_empty)`: with no
                        // channels left under this key, every summary beneath it
                        // belongs to a client that can no longer be notified. A
                        // conditional removal would orphan exactly the realistic
                        // case, because a summaries sibling is typically still
                        // NON-empty at this point.
                        shared_summaries.remove(&instance_id);
                        tracing::warn!(
                            %instance_id,
                            registered_contracts,
                            "send_update_notification: no subscriber snapshot for contract \
                             (shared storage); stale entry dropped — the subscriber was \
                             lost on an earlier update, when its channel was found closed"
                        );
                    } else {
                        // The removal DECLINED: a client registered between the
                        // snapshot above and this call, so the entry is no
                        // longer empty. This update is not delivered to them
                        // (the snapshot predates their arrival); the next
                        // committed update is.
                        //
                        // Logged rather than left silent, though note this is a
                        // DEBUG-BUILD aid only: `release_max_level_info`
                        // compiles it out, so in production this path is as
                        // silent as it was. It is recorded because a registered
                        // subscriber, a committed update, and zero evidence is
                        // the #4681 shape, and a debug-build trace is better
                        // than nothing while the window stays unreachable.
                        tracing::debug!(
                            %instance_id,
                            "send_update_notification: subscriber registered concurrently with \
                             the stale-entry cleanup; this update was not delivered to it, the \
                             next one will be"
                        );
                    }
                    return Ok(());
                }
                Some(notifiers) => notifiers,
            };

            // Only clone at most `MAX_DELTA_COMPUTATIONS_PER_FANOUT` summaries
            // instead of cloning the full subscriber summary map (up to 4096
            // entries on hosted nodes) on every state update.
            let mut delta_summaries: HashMap<ClientId, StateSummary<'static>> = HashMap::new();
            let mut delta_cap_exceeded = false;
            if let Some(contract_summaries) = shared_summaries.get(&instance_id) {
                for entry in &notifiers_snapshot {
                    if let Some(Some(summary)) = contract_summaries.get(&entry.client_id) {
                        if delta_summaries.len() >= super::MAX_DELTA_COMPUTATIONS_PER_FANOUT {
                            delta_cap_exceeded = true;
                            break;
                        }
                        delta_summaries.insert(entry.client_id, summary.clone());
                    }
                }
            }
            if delta_cap_exceeded {
                tracing::debug!(
                    contract = %key,
                    cap = super::MAX_DELTA_COMPUTATIONS_PER_FANOUT,
                    "Delta computation cap reached, sending shared full state to remaining subscribers"
                );
            }

            maybe_warn_high_fanout(&key, &notifiers_snapshot);

            let mut failures: std::collections::HashSet<ClientId> =
                std::collections::HashSet::new();
            // Clients whose cached summary must be invalidated to `None` so
            // subsequent notifications send full state: clients whose channel
            // was full (#4681), or whose `get_state_delta` failed.
            let mut resync_clients: Vec<ClientId> = Vec::new();
            let mut channel_full_count = 0usize;
            let mut first_channel_full_client: Option<ClientId> = None;
            // Lazily allocate a single shared full-state notification across all
            // subscribers that do not receive a computed delta (no state clones
            // per recipient, and wire bytes are serialized at most once per
            // encoding via `SharedNotification`).
            let mut shared_full_notification: Option<
                Arc<crate::client_events::SharedNotification>,
            > = None;

            for entry in &notifiers_snapshot {
                let peer_key = &entry.client_id;
                let notifier = &entry.sender;

                let notification = match delta_summaries.get(peer_key) {
                    Some(summary) => {
                        if let Some(m) = exec_metrics {
                            m.record_delta_wasm_uncached();
                        }
                        match self
                            .runtime
                            .get_state_delta(&key, params, new_state, summary)
                        {
                            Ok(delta) => crate::client_events::HostNotification::unique(Ok(
                                ContractResponse::UpdateNotification {
                                    key,
                                    update: delta.to_owned().into(),
                                }
                                .into(),
                            )),
                            Err(err) => {
                                resync_clients.push(*peer_key);
                                tracing::warn!(
                                    client = %peer_key,
                                    contract = %key,
                                    error = %err,
                                    "Failed to compute state delta for subscriber (shared storage); \
                                     clearing cached summary and falling back to full state"
                                );
                                shared_full_message(&mut shared_full_notification, key, new_state)
                            }
                        }
                    }
                    None => shared_full_message(&mut shared_full_notification, key, new_state),
                };

                match notifier.try_send(notification) {
                    Ok(()) => {
                        tracing::debug!(
                            client = %peer_key,
                            contract = %key,
                            phase = "notification_sent_shared",
                            "Sent update notification to client (shared storage)"
                        );
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        // #4681 mechanism 2. Dropping this notification is
                        // recoverable ONLY if the client is later resent the
                        // whole state. If what we just dropped was a DELTA, the
                        // client has permanently diverged: deltas are
                        // incremental, so a missed one is never made up by
                        // subsequent deltas, and the subscriber stays silently
                        // wrong rather than merely stale.
                        //
                        // So invalidate its cached summary below. An absent or
                        // `None` summary makes the next notification full state
                        // (see the `delta_summaries` lookup above), which resyncs
                        // the client. Deliberately NOT a blocking `send`/
                        // `send_timeout`: this runs on the serial
                        // contract-handling loop, and blocking here is the
                        // #4145 class of wedge that channel-safety.md forbids.
                        resync_clients.push(*peer_key);
                        if let Some(op_manager) = self.op_manager.as_ref() {
                            op_manager.ring.record_notification_dropped_channel_full();
                        }
                        channel_full_count += 1;
                        if first_channel_full_client.is_none() {
                            first_channel_full_client = Some(*peer_key);
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        failures.insert(*peer_key);
                        if let Some(op_manager) = self.op_manager.as_ref() {
                            op_manager.ring.record_notification_dropped_channel_closed();
                        }
                        // The normal sign of a client that left (#6070): its
                        // receiver drops with its connection, before its
                        // Disconnect reaches this executor, so an update
                        // queued ahead of the Disconnect lands here. The
                        // Disconnect then removes whatever else the client
                        // was subscribed to (`remove_client`). Not a fault,
                        // hence DEBUG; release builds compile that out, and
                        // the counter above is what stays visible there.
                        tracing::debug!(
                            client = %peer_key,
                            contract = %key,
                            phase = "notification_send_failed_shared",
                            "Failed to send update notification to client (channel closed)"
                        );
                    }
                }
            }

            if channel_full_count > 0
                && let Some(suppressed) = super::CHANNEL_FULL_LOG.permit()
            {
                tracing::warn!(
                    contract = %key,
                    dropped_count = channel_full_count,
                    first_client = ?first_channel_full_client,
                    suppressed_warnings = suppressed,
                    "Subscriber notification channel full: notifications dropped; \
                     invalidating cached summaries so the next update resyncs affected \
                     clients with full state (logged at most once a minute)"
                );
            }

            // Force full-state resync for every client whose channel was full
            // (#4681) or whose `get_state_delta` failed. Setting the summary to
            // `None` rather than removing it keeps the client registered; the
            // delta/full-state match above reads `None` as "send full state".
            if !resync_clients.is_empty() {
                if let Some(mut contract_summaries) = shared_summaries.get_mut(&instance_id) {
                    for client in &resync_clients {
                        if let Some(summary) = contract_summaries.get_mut(client) {
                            *summary = None;
                        }
                    }
                }
            }

            if !failures.is_empty() {
                if let Some(mut notifiers) = shared_notifications.get_mut(&instance_id) {
                    notifiers.retain(|entry| !failures.contains(&entry.client_id));
                }
                if let Some(mut contract_summaries) = shared_summaries.get_mut(&instance_id) {
                    for failed_client in &failures {
                        contract_summaries.remove(failed_client);
                    }
                }
                // Drop the entry AS it empties rather than leaving `Some([])`
                // behind (#5040). The stale empty entry was otherwise pruned
                // only opportunistically (by the next `RuntimePool::
                // remove_client` from any client), so until then every
                // committed update re-warned on it and it inflated the
                // `registered_contracts` count in that warning. The loss
                // itself is already reported above, one DEBUG line per closed
                // channel. Separate statement so the `get_mut` guards above are
                // released before `remove_if` takes the same shard lock.
                //
                // Same gating as the check-site arm: the summaries sibling is
                // dropped only when the notifications removal actually happened,
                // and then unconditionally (any summary under a channel-less key
                // is dead).
                //
                // The gate covers a registration whose notifications-insert
                // lands BEFORE the `remove_if`. It does NOT cover one landing
                // entirely between the successful `remove_if` and the
                // `shared_summaries.remove` below — registration writes the two
                // maps in that order, so such a client ends up with a live
                // channel and no summary. That degrades to a full-state send
                // instead of a delta, never a fault, and it is unreachable
                // while both paths run on the serial contract loop.
                if shared_notifications
                    .remove_if(&instance_id, |_, notifiers| notifiers.is_empty())
                    .is_some()
                {
                    shared_summaries.remove(&instance_id);
                }

                // Decrement per-client subscription counters for failed clients
                if let Some(shared_client_counts) = &self.shared_client_counts {
                    for failed_client in &failures {
                        let remove = shared_client_counts
                            .get_mut(failed_client)
                            .map(|mut count| {
                                *count = count.saturating_sub(1);
                                *count == 0
                            })
                            .unwrap_or(false);
                        if remove {
                            shared_client_counts.remove(failed_client);
                        }
                    }
                }
            }
        } else if let Some(notifiers) = self
            .update_notifications
            .get_mut(&instance_id)
            .filter(|notifiers| !notifiers.is_empty())
        {
            // #4681: only take the fan-out path when a LIVE subscriber remains.
            // A present-but-EMPTY entry (left by the channel-closed cleanup
            // below) is routed to the `else` WARN, not silently skipped.
            let summaries = self.subscriber_summaries.get_mut(&instance_id).unwrap();

            maybe_warn_high_fanout(&key, notifiers);

            let mut failures: std::collections::HashSet<ClientId> =
                std::collections::HashSet::new();
            // Clients whose cached summary is invalidated so future updates
            // send full state (channel-full drops per #4681, or `get_state_delta`
            // failures).
            let mut resync_clients: Vec<ClientId> = Vec::new();
            let mut channel_full_count = 0usize;
            let mut first_channel_full_client: Option<ClientId> = None;
            let mut delta_computations = 0usize;
            let mut delta_cap_logged = false;
            // Lazily allocate a single shared full-state notification across all
            // subscribers that do not receive a computed delta.
            let mut shared_full_notification: Option<
                Arc<crate::client_events::SharedNotification>,
            > = None;

            for entry in notifiers.iter() {
                let peer_key = &entry.client_id;
                let notifier = &entry.sender;
                let peer_summary = summaries.get_mut(peer_key).unwrap();
                let notification = match peer_summary {
                    Some(summary)
                        if delta_computations < super::MAX_DELTA_COMPUTATIONS_PER_FANOUT =>
                    {
                        delta_computations += 1;
                        if let Some(m) = exec_metrics {
                            m.record_delta_wasm_uncached();
                        }
                        match self
                            .runtime
                            .get_state_delta(&key, params, new_state, &*summary)
                        {
                            Ok(delta) => crate::client_events::HostNotification::unique(Ok(
                                ContractResponse::UpdateNotification {
                                    key,
                                    update: delta.to_owned().into(),
                                }
                                .into(),
                            )),
                            Err(err) => {
                                resync_clients.push(*peer_key);
                                tracing::warn!(
                                    client = %peer_key,
                                    contract = %key,
                                    error = %err,
                                    "Failed to compute state delta for subscriber; \
                                     clearing cached summary and falling back to full state"
                                );
                                shared_full_message(&mut shared_full_notification, key, new_state)
                            }
                        }
                    }
                    Some(_) => {
                        if !delta_cap_logged {
                            delta_cap_logged = true;
                            tracing::debug!(
                                contract = %key,
                                cap = super::MAX_DELTA_COMPUTATIONS_PER_FANOUT,
                                "Delta computation cap reached, sending shared full state to remaining subscribers"
                            );
                        }
                        shared_full_message(&mut shared_full_notification, key, new_state)
                    }
                    None => shared_full_message(&mut shared_full_notification, key, new_state),
                };

                match notifier.try_send(notification) {
                    Ok(()) => {
                        tracing::debug!(
                            client = %peer_key,
                            contract = %key,
                            phase = "notification_sent",
                            "Sent update notification to client"
                        );
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        // #4681 mechanism 2 — see the shared arm for the full
                        // rationale. A dropped DELTA diverges the client
                        // permanently, so invalidate its summary and resync
                        // with full state on the next update.
                        resync_clients.push(*peer_key);
                        if let Some(op_manager) = self.op_manager.as_ref() {
                            op_manager.ring.record_notification_dropped_channel_full();
                        }
                        channel_full_count += 1;
                        if first_channel_full_client.is_none() {
                            first_channel_full_client = Some(*peer_key);
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        failures.insert(*peer_key);
                        if let Some(op_manager) = self.op_manager.as_ref() {
                            op_manager.ring.record_notification_dropped_channel_closed();
                        }
                        // DEBUG because this is a client that left, not a
                        // fault: see the shared arm (#6070). That holds only
                        // because `freenet local` removes a client on its
                        // Disconnect too (`node::serve_local_clients`);
                        // while it did not, every client that had ever left
                        // was found here by the next update.
                        tracing::debug!(
                            client = %peer_key,
                            contract = %key,
                            phase = "notification_send_failed",
                            "Failed to send update notification to client (channel closed)"
                        );
                    }
                }
            }

            if channel_full_count > 0
                && let Some(suppressed) = super::CHANNEL_FULL_LOG.permit()
            {
                tracing::warn!(
                    contract = %key,
                    dropped_count = channel_full_count,
                    first_client = ?first_channel_full_client,
                    suppressed_warnings = suppressed,
                    "Subscriber notification channel full: notifications dropped; \
                     invalidating cached summaries so the next update resyncs affected \
                     clients with full state (logged at most once a minute)"
                );
            }

            // Full-state resync (channel-full drops and delta errors), local
            // twin of the shared arm.
            for client in &resync_clients {
                if let Some(summary) = summaries.get_mut(client) {
                    *summary = None;
                }
            }

            if !failures.is_empty() {
                notifiers.retain(|entry| !failures.contains(&entry.client_id));
                // Prune the dead clients' summaries too, mirroring the shared
                // arm. Without this the local path leaked one summary per lost
                // subscriber until that client's `remove_client` ran (#5040
                // review): the shared arm did it, the local arm did not, while
                // the comments claimed the two mirrored each other.
                for failed_client in &failures {
                    summaries.remove(failed_client);
                }
                // Defer the map-level removal: `notifiers` and `summaries` are
                // live `&mut` borrows here. See the flag's declaration.
                local_entry_became_empty = notifiers.is_empty();
                // Decrement per-client subscription counters for failed clients
                for failed_client in &failures {
                    if let Some(count) = self.client_subscription_counts.get_mut(failed_client) {
                        *count = count.saturating_sub(1);
                        if *count == 0 {
                            self.client_subscription_counts.remove(failed_client);
                        }
                    }
                }
            }
        } else {
            // #4681, re-scoped by #5040: mirror the shared-storage branch's
            // absent-vs-empty split (see the rationale there). Reached when the
            // entry is absent (no local subscriber — the ordinary case, and not
            // a drop) OR present-but-empty (a subscriber was lost, already
            // reported per-client at DEBUG above). The emptied entry and its
            // summaries sibling are removed together — the fan-out arm above
            // indexes `subscriber_summaries` on the strength of
            // `update_notifications` having an entry, so the two must stay
            // paired.
            let lost_subscriber_entry = self
                .update_notifications
                .get(&instance_id)
                .is_some_and(|notifiers| notifiers.is_empty());
            if lost_subscriber_entry {
                // Captured BEFORE the removal, matching the shared arm — both
                // branches must report the same thing under the same field name
                // (the count at the moment of observation, INCLUDING the entry
                // being dropped).
                let registered_contracts = self.update_notifications.len();
                self.update_notifications.remove(&instance_id);
                self.subscriber_summaries.remove(&instance_id);
                tracing::warn!(
                    %instance_id,
                    registered_contracts,
                    "send_update_notification: no subscriber snapshot for contract \
                     (local storage); update notification not delivered"
                );
            } else {
                if let Some(op_manager) = self.op_manager.as_ref() {
                    op_manager.ring.record_notification_no_local_subscriber();
                }
                tracing::debug!(
                    %instance_id,
                    registered_contracts = self.update_notifications.len(),
                    "send_update_notification: no local subscriber for contract \
                     (local storage); nothing to deliver locally"
                );
            }
        }

        // Deferred local-arm cleanup (see the flag's declaration): drop the
        // entry AS it empties, so no later update finds a stale empty vec to
        // warn about. This is the local counterpart of the shared arm's
        // in-place removal; without it the local path relied entirely on the
        // check-site backstop and warned once more than the shared path for the
        // identical sequence (#5040 review). Both maps go together — the local
        // fan-out arm indexes `subscriber_summaries` on the strength of
        // `update_notifications` having an entry.
        if local_entry_became_empty {
            self.update_notifications.remove(&instance_id);
            self.subscriber_summaries.remove(&instance_id);
        }
        Ok(())
    }
}

/// Lazily construct and share a single full-state [`HostNotification`] across
/// all full-state recipients of one fan-out.
fn shared_full_message(
    slot: &mut Option<Arc<crate::client_events::SharedNotification>>,
    key: ContractKey,
    new_state: &WrappedState,
) -> crate::client_events::HostNotification {
    let arc = slot.get_or_insert_with(|| {
        let full_state = State::from(new_state.as_ref()).into_owned();
        crate::client_events::SharedNotification::new(Ok(ContractResponse::UpdateNotification {
            key,
            update: UpdateData::State(full_state),
        }
        .into()))
    });
    crate::client_events::HostNotification::from_shared(Arc::clone(arc))
}

/// Applicable fan-out warning threshold for `notifiers`:
/// [`super::HOSTED_FANOUT_WARNING_THRESHOLD`] when any hosted subscriber is
/// present, [`super::FANOUT_WARNING_THRESHOLD`] otherwise.
pub(in crate::contract::executor) fn fanout_warning_threshold(
    notifiers: &[super::SubscriberEntry],
) -> usize {
    if notifiers.iter().any(|e| e.user.is_some()) {
        super::HOSTED_FANOUT_WARNING_THRESHOLD
    } else {
        super::FANOUT_WARNING_THRESHOLD
    }
}

/// Rate-limited warning when notification fan-out exceeds [`fanout_warning_threshold`].
fn maybe_warn_high_fanout(key: &ContractKey, notifiers: &[super::SubscriberEntry]) {
    if notifiers.len() <= super::FANOUT_WARNING_THRESHOLD {
        return;
    }
    let threshold = fanout_warning_threshold(notifiers);
    if notifiers.len() > threshold {
        if let Some(suppressed) = super::HIGH_FANOUT_LOG.permit() {
            tracing::warn!(
                contract = %key,
                subscriber_count = notifiers.len(),
                threshold,
                suppressed,
                "High subscriber count for notification fan-out (logged at most once a minute)"
            );
        }
    }
}

/// Source-scrape pins for the full-state version-gate invariant
/// (HQk7 fork investigation).
///
/// Production observed a fork-oscillation storm where a contract's stored
/// state flip-flopped between two divergent full states (2180 ↔ 1952 bytes)
/// on every resync apply. The investigation verified that the CORE side is
/// correct: every full-state install over EXISTING state routes through the
/// contract's own `update_state` (via `attempt_state_update`), so a contract
/// WITH a version gate keeps its higher-version state — the observed flips
/// were the contract itself accepting both forks (its `update_state` predates
/// the version gate). These pins keep that invariant true: a future refactor
/// must not add a blind `state_store` write for the resync/upsert path that
/// would bypass a well-behaved contract's version acceptance.
#[cfg(test)]
mod full_state_version_gate_pins {
    /// Slice `bridged_upsert_contract_state_inner`'s body (its signature to
    /// the next method's signature).
    fn upsert_body() -> &'static str {
        let src = include_str!("executor_impl.rs");
        let start = src
            .find("pub(in crate::contract::executor) async fn bridged_upsert_contract_state_inner(")
            .expect("bridged_upsert_contract_state_inner not found");
        // Bound by brace depth from the body's opening `{`, not by the next
        // method's signature: that signature also appears as a string literal
        // in this test module, which made the region run into the tests, where
        // a pin's own anchor strings could satisfy it.
        let open = start
            + src[start..]
                .find(") -> Result<UpsertResult, ExecutorError> {")
                .expect("upsert signature end not found");
        let open = open + src[open..].find('{').expect("upsert body");
        // Braces inside `//` comments and "string literals" (format strings
        // such as "{incoming_size}") are skipped, so only code braces count.
        // Raw strings, byte strings and `'{'` char literals are not handled;
        // none occur in this body. A stray one could shift the end of the
        // region, so the result is checked below: a region that ran past the
        // function (into this test module, where the pins' anchors exist as
        // string literals) or stopped early fails loudly instead of letting
        // the pins pass vacuously.
        let check = |region: &'static str| -> &'static str {
            for forbidden in [
                "#[cfg(test)]",
                "#[test]",
                "mod full_state_version_gate_pins",
            ] {
                assert!(
                    !region.contains(forbidden),
                    "upsert_body region ran past the function (contains `{forbidden}`)"
                );
            }
            assert!(
                region.contains("recovery_performed = true;"),
                "upsert_body region ended before the function's tail"
            );
            region
        };
        let mut depth = 0i32;
        let mut chars = src[open..].char_indices().peekable();
        while let Some((i, ch)) = chars.next() {
            match ch {
                '/' if matches!(chars.peek(), Some((_, '/'))) => {
                    for (_, c) in chars.by_ref() {
                        if c == '\n' {
                            break;
                        }
                    }
                }
                '"' => {
                    while let Some((_, c)) = chars.next() {
                        match c {
                            '\\' => {
                                chars.next();
                            }
                            '"' => break,
                            _ => {}
                        }
                    }
                }
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return check(&src[start..open + i + 1]);
                    }
                }
                _ => {}
            }
        }
        panic!("unterminated upsert body");
    }

    /// `upsert_body` with `//` comment lines removed, so a pin can assert that a
    /// name does not appear in the CODE without tripping over prose that
    /// deliberately names it (the removed index writer is discussed in a comment
    /// right where it used to be called).
    ///
    /// This strips whole-line `//` comments only — not block comments, not trailing
    /// comments, not `//` inside a string literal. That narrowness is deliberate
    /// rather than an oversight: every gap in it produces a false FAILURE, never a
    /// false pass, because a real call's identifier can never sit on a line whose
    /// `trim_start()` begins with `//`. So the filter is sound in the direction that
    /// matters and does not need to become a lexer. There are no block or trailing
    /// comments in the scraped region today; if someone adds one naming a forbidden
    /// symbol, the pin fails with a confusing message, which is why the assertion
    /// text says how to word it.
    fn upsert_code_only() -> String {
        upsert_body()
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// A full state over EXISTING state must reach the contract's
    /// `update_state` (the contract's version acceptance is the ONLY version
    /// oracle core has), and the only WASM-merge bypass writing an initial
    /// state must be gated on the contract being NEW.
    #[test]
    fn full_state_over_existing_state_runs_contract_update_state() {
        let body = upsert_body();

        // The incoming full state becomes an UpdateData::State merge input…
        let updates_pos = body
            .find("vec![UpdateData::State(incoming_state.clone().into())]")
            .expect("full state must be wrapped as UpdateData::State for the WASM merge");
        // …consumed by attempt_state_update (which invokes update_state).
        let merge_pos = body
            .find(".attempt_state_update(&params, &current_state, &key, &updates)")
            .expect("bridged upsert must merge via attempt_state_update");
        assert!(
            updates_pos < merge_pos,
            "the full-state update input must feed attempt_state_update \
             (updates {updates_pos} < merge {merge_pos})"
        );

        // The direct initial-state store must be inside the is_new_contract
        // branch: the gate check must precede the single `.store(` call.
        let is_new_pos = body
            .find("if is_new_contract {")
            .expect("is_new_contract gate not found");
        let store_pos = body
            .find(".store(key, state_to_store, params.clone())")
            .expect("initial-state store call not found");
        assert!(
            is_new_pos < store_pos,
            "the direct state_store write must be gated on is_new_contract \
             (gate {is_new_pos} < store {store_pos}) — a blind store for an \
             existing contract would bypass the contract's version gate \
             (the HQk7 fork-oscillation failure class)"
        );
        assert_eq!(
            body.matches(".store(key,").count(),
            1,
            "exactly one direct state_store.store call is allowed in the \
             upsert path (the is_new_contract initial install)"
        );
    }

    /// The "code already stored" branch must route through `store_contract`,
    /// the store's one guarded ingress, and must not write the durable
    /// instance→code index by any other means.
    ///
    /// This branch is the COMMON path, not an edge case: any contract reusing an
    /// already-stored binary lands here, which is every River room after the
    /// first. It used to call `ContractStore::ensure_key_indexed`, which wrote
    /// that durable row from a bare `&ContractKey` — no code, no parameters — so
    /// it could verify neither the identity it was filing nor that the blob it
    /// pointed at existed. Both gaps were found the same day
    /// (`verify_contract_identity` for the first, #5280 for the second), which is
    /// what makes this structural rather than two coincidences.
    ///
    /// Reverting the call site alone no longer compiles, since
    /// `ContractStoreBridge` has no index-writing method any more — this pin
    /// covers the case where someone restores the trait method too.
    #[test]
    fn already_stored_branch_routes_through_the_guarded_store_ingress() {
        let body = upsert_code_only();

        assert!(
            !body.contains("ensure_key_indexed"),
            "the upsert path must not write the instance→code index directly; \
             route through store_contract, which verifies the key against the \
             code and parameters first (see ContractStore::verify_contract_identity). \
             If you are seeing this because you MENTIONED the old helper in prose \
             rather than called it: use a `//` line — only whole-line `//` comments \
             are stripped, so block comments and string literals still match."
        );

        // Slice the branch's OWN region — anchor to its `else if`, and stop at the
        // `} else {` that closes it. Searching from the anchor to the end of the
        // function would only prove "a store_contract call exists somewhere at or
        // after this branch", which an unconditional call hoisted out of the
        // branch satisfies just as well. That is not the property being pinned.
        const ANCHOR: &str = "} else if let Some(ref contract_code) = code {";
        let branch_start = body
            .find(ANCHOR)
            .expect("the 'code already stored' branch is not where this pin expects it");
        let after_anchor = branch_start + ANCHOR.len();
        let branch_end = body[after_anchor..]
            .find("} else {")
            .map(|offset| after_anchor + offset)
            .expect("the already-stored branch must be closed by an else arm");
        let branch = &body[branch_start..branch_end];

        assert!(
            branch.contains(".store_contract(contract_code.clone())"),
            "the already-stored branch must index the new instance by calling \
             store_contract INSIDE the branch — its fast paths do exactly that \
             work once the identity is verified"
        );
        // Both `store_contract` calls in this body are legitimate: the new-code
        // branch and this one. A third needs thought, and a call hoisted out of
        // the branch would push this to three.
        assert_eq!(
            body.matches(".store_contract(").count(),
            2,
            "expected exactly two store_contract calls in the upsert path: the \
             new-code branch and the already-stored branch"
        );
    }

    /// The corrupted-state recovery path (the ONE branch that replaces
    /// existing state without a successful WASM merge) must stay gated on the
    /// LOCAL state failing `validate_state` (#3109). Without that gate, a
    /// merge rejection of a stale incoming full state would "recover" by
    /// installing it — exactly the lower-version-overwrites-higher bypass
    /// this module pins against.
    #[test]
    fn corrupted_state_recovery_requires_invalid_local_state() {
        let code = upsert_code_only();

        // Statement-position anchors. Only a trusted stored state may skip
        // judging the LOCAL state; every other state goes through the
        // local-only classifier.
        let classify_pos = code
            .find("let verdict = if trusted_stored {")
            .filter(|&p| {
                let next: String = code[p..]
                    .split_whitespace()
                    .take(11)
                    .collect::<Vec<_>>()
                    .join(" ");
                next.starts_with(
                    "let verdict = if trusted_stored { LocalVerdict::Valid } else { self.classify_local_for_recovery(",
                )
            })
            .expect("recovery must judge the LOCAL state via the local-only classifier (#3109), skipping it only for a trusted stored state");
        let indeterminate_pos = code
            .find("if verdict == LocalVerdict::Unknown {\n")
            .expect("recovery must keep the stored state when the verdict is Unknown");
        let keep_local_pos = code
            .find("if local_valid {\n")
            .expect("recovery must return the merge error when local state is valid");
        let recovery_pos = code
            .find("recovery_performed = true;\n")
            .expect("corrupted-state recovery marker not found");
        assert!(
            classify_pos < indeterminate_pos
                && indeterminate_pos < keep_local_pos
                && keep_local_pos < recovery_pos,
            "recovery ordering must be: classify local ({classify_pos}) < \
             keep-local-when-Unknown ({indeterminate_pos}) < \
             keep-local-when-valid ({keep_local_pos}) < recovery ({recovery_pos}) \
             - recovery may only replace state with a definite Invalid verdict"
        );
        // The Unknown guard must return the merge error before any recovery.
        let guard = &code[indeterminate_pos..keep_local_pos];
        assert!(
            guard.contains("return Err(merge_err);"),
            "the Unknown guard must return the merge error"
        );
        assert!(
            !code.contains(".validate_state("),
            "recovery must not call validate_state directly"
        );
    }
}

/// Source-scrape pins for the conformance capture hook (RFC #5320).
///
/// Capture sits on the merge path, which is the hottest path a contract touches.
/// Two properties keep it safe to run on a live node, and neither is visible from
/// the capture module's own tests, because both are facts about the CALL SITE:
///
/// 1. it observes where the transition actually is, inside `attempt_state_update`;
/// 2. it never blocks the executor.
///
/// A refactor that "tidied" the `observe` call into an `await`, or moved it to a
/// path that cannot see the base state, would leave every capture-module test green
/// while making the node liable to stall behind a diagnostic writer. That is the
/// #4145 / #4466 shape, and `.claude/rules/channel-safety.md` exists because it has
/// happened repeatedly.
#[cfg(test)]
mod conformance_capture_pins {
    /// Slice `attempt_state_update`'s body, from its signature to the next
    /// function's. A missing anchor panics rather than silently widening the region
    /// to the rest of the file, which is how a source pin quietly stops testing
    /// anything (see the `include_str!` note in
    /// `.claude/rules/bug-prevention-patterns.md`). An anchor that no longer
    /// matches the production signature still matches its own string literal
    /// below, so the region must also end before the first test module.
    fn attempt_state_update_body() -> &'static str {
        let src = include_str!("executor_impl.rs");
        let tests_start = src
            .find("\n#[cfg(test)]\nmod ")
            .expect("executor_impl.rs has no test module");
        let start = src
            .find("    pub(super) async fn attempt_state_update(")
            .expect("attempt_state_update not found");
        let after = &src[start..];
        let end = after
            .find("    pub(in crate::contract::executor) async fn maybe_probe_idempotency(")
            .expect("maybe_probe_idempotency no longer follows attempt_state_update");
        assert!(
            start + end < tests_start,
            "the attempt_state_update region runs into the test module, so an \
             anchor matched a pin's string literal instead of the production \
             signature"
        );
        &after[..end]
    }

    /// Capture must read the transition from the merge path itself. Recording it
    /// anywhere else means recording something other than what the contract did.
    #[test]
    fn capture_observes_from_the_merge_path() {
        let body = attempt_state_update_body();
        assert!(
            body.contains("capture.observe_with("),
            "conformance capture is no longer invoked from attempt_state_update, so \
             captured corpora would no longer reflect the merges the node performs"
        );

        // Bound the field check to the `Observation` literal itself.
        //
        // Searching the whole function body was vacuous for `incoming_state`: the
        // name also appears in the `let (incoming_state, delta) = ...` binding that
        // computes it, so deleting the FIELD left the assertion green while the
        // bundle silently lost half the transition. This is the failure mode
        // `AGENTS.md` warns about for source-scrape pins, and it is why the region
        // has to be bounded to the thing being pinned rather than to its file.
        let literal = body
            .split_once("Observation {")
            .expect("the capture hook no longer constructs an Observation literal")
            .1;
        let literal = literal
            .split_once("});")
            .expect("could not find the end of the Observation literal")
            .0;

        // `related,` included deliberately: without it, a refactor that drops the
        // field or hardcodes an empty vec reverts related-contract capture entirely
        // while every pin stays green — the same failure this pin's own history
        // records for `incoming_state`.
        for field in [
            "base_state:",
            "result_state:",
            "incoming_state,",
            "delta,",
            "related,",
        ] {
            assert!(
                literal.contains(field),
                "capture no longer records `{field}` from the merge path; a replay \
                 bundle missing part of the transition cannot reproduce it"
            );
        }
    }

    /// Nothing may be copied before the byte budget is checked.
    ///
    /// The sampler side of this is already pinned: `observe_with` provably does not
    /// invoke its builder once the queue or byte budget is exhausted
    /// (`a_full_queue_skips_building_the_observation_entirely`). What that test cannot
    /// see is the CALL SITE. An earlier version of this hook computed the incoming
    /// state, delta and related payloads BEFORE calling `observe_with`, so the copies
    /// happened unconditionally whenever capture was enabled — queue full or not —
    /// while the comment above them claimed the opposite. Moving them back would
    /// restore that bug with every existing test green, including both pins in this
    /// module, because the `Observation` literal would be unchanged and the hook would
    /// still not await.
    ///
    /// Related state is the reason this matters more since related-contract capture:
    /// it can carry another contract's entire state, so the drop path would pay the
    /// largest copy of the three, on the merge path, under exactly the load that
    /// causes drops.
    #[test]
    fn nothing_is_copied_before_the_budget_check() {
        let body = attempt_state_update_body();
        let hook_start = body
            .find("if let Some(capture) =")
            .expect("capture hook not found in attempt_state_update");
        let hook = &body[hook_start..];
        let (before_budget, inside_closure) = hook
            .split_once("capture.observe_with(")
            .expect("the capture hook no longer routes through observe_with");

        for alloc in [".to_vec()", ".to_owned()", ".clone()"] {
            assert!(
                !before_budget.contains(alloc),
                "the capture hook calls `{alloc}` before `observe_with`, so the copy \
                 happens whether or not a queue slot and byte budget are secured. \
                 Measure lengths from the slices already held, and do every \
                 allocation inside the `observe_with` closure, which runs only after \
                 the budget check"
            );
        }

        // Guard against passing vacuously: if the copies were deleted outright rather
        // than moved, the loop above would also be satisfied. Both spellings count,
        // so a refactor from one to the other does not fail here claiming the copies
        // are gone — which is what the first version of this guard did.
        assert!(
            inside_closure.contains(".to_vec()") || inside_closure.contains(".to_owned()"),
            "no copies remain inside the `observe_with` closure, so this pin would \
             pass for a hook that records nothing at all"
        );
    }

    /// The executor must never wait on capture. A slow or stuck writer would
    /// otherwise stall contract synchronization, which is the one thing this path
    /// is required never to do.
    #[test]
    fn capture_never_awaits_on_the_merge_path() {
        let body = attempt_state_update_body();
        let hook_start = body
            .find("if let Some(capture) =")
            .expect("capture hook not found in attempt_state_update");
        let rest = &body[hook_start..];
        let hook_end = rest
            .find("\n        }")
            .expect("capture hook block not delimited as expected");
        let hook = &rest[..hook_end];
        assert!(
            !hook.contains(".await"),
            "the conformance capture hook awaits on the merge path. It must not: a \
             slow or stuck writer would then stall contract synchronization. Use \
             `try_send` and drop on full, per .claude/rules/channel-safety.md"
        );
    }
}

/// Source-scrape pin for the contract-exec WASM counters' PRODUCTION liveness.
///
/// The failure this guards against already happened once, and is the whole
/// reason this instrumentation exists: a counter sat on exactly the right line
/// for a year and was a no-op in the field, because the only sink it wrote to
/// (`topology_registry`) keys on a thread-local that `SimNetwork` sets and a
/// production node never does. The simulation asserted the invariant held, the
/// field suggested it did not, and the counter that would have adjudicated was
/// switched off precisely where it mattered.
///
/// Two sinks now share the site. A runtime test cannot cover both — the unit
/// fixtures have no bound listener, so `get_own_addr()` returns `None` and the
/// simulation sink never fires there — so the ordering invariant is pinned from
/// source instead: the PRODUCTION record must not be nested inside the
/// `get_own_addr()` guard, which is exactly the shape that would re-create the
/// original bug.
#[cfg(test)]
mod contract_exec_counter_pins {
    /// Slice `bridged_summarize_contract_state`'s CODE (its signature to the
    /// next method's signature), with comment lines removed.
    ///
    /// Both bounds matter. The slice stops a needle matching a later occurrence
    /// elsewhere in the file — including this test module's own assertion
    /// strings, which `include_str!` also pulls in. Dropping comment lines stops
    /// a needle matching the PROSE that describes the code: the first draft of
    /// `summarize_wasm_call_records_both_sinks` failed because `get_own_addr()`
    /// appears in the block comment above the call as well as in the call, and
    /// the comment came first. A pin that matches its own explanation is not
    /// pinning anything.
    fn summarize_body() -> String {
        // Cut the test modules off FIRST. Both bounds below are searched for as
        // literal signatures, and both literals also occur in this helper's own
        // source, which `include_str!` pulls in. Without this truncation a
        // rename of the delta method would not panic: `find` would fall through
        // to the copy of the string on the line just below, silently widening
        // the region from ~135 lines to everything up to this module — which is
        // the "expect that can never fire" shape the module doc claims to have
        // closed, and which `contract_ops.rs::production_source` avoids the
        // same way.
        let full = include_str!("executor_impl.rs");
        let cutoff = full
            .find("\n#[cfg(test)]\nmod ")
            .expect("executor_impl.rs must have a top-level #[cfg(test)] mod section");
        let src = &full[..cutoff];
        let start = src
            .find("pub(in crate::contract::executor) async fn bridged_summarize_contract_state(")
            .expect("bridged_summarize_contract_state not found");
        let after = &src[start..];
        let end = after
            .find("pub(in crate::contract::executor) async fn bridged_get_contract_state_delta(")
            .expect("next method after bridged_summarize_contract_state not found");
        after[..end]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn summarize_wasm_call_records_both_sinks() {
        let body = summarize_body();

        let production_pos = body
            .find(".record_summarize_wasm_call();")
            .expect("the production ContractExecMetrics counter must be recorded here");
        let own_addr_pos = body
            .find("if let Some(own_addr) = op_manager.ring.connection_manager.get_own_addr()")
            .expect("the simulation sink's own-address guard must still be here");
        let sim_pos = body
            .find("topology_registry::record_summarize_wasm_call(own_addr)")
            .expect("the simulation topology_registry sink must still be recorded here");

        assert!(
            production_pos < own_addr_pos,
            "the PRODUCTION counter ({production_pos}) must be recorded BEFORE the \
             get_own_addr() lookup ({own_addr_pos}), i.e. outside its `if let Some` \
             guard. Nesting it inside would make the production counter conditional \
             on a lookup that returns None on a node with no bound listener, \
             recreating the sim-only-counter bug this instrumentation exists to fix."
        );
        assert!(
            own_addr_pos < sim_pos,
            "the simulation sink ({sim_pos}) still takes its peer address from the \
             get_own_addr() guard ({own_addr_pos})"
        );
    }

    /// The counter must sit on the WASM SLOW path: after both cache-hit early
    /// returns, and immediately before the `summarize_state` call it describes.
    /// A counter that drifted above the cache checks would count cache hits as
    /// WASM work — the exact conflation the handler-entry span already makes,
    /// and the reason its numbers could not be acted on.
    #[test]
    fn summarize_wasm_counter_sits_after_both_cache_hit_returns() {
        let body = summarize_body();

        let fast_hit_pos = body
            .find(".record_summarize_fast_hit();")
            .expect("fast-path cache-hit counter not found");
        let reload_hit_pos = body
            .find(".record_summarize_reload_hit();")
            .expect("reload-path cache-hit counter not found");
        let wasm_pos = body
            .find(".record_summarize_wasm_call();")
            .expect("WASM-call counter not found");
        let summarize_state_pos = body
            .find(".summarize_state(&key, &params, &state)")
            .expect("the WASM summarize_state call not found");

        assert!(
            fast_hit_pos < reload_hit_pos && reload_hit_pos < wasm_pos,
            "counter order must follow the path order: fast hit ({fast_hit_pos}) < \
             reload hit ({reload_hit_pos}) < WASM call ({wasm_pos})"
        );
        assert!(
            wasm_pos < summarize_state_pos,
            "the WASM counter ({wasm_pos}) must be recorded at the decision, \
             immediately before the summarize_state call it describes \
             ({summarize_state_pos})"
        );
    }

    /// Production source with the test modules cut off, so no needle below can
    /// match this module's own assertion strings via `include_str!`.
    fn production_source() -> String {
        let src = include_str!("executor_impl.rs");
        let cutoff = src
            .find("\n#[cfg(test)]\nmod ")
            .expect("executor_impl.rs must have a top-level #[cfg(test)] mod section");
        src[..cutoff]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Pin: BOTH client-notification fan-out arms must count their uncached
    /// delta.
    ///
    /// The fan-out has two mutually exclusive arms — one for the shared
    /// notification/summary maps, one for the `else` — and each runs its own
    /// WASM `get_state_delta`. Only one of them is reachable from any single
    /// test fixture, so the behavioral test
    /// `client_notification_fanout_delta_counts_as_uncached` covers exactly one
    /// and leaves the other free to lose its counter with CI still green.
    ///
    /// That is precisely the failure this whole module exists to remove: a
    /// counter that is a no-op on the path that actually matters, with a
    /// passing test standing over it. Counting the sites from source covers
    /// both arms without needing a fixture that can reach each one.
    #[test]
    fn both_fanout_delta_arms_count_an_uncached_delta() {
        let src = production_source();
        let norm = src.split_whitespace().collect::<Vec<_>>().join(" ");

        let recorders = norm.matches("m.record_delta_wasm_uncached();").count();
        assert_eq!(
            recorders, 2,
            "expected exactly 2 uncached-delta recorders (one per fan-out arm), \
             found {recorders} — a new arm needs its own recorder, and a removed \
             one means an arm now runs WASM uncounted"
        );

        // Each recorder must be the thing immediately before a `get_state_delta`
        // call, not merely present somewhere in the file. Anchored on the call's
        // API surface rather than on local variable names, which drift.
        for (i, tail) in norm
            .match_indices("m.record_delta_wasm_uncached();")
            .map(|(pos, _)| &norm[pos..])
            .enumerate()
        {
            let next_delta = tail.find(".get_state_delta(").unwrap_or_else(|| {
                panic!("recorder {i} is not followed by a get_state_delta call")
            });
            let next_recorder = tail[1..]
                .find("m.record_delta_wasm_uncached();")
                .map(|p| p + 1)
                .unwrap_or(usize::MAX);
            assert!(
                next_delta < next_recorder,
                "recorder {i} must bind to its OWN get_state_delta call — another \
                 recorder ({next_recorder}) intervenes before the next call \
                 ({next_delta}), so one arm is counting the other arm's work"
            );
        }
    }
}
