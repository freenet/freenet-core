#![forbid(unsafe_code)]
//! Concrete contract operations for `Executor<Runtime>`.
//!
//! These are the local-mode PUT/UPDATE/GET/verify/reclaim implementations
//! the request dispatcher and the `ContractExecutor` trait impl delegate
//! into, plus the network-aware related-contract validation helper. The
//! generic, runtime-agnostic `bridged_*` methods live in `executor_impl.rs`;
//! this module holds the `Runtime`-specialized logic.

use super::*;

impl Executor<Runtime> {
    pub(super) async fn perform_contract_put(
        &mut self,
        contract: ContractContainer,
        state: WrappedState,
        related_contracts: RelatedContracts<'_>,
    ) -> Response {
        let key = contract.key();
        let params = contract.params();

        if self.has_local_contract(key.id()).await {
            // The container's key and params drive the merge and the commit below,
            // so verify they belong together first. `store_contract` is the store's
            // guarded ingress: it refuses a key not derived from the container's code
            // and params, and for already-stored code it only re-indexes the instance.
            self.runtime
                .contract_store
                .store_contract(contract.clone())
                .map_err(ExecutorError::other)?;
            // Now verified, persist the container's params. The merge below commits
            // through `state_store.update`, which writes state only, so without this
            // a re-PUT could not repair a params row that `verified_stored_params`
            // refuses.
            match self.state_store.ensure_params(key, params.clone()).await {
                // Charge the parameters just written (a held contract with a
                // missing params row) to the disk accounting. Idempotent.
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

            // Contract already exists — merge states locally and broadcast async.
            //
            // We intentionally do NOT delegate to perform_contract_update here because
            // its network mode path uses op_request() which blocks waiting for the
            // network operation to complete (120s timeout). For client-initiated puts
            // (e.g. fdev publish), the client needs a timely response. The network
            // broadcast is fire-and-forget — if it fails, subscribers will still get
            // the update via their next sync.
            //
            // NOTE: This simplified path does not handle contracts that require related
            // contracts for update_state or validate_state. If update_state returns
            // MissingRelated (new_state=None with non-empty related), it is treated as
            // "no change". This is acceptable because no current contracts use related
            // contracts (see issue #2870 for completing that mechanism).
            let current_state = self
                .state_store
                .get(&key)
                .await
                .map_err(ExecutorError::other)?
                .clone();

            let update = UpdateData::State(state.into());
            let update_result = self
                .runtime
                .update_state(&key, &params, &current_state, &[update])
                .map_err(|err| ExecutorError::execution(err, Some(InnerOpError::Upsert(key))))?;

            // If update_state produced no new state, or the merged state is identical
            // to current, return early with the current summary (no work to persist).
            let new_state = match update_result.new_state {
                Some(s) if s.as_ref() != current_state.as_ref() => {
                    WrappedState::new(s.into_bytes())
                }
                _ => {
                    // Uncached WASM `summarize_state`: this PUT/UPSERT response
                    // site has no summary cache in front of it, so it is counted
                    // on the `uncached` arm — keeping the cached path's
                    // hit/miss partition exact while the WASM TOTAL stays
                    // honest. See `ring::contract_exec_metrics`.
                    if let Some(m) = self.contract_exec_metrics() {
                        m.record_summarize_wasm_uncached();
                    }
                    let summary = self
                        .runtime
                        .summarize_state(&key, &params, &current_state)
                        .map_err(|e| ExecutorError::execution(e, None))?;
                    return Ok(ContractResponse::UpdateResponse { key, summary }.into());
                }
            };

            // Validate before persisting (fetch related contracts from network if needed).
            // This is an existing-contract merge, not a fresh store — we don't
            // have a `ContractContainer` in hand, so fall back to the
            // fetch-from-store path (`None`).
            let validate_result = self
                .fetch_related_for_validation_network(
                    &key,
                    &params,
                    &new_state,
                    &related_contracts,
                    None,
                    // Re-PUT into an existing contract returns an UpdateResponse
                    // (this branch), so classify a validation failure as Update.
                    ValidationOpKind::Update,
                )
                .await?;
            if validate_result != ValidateResult::Valid {
                return Err(Self::validation_error_put(key, validate_result));
            }

            // Commit locally
            let written_bytes = new_state.as_ref().len();
            // Disk-budget admission gate (#4683): a re-PUT into an ALREADY-hosted
            // contract is a CRDT merge — a mutation of an already-counted
            // footprint, not a new admission. Use the GROWTH-ONLY check so a
            // shrinking/holding merge (`delta <= 0`) always admits even over
            // budget (rejecting would stall convergence without freeing bytes);
            // only genuine growth is bounded. Nothing has landed → no rollback.
            if let Some(op_manager) = &self.op_manager {
                if let Err(over) = op_manager.ring.admit_state_update(&key, written_bytes) {
                    tracing::warn!(
                        contract = %key,
                        %over,
                        "Rejecting re-PUT: disk budget exceeded (growth over budget)"
                    );
                    return Err(ExecutorError::request(StdContractError::Put {
                        key,
                        cause: over.to_string().into(),
                    }));
                }
            }
            self.state_store
                .update(&key, new_state.clone())
                .await
                .map_err(ExecutorError::other)?;
            // State-write chokepoint (re-PUT): delegate to
            // `Ring::commit_state_write` for bump + refresh + report. See
            // its rustdoc and `RuntimePool::remove_contract` for the
            // EvictContract re-host race this closes.
            if let Some(op_manager) = &self.op_manager {
                op_manager.ring.commit_state_write(&key, written_bytes);
            }

            // Full post-store fan-out (telemetry + WS clients + subscribed
            // delegates + network). Before #5481 this site hand-inlined two of
            // the four legs and silently dropped the other two; see
            // `Executor::finalize_state_commit`.
            self.finalize_state_commit(&key, &params, &new_state, true)
                .await;

            // Uncached WASM `summarize_state` (PUT response summary).
            if let Some(m) = self.contract_exec_metrics() {
                m.record_summarize_wasm_uncached();
            }
            let summary = self
                .runtime
                .summarize_state(&key, &params, &new_state)
                .map_err(|e| ExecutorError::execution(e, None))?;
            return Ok(ContractResponse::UpdateResponse { key, summary }.into());
        }

        self.verify_and_store_contract(state.clone(), contract, related_contracts)
            .await?;

        // Full post-store fan-out — see the sibling call above and
        // `Executor::finalize_state_commit`. This branch is a FRESH contract
        // install, so before #5481 it dropped the delegate leg in exactly the
        // shape the issue describes, one file over from where it was fixed.
        self.finalize_state_commit(&key, &params, &state, true)
            .await;

        Ok(ContractResponse::PutResponse { key }.into())
    }

    pub(super) async fn perform_contract_update(
        &mut self,
        key: ContractKey,
        update: UpdateData<'_>,
    ) -> Response {
        // #4978: resolve the code hash from the instance id, the same way
        // `bridged_upsert_contract_state_inner` does for the network path. Local
        // mode never hit the `code_blob_stored` gate, so this is not about
        // letting the UPDATE through — it is about what the unresolved key
        // DURABLY writes. `commit_state_update` below reaches
        // `StateStore::update` → the backend `store()`, and both backends
        // persist `key.code_hash()` into the hosting-metadata row used to
        // reconstruct the `ContractKey` on restart (`storages/redb.rs`,
        // `storages/sqlite.rs`). A placeholder hash there yields a hosting-cache
        // key whose code half is zeros. (`remove_contract` resolves the code
        // hash from the contract index, so eviction still reclaims the real
        // `.wasm`; the wrong hash in the durable row is what this prevents.)
        //
        // `unwrap_or` keeps the caller's key when nothing resolves, which does
        // NOT fully close that hole: local mode has no `code_blob_stored` gate
        // downstream, and `state_store.get_params` is instance-keyed, so a
        // contract with state and params but no contract-index row still writes
        // the placeholder. That divergence is pre-existing (`load_from_storage`
        // already logs it as a failed migration), and the load-side resolution
        // added for #4978 repairs such a row once the index does know it.
        let key = self.bridged_lookup_key(key.id()).unwrap_or(key);
        let parameters = {
            self.verified_stored_params(&key).await?.ok_or_else(|| {
                RequestError::ContractError(StdContractError::Update {
                    cause: "missing contract parameters".into(),
                    key,
                })
            })?
        };

        let current_state = self
            .state_store
            .get(&key)
            .await
            .map_err(ExecutorError::other)?;

        let updates = vec![update];

        // `Executor::contract_requests` is only invoked from `run_local_node`
        // (HTTP/WS local-only entry points). Network-mode UPDATEs from
        // clients arrive through `client_event_handling` →
        // `start_client_update` and never reach this function.
        if self.mode == OperationMode::Local {
            let new_state = self
                .get_updated_state(&parameters, current_state, key, updates)
                .await?;
            // Uncached WASM `summarize_state` (local-mode UPDATE response).
            if let Some(m) = self.contract_exec_metrics() {
                m.record_summarize_wasm_uncached();
            }
            let summary = self
                .runtime
                .summarize_state(&key, &parameters, &new_state)
                .map_err(|e| ExecutorError::execution(e, None))?;
            return Ok(ContractResponse::UpdateResponse { key, summary }.into());
        }

        Err(ExecutorError::other(anyhow::anyhow!(
            "network UPDATE must dispatch via `start_client_update` (client_events.rs); \
             `perform_contract_update` is reachable only in local mode"
        )))
    }

    /// Given a contract and a series of delta updates, it will try to perform an update
    /// to the contract state and return the new state. If it fails to update the state,
    /// it will return an error.
    ///
    /// If there are missing updates for related contracts, it will try to fetch them from the network.
    async fn get_updated_state(
        &mut self,
        parameters: &Parameters<'_>,
        current_state: WrappedState,
        key: ContractKey,
        mut updates: Vec<UpdateData<'_>>,
    ) -> Result<WrappedState, ExecutorError> {
        let new_state = {
            let start = Instant::now();
            loop {
                let state_update_res = self
                    .attempt_state_update(parameters, &current_state, &key, &updates)
                    .await?;
                let missing = match state_update_res {
                    Either::Left(new_state) => {
                        break new_state;
                    }
                    Either::Right(missing) => missing,
                };
                // some required contracts are missing
                let required_contracts = missing.len() + 1;
                for RelatedContract {
                    contract_instance_id: id,
                    mode,
                } in missing
                {
                    // Try to look up the full key; if not found, treat as missing
                    let local_state = if let Some(related_key) = self.lookup_key(&id) {
                        self.state_store.get(&related_key).await.ok()
                    } else {
                        None
                    };

                    match local_state {
                        Some(state) => {
                            // in this case we are already subscribed to and are updating this contract,
                            // we can try first with the existing value
                            updates.push(UpdateData::RelatedState {
                                related_to: id,
                                state: state.into(),
                            });
                        }
                        None => {
                            let state = match self.local_state_or_from_network(&id, false).await? {
                                Either::Left(state) => state,
                                Either::Right(GetResult {
                                    state, contract, ..
                                }) => {
                                    let Some(contract) = contract else {
                                        return Err(ExecutorError::request(
                                            RequestError::ContractError(StdContractError::Get {
                                                key,
                                                cause: "Missing contract".into(),
                                            }),
                                        ));
                                    };
                                    // DELIBERATELY NO FAN-OUT HERE, and the
                                    // reason is NOT "the GET path already
                                    // announced it".
                                    //
                                    // The load-bearing fact is narrower and
                                    // more durable: `GetResult.state` is not
                                    // the network's reply. The sub-op driver
                                    // discards the terminal and rebuilds the
                                    // `GetResult` by RE-QUERYING THE LOCAL
                                    // STORE (`operations/get/op_ctx_task.rs`,
                                    // "Resolve a GetResult by re-querying the
                                    // local store"). `verify_and_store_contract`
                                    // below then raw-`store`s that value. So
                                    // this arm can only ever write back what
                                    // the store already holds: no state
                                    // transition happens here, and nothing is
                                    // owed to anyone.
                                    //
                                    // An earlier version of this comment said
                                    // the sub-op's `cache_contract_locally`
                                    // had already stored and fanned out. That
                                    // is USUALLY true and is not a safe
                                    // justification, because there are at
                                    // least four reachable ways to arrive here
                                    // with no fan-out having happened: the
                                    // `state_matches` short-circuit (a
                                    // concurrent op stored identical bytes
                                    // first), `Terminal::LocalCompletion`
                                    // (never calls it), an orphan-stream
                                    // `AlreadyClaimed` early return, and a
                                    // `PutQuery` the executor rejects. The
                                    // re-query argument covers all four; the
                                    // fan-out argument covers none of them.
                                    //
                                    // WHY THIS MATTERS TO #5549. The obvious
                                    // fix there — hand `Terminal::InlineFound`'s
                                    // network-delivered state straight to the
                                    // caller and skip the re-query round trip —
                                    // DESTROYS the invariant above without
                                    // touching this file. This arm would then
                                    // install a state the store does not hold,
                                    // silently and with no fan-out. If you are
                                    // changing how `GetResult` is sourced, this
                                    // site owes a fan-out again; see #5549.
                                    //
                                    // Two known warts, both pre-existing and
                                    // deliberately not fixed here: the re-store
                                    // re-charges the disk budget and
                                    // `StateBytesWritten` (#5553), and it is a
                                    // BLIND overwrite — between the re-query
                                    // and this `store` another operation may
                                    // have advanced the state, and this clobbers
                                    // it rather than merging.
                                    self.verify_and_store_contract(
                                        state.clone(),
                                        contract.clone(),
                                        RelatedContracts::default(),
                                    )
                                    .await?;
                                    state
                                }
                            };
                            updates.push(UpdateData::State(state.into()));
                            match mode {
                                RelatedMode::StateOnce => {}
                                RelatedMode::StateThenSubscribe => {
                                    // After storing, we should be able to look up the key
                                    if let Some(related_key) = self.lookup_key(&id) {
                                        self.subscribe(related_key).await?;
                                    }
                                }
                            }
                        }
                    }
                }
                if updates.len() + 1 /* includes the original contract being updated update */ >= required_contracts
                {
                    // try running again with all the related contracts retrieved
                    continue;
                } else if start.elapsed() > Duration::from_secs(10) {
                    /* make this timeout configurable, and anyway should be controlled globally*/
                    return Err(RequestError::Timeout.into());
                }
            }
        };

        // Validate before persisting or broadcasting (fetch related contracts from network if needed).
        // This is an UPDATE on an already-hosted contract, not a fresh store —
        // no `ContractContainer` in hand, so fall back to fetch-from-store (`None`).
        let result = self
            .fetch_related_for_validation_network(
                &key,
                parameters,
                &new_state,
                &RelatedContracts::default(),
                None,
                // Local UPDATE path — classify a validation failure as Update
                // (keeps the merge-failure backoff classification).
                ValidationOpKind::Update,
            )
            .await?;

        if result != ValidateResult::Valid {
            return Err(Self::validation_error(key, result));
        }
        if new_state.as_ref() != current_state.as_ref() {
            self.commit_state_update(&key, parameters, &new_state)
                .await?;
        }
        Ok(new_state)
    }

    async fn has_local_contract(&self, id: &ContractInstanceId) -> bool {
        let Some(full_key) = self.lookup_key(id) else {
            return false;
        };
        self.state_store.get(&full_key).await.is_ok()
    }

    /// Verify and store a contract with depth=1 related contract resolution.
    ///
    /// 1. Store the contract code in the runtime store
    /// 2. Validate state (fetching related contracts if requested, one round only)
    /// 3. If valid, persist to state_store
    pub(in crate::contract::executor) async fn verify_and_store_contract(
        &mut self,
        state: WrappedState,
        contract: ContractContainer,
        related_contracts: RelatedContracts<'_>,
    ) -> Result<(), ExecutorError> {
        let key = contract.key();
        let params = contract.params();
        let state_hash = blake3::hash(state.as_ref());

        tracing::debug!(
            contract = %key,
            state_size = state.as_ref().len(),
            state_hash = %state_hash,
            params_size = params.as_ref().len(),
            "starting contract verification and storage"
        );

        // Classify new vs already-hosted contract BEFORE mutating `contract_store`
        // or disk accounting, so failure on an already-hosted contract (for
        // example a re-store via `get_updated_state` or a transient storage
        // error) never deletes a live contract's index or `.wasm` blob.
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
        // Parameter size bound for a contract new to this node (see
        // `bridged_upsert_contract_state_inner`). Rejected before any code,
        // state or parameters are stored.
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
        let instance_already_indexed = self
            .runtime
            .contract_store
            .code_hash_from_id(key.id())
            .is_some();

        // Disk-budget admission gate for the code blob (#4683, PR 3): charge the
        // blob only if it is not already on disk (dedup — a re-PUT of existing
        // code adds nothing). Reject before storing; nothing has landed.
        //
        // Probe by CODE HASH (#4218), not by instance id via `fetch_contract`: a
        // new instance of already-stored code (same code hash, different params)
        // shares the one on-disk `.wasm` blob, so it must NOT be charged again.
        // An instance-keyed probe reported such a second instance as absent and
        // double-counted the shared blob — divergently across pool executors,
        // whose instance indexes were previously per-executor.
        let code_already_stored = self
            .runtime
            .contract_store
            .code_blob_stored(key.code_hash());
        let blob_len = contract.data().len();
        let compiled =
            crate::wasm_runtime::ContractStoreBridge::code_compiled(&self.runtime, key.code_hash());
        if !code_already_stored {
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
        }

        // Keep a cheap (Arc-backed) clone in hand so validation below can use
        // it directly instead of re-fetching from `contract_store` on a
        // module-cache miss (issue #2216: avoids the store→fetch round-trip).
        let contract_for_validation = contract.clone();

        // Store contract code in runtime store
        self.runtime
            .contract_store
            .store_contract(contract)
            .map_err(|e| {
                tracing::error!(
                    contract = %key,
                    error = %e,
                    "failed to store contract in runtime"
                );
                ExecutorError::other(e)
            })?;

        // Charge the newly-written blob to the disk tracker NOW (#4683), before
        // the state gate below, so the state gate sees the wasm just stored (no
        // per-PUT double-count overshoot) and a burst of distinct-code PUTs stays
        // bounded within a du-walk window. Rolled back by the single error
        // handler below if a new-contract PUT fails. Only when the code was
        // newly stored (deduped away above).
        let charged_wasm: Option<usize> = if !code_already_stored {
            if let Some(op_manager) = &self.op_manager {
                op_manager.ring.record_wasm_write(blob_len, compiled);
                Some(blob_len)
            } else {
                None
            }
        } else {
            None
        };
        let mut pending = super::executor_impl::PendingNewContractRollback {
            remove_contract: is_new_contract && (!code_already_stored || !instance_already_indexed),
            charged_wasm,
            init_started: false,
        };

        let written_bytes = state.as_ref().len();
        let params_size = params.size();
        let store_result: Result<(), ExecutorError> = async {
            // Validate with depth=1 related contract resolution.
            //
            // DEPTH PROTECTION: fetch_related_for_validation enforces depth=1 —
            // if validate_state returns RequestRelated(ids), we fetch those contracts
            // and retry exactly once. A second RequestRelated is rejected as an error.
            // This prevents:
            //   - Recursive depth (related contracts requesting their own related contracts)
            //   - Amplification attacks (contract requesting new contracts on every retry)
            //   - Self-reference (contract requesting its own state)
            //   - Excessive fan-out (max 10 related contracts per request)
            // See MAX_RELATED_CONTRACTS_PER_REQUEST and RELATED_FETCH_TIMEOUT constants.
            let result = self
                .fetch_related_for_validation_network(
                    &key,
                    &params,
                    &state,
                    &related_contracts,
                    Some(&contract_for_validation),
                    // Fresh PUT (verify_and_store_contract) returns a PutResponse, so a
                    // validation failure must surface as a Put variant, not Update
                    // (#4864 round-9 item 4).
                    ValidationOpKind::Put,
                )
                .await?;

            // fetch_related_for_validation resolves RequestRelated internally,
            // so only Valid or Invalid are possible here.
            if result != ValidateResult::Valid {
                return Err(ExecutorError::request(StdContractError::Put {
                    key,
                    cause: "not valid".into(),
                }));
            }

            tracing::debug!(
                contract = %key,
                state_size = state.as_ref().len(),
                "storing contract state"
            );
            // Disk-budget admission gate for the state (#4683, PR 3): reject before
            // the store. Any error in this block rolls back the contract code and
            // wasm charge below for new contracts so a rejected PUT leaves no
            // partial state on disk.
            if let Some(op_manager) = &self.op_manager {
                if let Err(over) =
                    op_manager
                        .ring
                        .admit_state_write(&key, written_bytes, params_size)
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
                // A store, not a merge: the applied-payload record no longer
                // describes the state (`crate::ring::applied_payloads`). Covers
                // both callers, the fresh install and the re-store from a fetched
                // copy. Reset before the write; clearing early only loses skips.
                op_manager.ring.applied_payloads.reset(&key);
                op_manager.broadcast_dedup_cache.remove_contract(&key);
            }
            if let Err(err) = self
                .state_store
                .store(key, state, params)
                .await
                .map_err(|e| {
                    tracing::error!(
                        contract = %key,
                        error = %e,
                        "failed to store contract state"
                    );
                    ExecutorError::other(e)
                })
            {
                if let Some(op_manager) = &self.op_manager {
                    // `StateStore::store` writes state before params, so a
                    // failure (or subsequent partial-state cleanup) may have
                    // mutated on-disk state. Invalidate the BLAKE3 cache and
                    // advance its epoch without bumping `write_gen`.
                    op_manager.ring.invalidate_state_blake3(&key);
                }
                if is_new_contract {
                    self.cleanup_partial_state_on_store_err(&key, &mut pending)
                        .await;
                }
                return Err(err);
            }
            pending.disarm();
            Ok(())
        }
        .await;

        if store_result.is_err() {
            self.rollback_pending_new_contract(&key, pending);
            return store_result;
        }
        // State-write chokepoint (verify_and_store PUT): delegate to
        // `Ring::commit_state_write` for bump + refresh + report. See
        // its rustdoc and `RuntimePool::remove_contract` for the
        // EvictContract re-host race this closes.
        if let Some(op_manager) = &self.op_manager {
            // Parameters first, so the hosting-cache refresh in
            // `commit_state_write` charges them. A re-store records the same
            // size again, which moves nothing.
            op_manager.ring.record_params_write(&key, params_size);
            op_manager.ring.commit_state_write(&key, written_bytes);
        }

        Ok(())
    }

    /// Reclaim a contract's on-disk storage after it was evicted from the
    /// hosting cache.
    ///
    /// Deletes (1) the persisted state and parameters from the `StateStore`
    /// and (2) the WASM code blob from the `ContractStore`. The contract-store
    /// removal is code-hash refcount-safe: the shared `.wasm` blob is only
    /// deleted once no other contract instance references the same code, and the
    /// compiled module leaves the module cache with it.
    ///
    /// Both steps are best-effort and independent: if one fails, the other is
    /// still attempted so a partial reclaim is achieved rather than none. The
    /// method is idempotent — both `StateStore::delete` and
    /// `ContractStore::remove_contract` tolerate already-missing entries — so a
    /// double eviction is harmless.
    ///
    /// Return value:
    ///   - `Ok(ReclaimOutcome::Full)` — both halves are absent at end (either
    ///     both deleted in this call, or one was already missing and the other
    ///     was deleted, or both were already missing).
    ///   - `Ok(ReclaimOutcome::Partial)` — exactly one half failed with a real
    ///     error while the other succeeded. The caller MUST retain the
    ///     pending-reclamation entry so a future sweep retries the remaining
    ///     work. Closes the disk-leak edge case where a transient DB/FS
    ///     error in one half leaves the other half permanently leaked. See
    ///     PR #4212 review round 8.
    ///   - `Err` — BOTH halves failed; surfaced so the caller can log/retry.
    ///
    /// This is the inherent implementation; the `ContractExecutor::remove_contract`
    /// trait method delegates to it and translates the outcome into
    /// pending-reclamation management.
    pub(super) async fn reclaim_contract_storage(
        &mut self,
        key: &ContractKey,
    ) -> Result<ReclaimOutcome, ExecutorError> {
        let state_result = match self.state_store.delete(key).await {
            Ok(()) => {
                self.recovery_guard
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(key);
                // Disk-usage accounting (#4683): drop this contract's state
                // contribution from the aggregate on-disk total. Observational
                // only in this PR. No-op until the tracker is seeded.
                if let Some(op_manager) = &self.op_manager {
                    op_manager.ring.record_state_removed(key);
                    // The state is gone: no recorded payload describes what a
                    // later install will hold (`crate::ring::applied_payloads`).
                    op_manager.ring.applied_payloads.reset(key);
                    op_manager.broadcast_dedup_cache.remove_contract(key);
                }
                Ok(())
            }
            Err(e) => {
                tracing::warn!(
                    contract = %key,
                    error = %e,
                    "failed to delete persisted state while reclaiming evicted contract"
                );
                Err(())
            }
        };
        let code_result = match self.runtime.remove_evicted_contract(key) {
            Ok(()) => Ok(()),
            Err(e) => {
                tracing::warn!(
                    contract = %key,
                    error = %e,
                    "failed to delete WASM code while reclaiming evicted contract"
                );
                Err(())
            }
        };

        let state_ok = state_result.is_ok();
        let code_ok = code_result.is_ok();
        if !state_ok && !code_ok {
            return Err(ExecutorError::other(anyhow::anyhow!(
                "failed to reclaim any on-disk storage for contract {key}"
            )));
        }

        let outcome = if state_ok && code_ok {
            ReclaimOutcome::Full
        } else {
            ReclaimOutcome::Partial
        };
        tracing::info!(
            contract = %key,
            state_deleted = state_ok,
            code_deleted = code_ok,
            ?outcome,
            "reclaimed on-disk storage for evicted contract"
        );
        Ok(outcome)
    }
}

/// Outcome of [`Executor::reclaim_contract_storage`].
///
/// The split exists so the caller (`RuntimePool::remove_contract`) can decide
/// whether to clear the pending-reclamation entry (on `Full`) or leave it for
/// a future retry (on `Partial`). See PR #4212 review round 8.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReclaimOutcome {
    /// Both state and code are absent at end of the reclaim call.
    Full,
    /// Exactly one half failed with a real error; the other succeeded (or was
    /// already absent). The pending-reclamation entry should be retained so a
    /// future sweep retries the remaining work.
    Partial,
}

impl Executor<Runtime> {
    /// Network-aware variant retained for the PUT path.
    ///
    /// The base `fetch_related_for_validation` on the bridged impl now also
    /// escalates to network GET via `op_manager` when the local state_store
    /// lookup misses, so the two implementations are functionally equivalent
    /// for `Executor<Runtime>`. This variant is kept because it exposes the
    /// `local_state_or_from_network` helper directly and several PUT call
    /// sites already wire through it; collapsing the two would touch more
    /// surface area than the bug fix needs.
    ///
    /// `already_fetched_contract`: when the caller already holds the
    /// `ContractContainer` being validated (e.g. `verify_and_store_contract`,
    /// which just handed it to `contract_store.store_contract`), pass it here
    /// so a module-cache miss compiles directly from it instead of re-fetching
    /// the same bytes from `contract_store` (issue #2216). `None` for callers
    /// that don't have it in hand — behaves exactly as before.
    async fn fetch_related_for_validation_network(
        &mut self,
        key: &ContractKey,
        params: &Parameters<'_>,
        state: &WrappedState,
        initial_related: &RelatedContracts<'_>,
        already_fetched_contract: Option<&ContractContainer>,
        // #4864 round-9 item 4: which op this validation is running for, so a
        // validate_state exec failure classifies as the RIGHT client error —
        // `Update` for the UPDATE / re-PUT callers, `Put` for the fresh-PUT
        // `verify_and_store_contract` path (PutResponse semantics).
        validation_op: ValidationOpKind,
    ) -> Result<ValidateResult, ExecutorError> {
        // #4864 round-7 (Codex P1): classify validation-phase WASM errors (route
        // through execution so a runaway/timed-out `validate_state` reaches the
        // merge-failure backoff and carries the typed timeout provenance).
        // Round-9 item 4: the op KIND is now caller-supplied (Update vs Put) rather
        // than hardcoded Upsert, so a fresh PUT's validation error surfaces as a
        // Put variant instead of masquerading as an UPDATE error.
        let result = match already_fetched_contract {
            Some(contract) => self
                .runtime
                .validate_state_with_contract(key, params, state, initial_related, contract)
                .map_err(|e| ExecutorError::execution(e, Some(validation_op.op_for(*key))))?,
            None => self
                .runtime
                .validate_state(key, params, state, initial_related)
                .map_err(|e| ExecutorError::execution(e, Some(validation_op.op_for(*key))))?,
        };

        let requested_ids = match result {
            ValidateResult::Valid | ValidateResult::Invalid => return Ok(result),
            ValidateResult::RequestRelated(ids) => ids,
        };

        // Apply the same safety checks as the base helper
        if requested_ids.is_empty() {
            return Err(ExecutorError::request(StdContractError::Put {
                key: *key,
                cause: "contract requested related contracts but provided empty list".into(),
            }));
        }
        let self_id = key.id();
        if requested_ids.iter().any(|id| id == self_id) {
            return Err(ExecutorError::request(StdContractError::Put {
                key: *key,
                cause: "contract cannot request itself as a related contract".into(),
            }));
        }
        let unique_ids: crate::util::DecisionHashSet<ContractInstanceId> =
            requested_ids.into_iter().collect();
        if unique_ids.len() > MAX_RELATED_CONTRACTS_PER_REQUEST {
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

        tracing::debug!(
            contract = %key,
            related_count = unique_ids.len(),
            "Fetching related contracts (with network fallback) for validation"
        );

        let mut related_map: HashMap<ContractInstanceId, Option<State<'static>>> =
            HashMap::with_capacity(unique_ids.len());

        // Parallel fetch — see fetch_related_for_validation for rationale
        // (freenet/freenet-core#4077). The serial loop here had the same
        // 10s/N effective per fetch problem.
        //
        // We can't reuse the `&mut self` `local_state_or_from_network`
        // helper across multiple concurrent futures, so the per-id body
        // is inlined: try the local state_store first, escalate to
        // `fetch_related_via_network` (which only borrows
        // `&Option<Arc<OpManager>>`). Reborrow as `&Self` so the
        // per-id futures share an immutable borrow; the outer
        // `&mut self` is reclaimed once `fetch_all` is awaited.
        let this: &Self = &*self;
        let fetch_all = async {
            let results: Vec<(ContractInstanceId, Result<State<'static>, ExecutorError>)> =
                futures::future::join_all(unique_ids.iter().map(|id| {
                    let id = *id;
                    async move {
                        if let Some(full_key) = this.lookup_key(&id) {
                            if let Ok(state) = this.state_store.get(&full_key).await {
                                return (id, Ok(State::from(state.as_ref().to_vec())));
                            }
                        }
                        let outcome = fetch_related_via_network(this.op_manager.as_ref(), &id)
                            .await
                            .map(|state| State::from(state.as_ref().to_vec()));
                        (id, outcome)
                    }
                }))
                .await;
            for (id, res) in results {
                related_map.insert(id, Some(res?));
            }
            Ok::<(), ExecutorError>(())
        };

        match tokio::time::timeout(RELATED_FETCH_TIMEOUT, fetch_all).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(_elapsed) => {
                return Err(ExecutorError::request(StdContractError::Put {
                    key: *key,
                    cause: "timed out fetching related contracts".into(),
                }));
            }
        }

        // Merge initial_related with newly fetched states
        let initial_owned = initial_related.clone().into_owned();
        for (id, state) in initial_owned.states() {
            if let Some(s) = state {
                related_map
                    .entry(*id)
                    .or_insert_with(|| Some(s.clone().into_owned()));
            }
        }

        // Conformance capture (#5376), LOCAL-MODE path.
        //
        // This function is reached only from `Executor::contract_requests`, and thence
        // only from `run_local_node` — `OperationMode::Local`, which never joins the
        // ring. A network peer takes the sibling implementation,
        // `fetch_related_for_validation` in `executor_impl.rs`, which carries the same
        // call. Both are instrumented; this one covers local-mode and `fdev` runs.
        //
        // The first version of this fix claimed this was "the ONLY place" that state
        // exists and patched here alone. That was wrong, and it would have changed
        // nothing for any real capture, because the live peer never executes this
        // function.
        //
        // Related state reaches the executor by two routes. One travels with the
        // transition: when `update_state` returns `RequestRelated`, the retry loop
        // pushes the resolved contracts into `updates` as `UpdateData::RelatedState`,
        // and capture reads them from there. The other is this one, and it does not:
        // `validate_state` asks separately, gets answered here, and the map dies at
        // the end of this function. Capture's observation is recorded inside
        // `attempt_state_update`, which has already run by now, so it could not see
        // this even in principle.
        //
        // Missing it left contracts whose VALIDITY depends on another contract
        // permanently unjudgeable: every replayed case dead-ends at
        // `Inconclusive::RelatedRequired`, which reads exactly like a clean result.
        // Measured on the live capture peer before this: 9 of 54 contracts reached no
        // verdict on any of 2,474 cases.
        //
        // Costs no fetch. The states were resolved for this node's own validation,
        // local-store-first, and are already in hand — this only stops them being
        // thrown away. Byte-budgeted and dropped rather than blocking, like every
        // other capture path, and reached only when a contract actually asks for
        // related state, which is rare.
        if let Some(capture) = crate::conformance::capture::global() {
            // Measured from the map before anything is copied, so a full queue costs
            // no allocation.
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
        // #4864 round-7/9: classify the second-round validation error too, with the
        // caller-supplied op kind (see the first `validate_state` match above).
        let retry_result = match already_fetched_contract {
            Some(contract) => self
                .runtime
                .validate_state_with_contract(key, params, state, &populated_related, contract)
                .map_err(|e| ExecutorError::execution(e, Some(validation_op.op_for(*key))))?,
            None => self
                .runtime
                .validate_state(key, params, state, &populated_related)
                .map_err(|e| ExecutorError::execution(e, Some(validation_op.op_for(*key))))?,
        };

        if let ValidateResult::RequestRelated(_) = &retry_result {
            return Err(ExecutorError::request(StdContractError::Put {
                key: *key,
                cause: "contract requested additional related contracts after first round (depth=1 limit exceeded)".into(),
            }));
        }

        Ok(retry_result)
    }
}

/// Source-scrape pin for the UNCACHED WASM `summarize_state` counters.
///
/// These three sites live in `impl Executor<Runtime>` — a real compiled WASM
/// runtime — so the `MockWasmRuntime` harness that covers every other arm in
/// `pool_tests::summarize_delta_cache_tests` cannot reach them, and a runtime
/// test would need the full `wasm_conformance_tests` fixture. Pinned from
/// source instead, which is the cheaper guard against the failure that actually
/// threatens them: a copy-paste slip recording `record_summarize_wasm_call`
/// here would inflate the CACHED path's miss count with work that never had a
/// cache in front of it, making a healthy cache look like it was thrashing.
#[cfg(test)]
mod uncached_summarize_counter_pins {
    /// The file's production source, with comment lines removed so a needle
    /// cannot match the prose that describes the code (the same guard as in
    /// `executor_impl::contract_exec_counter_pins`, where that trap was
    /// actually hit), and truncated before this test module so a needle cannot
    /// match its own assertion strings.
    fn production_source() -> String {
        let src = include_str!("contract_ops.rs");
        let cutoff = src
            .find("\n#[cfg(test)]\nmod ")
            .expect("contract_ops.rs must have a top-level #[cfg(test)] mod section");
        src[..cutoff]
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn every_uncached_summarize_site_is_counted_as_uncached() {
        let src = production_source();
        let norm = src.split_whitespace().collect::<Vec<_>>().join(" ");

        assert_eq!(
            norm.matches(".summarize_state(").count(),
            3,
            "expected exactly 3 WASM summarize_state sites in contract_ops; a new one \
             needs its own record_summarize_wasm_uncached() call, or the WASM total \
             silently under-reports"
        );
        assert_eq!(
            norm.matches("m.record_summarize_wasm_uncached();").count(),
            3,
            "each of the 3 uncached summarize_state sites must record the UNCACHED arm"
        );
        assert_eq!(
            norm.matches("record_summarize_wasm_call()").count(),
            0,
            "no site here may record the CACHED-path arm — these calls have no cache \
             in front of them, and counting them there would make a healthy cache \
             look like it was thrashing"
        );

        // Each recorder must PRECEDE its own call, not trail the previous one.
        let mut cursor = 0usize;
        for i in 0..3 {
            let rec = norm[cursor..]
                .find("m.record_summarize_wasm_uncached();")
                .unwrap_or_else(|| panic!("uncached recorder #{i} not found"))
                + cursor;
            let call = norm[rec..]
                .find(".summarize_state(")
                .unwrap_or_else(|| panic!("summarize_state call #{i} not found after recorder"))
                + rec;
            assert!(
                !norm[rec + 1..call].contains("m.record_summarize_wasm_uncached();"),
                "recorder #{i} is not the one guarding its own summarize_state call"
            );
            cursor = call;
        }
    }
}
