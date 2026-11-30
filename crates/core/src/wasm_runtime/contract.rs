use super::engine::{WasmEngine, WasmError};
use super::guest_mem::{ContractResultKind, contract_result_payload};
use super::native_api::CONTRACT_IO;
use super::runtime::RunningInstance;
use super::{ContractExecError, RuntimeResult};
use freenet_stdlib::memory::WasmLinearMem;
use freenet_stdlib::prelude::{
    CodeHash, ContractCode, ContractContainer, ContractError as StdContractError,
    ContractInstanceId, ContractKey, Parameters, RelatedContracts, StateDelta, StateSummary,
    UpdateData, UpdateModification, ValidateResult, WrappedState,
};

/// Maximum buffer size for streaming refill pattern.
const STREAMING_BUF_CAP: usize = 64 * 1024; // 64KB

pub(crate) trait ContractRuntimeInterface {
    /// Verify that the state is valid, given the parameters.
    fn validate_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        related: &RelatedContracts<'_>,
    ) -> RuntimeResult<ValidateResult>;

    /// Determine whether this delta is a valid update for this contract.
    fn update_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        update_data: &[UpdateData<'_>],
    ) -> RuntimeResult<UpdateModification<'static>>;

    /// Whether this contract declares, by exporting `__frnt__update_validates`
    /// with type `() -> i32`, that its `update_state` validates its own input
    /// and output. Any failure to find the module answers `false`.
    fn update_validates(&mut self, _key: &ContractKey, _parameters: &Parameters<'_>) -> bool {
        false
    }

    /// Generate a concise summary of a state.
    fn summarize_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
    ) -> RuntimeResult<StateSummary<'static>>;

    /// Generate a state delta using a summary from the current state.
    fn get_state_delta(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        delta_to: &StateSummary<'_>,
    ) -> RuntimeResult<StateDelta<'static>>;
}

/// Abstracts contract code storage needed by the production ContractExecutor.
///
/// Implemented by `Runtime` (delegates to `ContractStore`) and `MockWasmRuntime`
/// (delegates to `InMemoryContractStore`), allowing the production executor logic
/// to work with either backend.
pub(crate) trait ContractStoreBridge {
    fn code_hash_from_id(&self, id: &ContractInstanceId) -> Option<CodeHash>;

    fn fetch_contract_code(
        &self,
        key: &ContractKey,
        params: &Parameters<'_>,
    ) -> Option<ContractContainer>;

    /// Disk-budget dedup probe: is the code blob for `code_hash` already stored?
    ///
    /// Keyed by CODE HASH (not instance id), so a new instance of already-stored
    /// code is correctly reported as "stored" and not double-charged against the
    /// disk budget. See [`super::ContractStore::code_blob_stored`] (#4218).
    fn code_blob_stored(&self, code_hash: &CodeHash) -> bool;

    /// Look up verified WASM bytes by `CodeHash` across any stored instance (#5707).
    fn fetch_code_by_hash(
        &self,
        code_hash: &CodeHash,
    ) -> Option<std::sync::Arc<ContractCode<'static>>>;

    /// The store's ONE ingress for the durable instance→code index.
    ///
    /// This is deliberately the only index-writing method on this trait. An
    /// `ensure_key_indexed` sibling used to sit here, which wrote that row with
    /// none of the preconditions `store_contract` enforces, so the executor's
    /// "code already on disk, index this new instance" branch was an unguarded
    /// second ingress to the row the guarded path protects. `store_contract`'s
    /// own fast paths already do that indexing when the blob is present, so the
    /// second entry point bought nothing and cost two invariants (see
    /// `ContractStore::verify_contract_identity` and #5280). Do not add another
    /// index writer here.
    fn store_contract(&mut self, contract: ContractContainer) -> Result<(), anyhow::Error>;

    fn remove_contract(&mut self, key: &ContractKey) -> Result<(), anyhow::Error>;
}

/// Combined trait: WASM execution + contract storage. Implemented by `Runtime`
/// (production) and `MockWasmRuntime` (simulation).
pub(crate) trait ContractRuntimeBridge:
    ContractRuntimeInterface + ContractStoreBridge + Send + 'static
{
}

/// RAII guard that cleans up CONTRACT_IO entries for an instance on drop.
/// Ensures cleanup runs even if the contract call panics.
struct ContractIoGuard {
    instance_id: i64,
}

impl ContractIoGuard {
    fn new(instance_id: i64) -> Self {
        Self { instance_id }
    }
}

impl Drop for ContractIoGuard {
    fn drop(&mut self) {
        // Each contract call inserts at most 3 entries (one per buffer argument),
        // so the total CONTRACT_IO size is bounded by concurrent contract calls.
        // The retain scan is acceptable at this scale; if concurrency grows
        // significantly, switch to a two-level map (instance_id → per-buffer map).
        CONTRACT_IO.retain(|(id, _), _| *id != self.instance_id);
    }
}

/// Decode the result a contract export returned.
///
/// `result` is the guest-supplied offset of a `{ptr, kind, size}` descriptor.
/// The descriptor location, its `kind` (which must be the one for the export
/// that returned it) and the payload range are all checked against
/// `linear_mem` before any byte is read, so a module returning garbage gets a
/// `ContractExecError::InvalidGuestMemory` instead of crashing the host. This
/// replaces stdlib's `ContractInterfaceResult::from_raw` + `unwrap_*`, which
/// read unchecked offsets and panic on an unexpected kind; `decode` performs
/// the same bincode decoding those functions do.
fn decode_contract_result<T>(
    linear_mem: &WasmLinearMem,
    result: i64,
    kind: ContractResultKind,
    decode: impl FnOnce(&[u8]) -> Result<T, StdContractError>,
) -> RuntimeResult<T> {
    // SAFETY: the caller fetched `linear_mem` after the guest call returned,
    // so it describes the live memory, and no guest code runs while `payload`
    // is borrowed (it is dropped before this function returns).
    let payload = unsafe { contract_result_payload(linear_mem, result, kind) }
        .map_err(ContractExecError::from)?;
    decode(payload).map_err(|e| ContractExecError::from(e).into())
}

impl super::Runtime {
    /// Shared body of `validate_state`, parameterized over the already-running
    /// WASM instance (obtained by the caller via either `prepare_contract_call`
    /// or `prepare_contract_call_with_contract`). See [`Self::validate_state_with_contract`]
    /// for why the latter exists.
    fn run_validate_state(
        &mut self,
        mut running: RunningInstance,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        related: &RelatedContracts<'_>,
    ) -> RuntimeResult<ValidateResult> {
        let _io_guard = ContractIoGuard::new(running.id);

        let result = (|| -> RuntimeResult<ValidateResult> {
            let param_buf_ptr =
                self.write_contract_buf(&running, parameters.as_ref(), STREAMING_BUF_CAP)?;
            let state_buf_ptr =
                self.write_contract_buf(&running, state.as_ref(), STREAMING_BUF_CAP)?;
            let related_buf_ptr =
                self.write_contract_buf_serialized(&running, related, STREAMING_BUF_CAP)?;

            let result = self.engine.call_3i64_blocking(
                &running.handle,
                "validate_state",
                param_buf_ptr as i64,
                state_buf_ptr as i64,
                related_buf_ptr as i64,
            );
            let result = classify_result(result)?;

            // Fetched after the call: the guest may have grown, and so moved,
            // its linear memory.
            let linear_mem = self.linear_mem(&running.handle)?;
            let is_valid = decode_contract_result(
                &linear_mem,
                result,
                ContractResultKind::ValidateState,
                |bytes| {
                    bincode::deserialize::<Result<ValidateResult, StdContractError>>(bytes)
                        .map_err(|e| StdContractError::Other(format!("{e}")))?
                },
            )?;
            Ok(is_valid)
        })();

        self.drop_running_instance(&mut running);
        result
    }

    /// Like [`ContractRuntimeInterface::validate_state`], but takes the
    /// contract the caller already has in hand and passes it through to the
    /// module-compile path instead of re-fetching it from `contract_store`.
    ///
    /// Closes the store→fetch round-trip in `verify_and_store_contract`
    /// (issue #2216): that path calls `contract_store.store_contract(contract)`
    /// and then immediately needed to validate the state, which — on the
    /// (guaranteed, for a never-before-seen contract) module-cache miss —
    /// used to re-fetch the very same bytes from `contract_store` just to
    /// compile them.
    pub(crate) fn validate_state_with_contract(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        related: &RelatedContracts<'_>,
        contract: &ContractContainer,
    ) -> RuntimeResult<ValidateResult> {
        let req_bytes = parameters.size() + state.size();
        let running =
            self.prepare_contract_call_with_contract(key, parameters, req_bytes, contract)?;
        self.run_validate_state(running, parameters, state, related)
    }
}

impl ContractRuntimeInterface for super::Runtime {
    fn update_validates(&mut self, key: &ContractKey, parameters: &Parameters<'_>) -> bool {
        match self.contract_module(key, parameters) {
            Ok(module) => self.engine.module_declares_update_validates(&module),
            Err(err) => {
                tracing::debug!(contract = %key, error = %err, "update_validates: no module");
                false
            }
        }
    }

    fn validate_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        related: &RelatedContracts<'_>,
    ) -> RuntimeResult<ValidateResult> {
        let req_bytes = parameters.size() + state.size();
        let running = self.prepare_contract_call(key, parameters, req_bytes)?;
        self.run_validate_state(running, parameters, state, related)
    }

    fn update_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        update_data: &[UpdateData<'_>],
    ) -> RuntimeResult<UpdateModification<'static>> {
        let req_bytes =
            parameters.size() + state.size() + update_data.iter().map(|e| e.size()).sum::<usize>();
        let mut running = self.prepare_contract_call(key, parameters, req_bytes)?;
        let _io_guard = ContractIoGuard::new(running.id);

        let result = (|| -> RuntimeResult<UpdateModification<'static>> {
            let param_buf_ptr =
                self.write_contract_buf(&running, parameters.as_ref(), STREAMING_BUF_CAP)?;
            let state_buf_ptr =
                self.write_contract_buf(&running, state.as_ref(), STREAMING_BUF_CAP)?;
            let update_data_buf_ptr =
                self.write_contract_buf_serialized(&running, update_data, STREAMING_BUF_CAP)?;

            let result = self.engine.call_3i64_blocking(
                &running.handle,
                "update_state",
                param_buf_ptr as i64,
                state_buf_ptr as i64,
                update_data_buf_ptr as i64,
            );
            let result = classify_result(result)?;

            // Fetched after the call: the guest may have grown, and so moved,
            // its linear memory.
            let linear_mem = self.linear_mem(&running.handle)?;
            let update_res = decode_contract_result(
                &linear_mem,
                result,
                ContractResultKind::UpdateState,
                |bytes| {
                    bincode::deserialize::<Result<UpdateModification<'_>, StdContractError>>(bytes)
                        .map_err(|e| StdContractError::Other(format!("{e}")))?
                        .map(|r| r.into_owned())
                },
            )?;
            Ok(update_res)
        })();

        self.drop_running_instance(&mut running);
        result
    }

    fn summarize_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
    ) -> RuntimeResult<StateSummary<'static>> {
        let req_bytes = parameters.size() + state.size();
        let mut running = self.prepare_contract_call(key, parameters, req_bytes)?;
        let _io_guard = ContractIoGuard::new(running.id);

        let result = (|| -> RuntimeResult<StateSummary<'static>> {
            let param_buf_ptr =
                self.write_contract_buf(&running, parameters.as_ref(), STREAMING_BUF_CAP)?;
            let state_buf_ptr =
                self.write_contract_buf(&running, state.as_ref(), STREAMING_BUF_CAP)?;

            let result = self.engine.call_2i64_blocking(
                &running.handle,
                "summarize_state",
                param_buf_ptr as i64,
                state_buf_ptr as i64,
            );
            let result = classify_result(result)?;

            // Fetched after the call: the guest may have grown, and so moved,
            // its linear memory.
            let linear_mem = self.linear_mem(&running.handle)?;
            let summary = decode_contract_result(
                &linear_mem,
                result,
                ContractResultKind::SummarizeState,
                |bytes| {
                    bincode::deserialize::<Result<StateSummary<'_>, StdContractError>>(bytes)
                        .map_err(|e| StdContractError::Other(format!("{e}")))?
                        .map(|s| StateSummary::from(s.into_bytes()))
                },
            )?;
            Ok(summary)
        })();

        self.drop_running_instance(&mut running);
        result
    }

    fn get_state_delta<'a>(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'a>,
        state: &WrappedState,
        summary: &StateSummary<'a>,
    ) -> RuntimeResult<StateDelta<'static>> {
        let req_bytes = parameters.size() + state.size() + summary.size();
        let mut running = self.prepare_contract_call(key, parameters, req_bytes)?;
        let _io_guard = ContractIoGuard::new(running.id);

        let result = (|| -> RuntimeResult<StateDelta<'static>> {
            let param_buf_ptr =
                self.write_contract_buf(&running, parameters.as_ref(), STREAMING_BUF_CAP)?;
            let state_buf_ptr =
                self.write_contract_buf(&running, state.as_ref(), STREAMING_BUF_CAP)?;
            let summary_buf_ptr =
                self.write_contract_buf(&running, summary.as_ref(), STREAMING_BUF_CAP)?;

            let result = self.engine.call_3i64_blocking(
                &running.handle,
                "get_state_delta",
                param_buf_ptr as i64,
                state_buf_ptr as i64,
                summary_buf_ptr as i64,
            );
            let result = classify_result(result)?;

            // Fetched after the call: the guest may have grown, and so moved,
            // its linear memory.
            let linear_mem = self.linear_mem(&running.handle)?;
            let delta = decode_contract_result(
                &linear_mem,
                result,
                ContractResultKind::StateDelta,
                |bytes| {
                    bincode::deserialize::<Result<StateDelta<'_>, StdContractError>>(bytes)
                        .map_err(|e| StdContractError::Other(format!("{e}")))?
                        .map(|d| StateDelta::from(d.into_bytes()))
                },
            )?;
            Ok(delta)
        })();

        self.drop_running_instance(&mut running);
        result
    }
}

/// Convert a `WasmError` from the engine into the canonical [`RuntimeResult`]
/// error. Timeout and out-of-gas get their dedicated [`ContractExecError`]
/// representations; everything else keeps the generic conversion.
///
/// Generic over the success type so it can normalize BOTH the merge/validate
/// `i64` returns AND the guest-entry setup calls (`create_instance` →
/// `InstanceHandle`, `initiate_buffer` → `i64`). Routing the guest-entry calls
/// through here is load-bearing (#4864 round-5): an epoch interrupt during a
/// runaway module start function / allocator surfaces as [`WasmError::Timeout`],
/// and MUST normalize to [`ContractExecError::MaxComputeTimeExceeded`] — the same
/// canonical representation the blocking merge path produces — so
/// `ExecutorError::is_wasm_timeout` recognizes it and the merge-failure backoff
/// picks the contract-wide Timeout class. The generic `WasmError` → `ContractError`
/// conversion instead formats Timeout as "execution timeout", which
/// `is_wasm_timeout` does NOT match, so the timeout would wrongly get the
/// per-sender Invalid class.
pub(crate) fn classify_result<T>(result: Result<T, WasmError>) -> RuntimeResult<T> {
    match result {
        Ok(value) => Ok(value),
        Err(WasmError::OutOfGas) => Err(ContractExecError::OutOfGas.into()),
        Err(WasmError::Timeout) => Err(ContractExecError::MaxComputeTimeExceeded.into()),
        // #4864 round-6: a scheduler-overload timeout (guest never ran, blocking-
        // pool saturation) maps to its own transient variant. The op_ctx_task
        // record site excludes it from the merge-failure backoff, so it is NOT
        // quarantined contract-wide the way a real Timeout is.
        Err(WasmError::SchedulerOverloaded) => Err(ContractExecError::SchedulerOverloaded.into()),
        Err(e) => Err(e.into()),
    }
}

/// Classify the result of compiling a module. A refusal is a property of the
/// code (outside the limits, or invalid), so it maps to the permanent
/// [`ContractExecError::InvalidModule`]. Every other error, including a compile
/// failure that is not a property of the code, keeps its generic conversion, so
/// a transient fault is never reported as a bad module. Compile sites call this
/// rather than `?` so the class reaches the caller.
pub(crate) fn classify_compile_result<T>(result: Result<T, WasmError>) -> RuntimeResult<T> {
    match result {
        Ok(value) => Ok(value),
        Err(e @ WasmError::CompileRefused(_)) => {
            Err(ContractExecError::InvalidModule(e.to_string()).into())
        }
        Err(e) => classify_result(Err(e)),
    }
}

#[cfg(test)]
mod compile_classification_tests {
    use super::*;
    use crate::wasm_runtime::RuntimeInnerError;
    use crate::wasm_runtime::engine::compile_limits::CompileRefusal;

    fn class(error: WasmError) -> crate::wasm_runtime::ContractError {
        classify_compile_result::<()>(Err(error)).expect_err("an error was passed in")
    }

    #[test]
    fn a_refusal_is_an_invalid_module() {
        assert!(matches!(
            class(WasmError::CompileRefused(CompileRefusal::NestingTooDeep {
                limit: 1
            }))
            .deref(),
            RuntimeInnerError::ContractExecError(ContractExecError::InvalidModule(_))
        ));
    }

    /// A compile failure that is not a property of the bytes (an allocation or
    /// disk error) must not read as a bad module.
    #[test]
    fn another_compile_failure_is_not_an_invalid_module() {
        assert!(!matches!(
            class(WasmError::Compile("out of memory".into())).deref(),
            RuntimeInnerError::ContractExecError(ContractExecError::InvalidModule(_))
        ));
        assert!(matches!(
            class(WasmError::Timeout).deref(),
            RuntimeInnerError::ContractExecError(ContractExecError::MaxComputeTimeExceeded)
        ));
    }
}
