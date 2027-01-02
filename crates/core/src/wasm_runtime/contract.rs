use super::engine::{ContractInput, WasmEngine, WasmError};
use super::guest_mem::{ContractResultKind, check_buffer_builder, contract_result_payload};
use super::native_api::{CONTRACT_IO, MEM_ADDR, PendingContractData};
use super::state_store::MAX_STATE_SIZE;
use super::{ContractExecError, RuntimeResult};
use bincode::Options;
use freenet_stdlib::memory::WasmLinearMem;
use freenet_stdlib::memory::buf::{BufferBuilder, BufferMut};
use freenet_stdlib::prelude::{
    CodeHash, ContractCode, ContractContainer, ContractError as StdContractError,
    ContractInstanceId, ContractKey, Parameters, RelatedContracts, StateDelta, StateSummary,
    UpdateData, UpdateModification, ValidateResult, WrappedState,
};
use serde::Deserialize;

/// Maximum buffer size for streaming refill pattern.
const STREAMING_BUF_CAP: usize = 64 * 1024; // 64KB

/// Maximum serialized byte length accepted from any single contract export
/// return (`validate_state`, `update_state`, `summarize_state`, `get_state_delta`).
/// Sized to fit a full `MAX_STATE_SIZE` (50 MiB) state plus related-contract
/// metadata and framing overhead.
pub(crate) const MAX_CONTRACT_RESULT_BYTES: usize = MAX_STATE_SIZE + 1024 * 1024;

/// Decode-time ceiling on the number of related contracts a contract export may
/// request in a single `ValidateResult::RequestRelated` or
/// `UpdateModification::related`. Intentionally higher than the executor's
/// runtime `MAX_RELATED_CONTRACTS_PER_REQUEST` (10) so legitimate executor
/// error handling still governs normal over-limit responses while forged guest
/// counts are refused before host allocation.
pub(crate) const MAX_RELATED_CONTRACTS_PER_CALL: usize = 256;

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

    /// Whether `code_hash` was compiled here lately, so that its module is in
    /// the on-disk compile cache too. Never so for a runtime without a compiler.
    fn code_compiled(&self, _code_hash: &CodeHash) -> bool {
        false
    }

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

/// Removes what one contract call recorded in process-global maps about its
/// instance: the memory address (`MEM_ADDR`) and pending streamed input
/// (`CONTRACT_IO`).
///
/// It belongs to whoever holds the instance: the blocking job while the guest
/// runs, then the caller. So a guest the caller stopped waiting for keeps its
/// own records until it ends, and they never outlive it.
pub(crate) struct ContractInstanceRecord {
    instance_id: i64,
}

impl ContractInstanceRecord {
    pub(super) fn new(instance_id: i64) -> Self {
        Self { instance_id }
    }
}

impl Drop for ContractInstanceRecord {
    fn drop(&mut self) {
        MEM_ADDR.remove(&self.instance_id);
        // Each contract call inserts at most 3 entries (one per buffer argument),
        // so the total CONTRACT_IO size is bounded by concurrent contract calls.
        // The retain scan is acceptable at this scale; if concurrency grows
        // significantly, switch to a two-level map (instance_id → per-buffer map).
        CONTRACT_IO.retain(|(id, _), _| *id != self.instance_id);
    }
}

/// Bytes of the `[total_len: u32]` header that starts a streamed input.
const STREAMING_HEADER: usize = 4;

/// The buffer size to ask the guest allocator for, to pass `len` bytes.
pub(super) fn contract_buf_capacity(len: usize, streaming: bool) -> RuntimeResult<u32> {
    // The whole length must fit a `u32` either way: it is the streaming header.
    let len32 = u32::try_from(len).map_err(|_| ContractExecError::InvalidArrayLength(len))?;
    Ok(if streaming {
        len32
            .saturating_add(STREAMING_HEADER as u32)
            .min(STREAMING_BUF_CAP as u32)
    } else {
        len32
    })
}

/// Write one contract argument into the buffer of `capacity` bytes whose
/// builder the guest's allocator returned, and return the builder's offset.
///
/// A contract compiled against stdlib >= 0.3.4 (`streaming`) gets a
/// `[total_len: u32]` header and as much data as fits; the rest waits in
/// `CONTRACT_IO` for the contract to refill the buffer. An older one gets the
/// whole argument at once.
///
/// The builder offset and every field inside the builder are guest-controlled.
/// They are checked against the instance's linear memory
/// (`guest_mem::check_buffer_builder`) before stdlib's `BufferMut::from_ptr`
/// turns them into references; a value outside memory is refused with
/// `ContractExecError::InvalidGuestMemory`.
///
/// # Safety
/// `linear_mem` must describe the instance's live memory, and no guest code may
/// run until this returns.
pub(super) unsafe fn write_contract_buf(
    linear_mem: WasmLinearMem,
    builder: i64,
    capacity: u32,
    input: ContractInput,
    streaming: bool,
    instance_id: i64,
) -> RuntimeResult<i64> {
    check_buffer_builder(&linear_mem, builder).map_err(ContractExecError::from)?;
    // SAFETY: `check_buffer_builder` verified that the builder, its two position
    // counters and its data region all lie inside `linear_mem`, are suitably
    // aligned and pairwise disjoint, and that both positions are within the
    // capacity. The caller guarantees the memory is live and no guest runs.
    let mut buf = unsafe { BufferMut::from_ptr(builder as *mut BufferBuilder, linear_mem) };
    let data = input.as_ref();
    if !streaming {
        buf.write(data)?;
        return Ok(builder);
    }
    buf.write((data.len() as u32).to_le_bytes())?;
    let first_chunk = data.len().min(capacity as usize - STREAMING_HEADER);
    buf.write(&data[..first_chunk])?;
    if first_chunk < data.len() {
        CONTRACT_IO.insert(
            (instance_id, builder),
            PendingContractData {
                data: input,
                cursor: first_chunk,
            },
        );
    }
    Ok(builder)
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

/// Deserialize a guest-supplied bincode payload with a strict byte ceiling.
///
/// Uses `bincode::Deserializer::from_slice` directly rather than
/// `Options::deserialize` because bincode 1.3's `internal::deserialize_seed`
/// replaces the configured `SizeLimit` with `Infinite`. Using `from_slice` with
/// `.with_limit(bytes.len() as u64)` (after rejecting `bytes.len() > max_bytes`)
/// enforces the byte bound before allocation while supporting borrowed `'de`
/// types such as `UpdateModification<'_>`, `StateSummary<'_>`, and `StateDelta<'_>`.
fn bincode_deserialize_bounded<'de, T: Deserialize<'de>>(
    bytes: &'de [u8],
    max_bytes: usize,
) -> Result<T, StdContractError> {
    if bytes.len() > max_bytes {
        return Err(StdContractError::Other(format!(
            "contract result payload of {} bytes exceeds limit of {max_bytes} bytes",
            bytes.len()
        )));
    }
    let options = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(bytes.len() as u64);
    let mut deserializer = bincode::Deserializer::from_slice(bytes, options);
    T::deserialize(&mut deserializer).map_err(|e| StdContractError::Other(format!("{e}")))
}

fn check_related_count(count: u64, what: &str) -> Result<(), StdContractError> {
    if count > MAX_RELATED_CONTRACTS_PER_CALL as u64 {
        return Err(StdContractError::Other(format!(
            "{what} requested {count} related contracts, exceeding limit of \
             {MAX_RELATED_CONTRACTS_PER_CALL}"
        )));
    }
    Ok(())
}

/// Decode a `validate_state` return payload with byte and related-count bounds.
fn decode_validate_state_payload(bytes: &[u8]) -> Result<ValidateResult, StdContractError> {
    if bytes.len() > MAX_CONTRACT_RESULT_BYTES {
        return Err(StdContractError::Other(format!(
            "validate_state result of {} bytes exceeds limit of {MAX_CONTRACT_RESULT_BYTES} bytes",
            bytes.len()
        )));
    }
    // Pre-decode guard for `Ok(ValidateResult::RequestRelated(vec))`:
    // bincode fixint layout is u32 Ok tag (0), u32 RequestRelated tag (2), u64 len.
    // Checking before bincode runs avoids serde's 1 MiB Vec preallocation on
    // forged counts.
    if bytes.len() >= 16 && bytes[..4] == 0u32.to_le_bytes() && bytes[4..8] == 2u32.to_le_bytes() {
        let mut count_bytes = [0u8; 8];
        count_bytes.copy_from_slice(&bytes[8..16]);
        check_related_count(u64::from_le_bytes(count_bytes), "validate_state")?;
    }
    let decoded = bincode_deserialize_bounded::<Result<ValidateResult, StdContractError>>(
        bytes,
        MAX_CONTRACT_RESULT_BYTES,
    )??;
    if let ValidateResult::RequestRelated(ref related) = decoded {
        check_related_count(related.len() as u64, "validate_state")?;
    }
    Ok(decoded)
}

/// Decode an `update_state` return payload with byte and related-count bounds.
fn decode_update_state_payload(
    bytes: &[u8],
) -> Result<UpdateModification<'static>, StdContractError> {
    if bytes.len() > MAX_CONTRACT_RESULT_BYTES {
        return Err(StdContractError::Other(format!(
            "update_state result of {} bytes exceeds limit of {MAX_CONTRACT_RESULT_BYTES} bytes",
            bytes.len()
        )));
    }
    // Pre-decode guard for `Ok(UpdateModification { new_state, related })`:
    // u32 Ok tag (0), Option<State> tag (0 = None, 1 = Some(u64 len + bytes)),
    // then u64 `related` count.
    if bytes.len() >= 5 && bytes[..4] == 0u32.to_le_bytes() {
        let related_len_offset = match bytes[4] {
            0 => Some(5usize),
            1 if bytes.len() >= 13 => {
                let mut state_len_bytes = [0u8; 8];
                state_len_bytes.copy_from_slice(&bytes[5..13]);
                let state_len = u64::from_le_bytes(state_len_bytes);
                usize::try_from(state_len)
                    .ok()
                    .and_then(|len| 13usize.checked_add(len))
            }
            _ => None,
        };
        if let Some(off) = related_len_offset
            && let Some(end) = off.checked_add(8)
            && end <= bytes.len()
        {
            let mut count_bytes = [0u8; 8];
            count_bytes.copy_from_slice(&bytes[off..end]);
            check_related_count(u64::from_le_bytes(count_bytes), "update_state")?;
        }
    }
    let decoded = bincode_deserialize_bounded::<Result<UpdateModification<'_>, StdContractError>>(
        bytes,
        MAX_CONTRACT_RESULT_BYTES,
    )??;
    check_related_count(decoded.related.len() as u64, "update_state")?;
    Ok(decoded.into_owned())
}

fn decode_summarize_state_payload(bytes: &[u8]) -> Result<StateSummary<'static>, StdContractError> {
    let summary = bincode_deserialize_bounded::<Result<StateSummary<'_>, StdContractError>>(
        bytes,
        MAX_CONTRACT_RESULT_BYTES,
    )??;
    Ok(StateSummary::from(summary.into_bytes()))
}

fn decode_state_delta_payload(bytes: &[u8]) -> Result<StateDelta<'static>, StdContractError> {
    let delta = bincode_deserialize_bounded::<Result<StateDelta<'_>, StdContractError>>(
        bytes,
        MAX_CONTRACT_RESULT_BYTES,
    )??;
    Ok(StateDelta::from(delta.into_bytes()))
}

impl super::Runtime {
    /// Run one export of the contract `id`, compiled as `module`, and decode
    /// what it returned.
    fn call_contract<T>(
        &mut self,
        module: &<super::engine::Engine as WasmEngine>::Module,
        id: &ContractInstanceId,
        export: ContractResultKind,
        req_bytes: usize,
        inputs: Vec<ContractInput>,
        decode: impl FnOnce(&[u8]) -> Result<T, StdContractError>,
    ) -> RuntimeResult<T> {
        let call = self
            .engine
            .call_contract(module, *id, export.export(), req_bytes, inputs)?;
        let result = match call.result {
            // The memory is fetched after the call: the guest may have grown,
            // and so moved, its linear memory.
            Ok(descriptor) => self.linear_mem(&call.handle).and_then(|linear_mem| {
                decode_contract_result(&linear_mem, descriptor, export, decode)
            }),
            Err(e) => Err(e),
        };
        self.engine.drop_instance(&call.handle);
        result
    }

    fn run_validate_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
        related: &RelatedContracts<'_>,
        already_fetched: Option<&ContractContainer>,
    ) -> RuntimeResult<ValidateResult> {
        let module = self.contract_module_inner(key, parameters, already_fetched)?;
        self.call_contract(
            &module,
            key.id(),
            ContractResultKind::ValidateState,
            parameters.size() + state.size(),
            vec![
                parameters.as_ref().to_vec().into(),
                ContractInput::State(state.clone()),
                bincode::serialize(related)?.into(),
            ],
            decode_validate_state_payload,
        )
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
        self.run_validate_state(key, parameters, state, related, Some(contract))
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
        self.run_validate_state(key, parameters, state, related, None)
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
        let module = self.contract_module(key, parameters)?;
        self.call_contract(
            &module,
            key.id(),
            ContractResultKind::UpdateState,
            req_bytes,
            vec![
                parameters.as_ref().to_vec().into(),
                ContractInput::State(state.clone()),
                bincode::serialize(update_data)?.into(),
            ],
            decode_update_state_payload,
        )
    }

    fn summarize_state(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'_>,
        state: &WrappedState,
    ) -> RuntimeResult<StateSummary<'static>> {
        let module = self.contract_module(key, parameters)?;
        self.call_contract(
            &module,
            key.id(),
            ContractResultKind::SummarizeState,
            parameters.size() + state.size(),
            vec![
                parameters.as_ref().to_vec().into(),
                ContractInput::State(state.clone()),
            ],
            decode_summarize_state_payload,
        )
    }

    fn get_state_delta<'a>(
        &mut self,
        key: &ContractKey,
        parameters: &Parameters<'a>,
        state: &WrappedState,
        summary: &StateSummary<'a>,
    ) -> RuntimeResult<StateDelta<'static>> {
        let module = self.contract_module(key, parameters)?;
        self.call_contract(
            &module,
            key.id(),
            ContractResultKind::StateDelta,
            parameters.size() + state.size() + summary.size(),
            vec![
                parameters.as_ref().to_vec().into(),
                ContractInput::State(state.clone()),
                summary.as_ref().to_vec().into(),
            ],
            decode_state_delta_payload,
        )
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

#[cfg(test)]
mod decode_bounds_tests {
    use super::*;
    use freenet_stdlib::prelude::{RelatedContract, RelatedMode, State};

    #[test]
    fn validate_state_wire_layout_and_related_limit() {
        let valid: Result<ValidateResult, StdContractError> = Ok(ValidateResult::Valid);
        assert_eq!(
            decode_validate_state_payload(&bincode::serialize(&valid).unwrap()).unwrap(),
            ValidateResult::Valid
        );

        // Pin the exact bincode tag layout that the pre-decode guard relies on.
        let empty_related: Result<ValidateResult, StdContractError> =
            Ok(ValidateResult::RequestRelated(vec![]));
        let raw_empty = bincode::serialize(&empty_related).unwrap();
        assert_eq!(&raw_empty[..4], &0u32.to_le_bytes());
        assert_eq!(&raw_empty[4..8], &2u32.to_le_bytes());
        assert_eq!(&raw_empty[8..16], &0u64.to_le_bytes());

        // Forged 16-byte payload claiming u64::MAX related contracts must be
        // rejected before allocation.
        let mut forged = Vec::with_capacity(16);
        forged.extend_from_slice(&0u32.to_le_bytes());
        forged.extend_from_slice(&2u32.to_le_bytes());
        forged.extend_from_slice(&u64::MAX.to_le_bytes());
        let err = decode_validate_state_payload(&forged).unwrap_err();
        assert!(
            err.to_string().contains("exceeding limit"),
            "expected related-count refusal, got: {err}"
        );

        // Actual list just above the limit must also be refused.
        let too_many: Result<ValidateResult, StdContractError> =
            Ok(ValidateResult::RequestRelated(vec![
                ContractInstanceId::new(
                    [1u8; 32]
                );
                MAX_RELATED_CONTRACTS_PER_CALL
                    + 1
            ]));
        let raw_too_many = bincode::serialize(&too_many).unwrap();
        assert!(decode_validate_state_payload(&raw_too_many).is_err());

        // Exact limit succeeds.
        let at_limit: Result<ValidateResult, StdContractError> =
            Ok(ValidateResult::RequestRelated(vec![
                ContractInstanceId::new([2u8; 32]);
                MAX_RELATED_CONTRACTS_PER_CALL
            ]));
        let raw_at_limit = bincode::serialize(&at_limit).unwrap();
        assert!(matches!(
            decode_validate_state_payload(&raw_at_limit).unwrap(),
            ValidateResult::RequestRelated(v) if v.len() == MAX_RELATED_CONTRACTS_PER_CALL
        ));
    }

    #[test]
    fn update_state_wire_layout_and_related_limit() {
        // Pin wire layout for both None (via `requires` with 1 item; empty
        // `requires` returns `Err`) and Some(State) `new_state`.
        let one_related = vec![RelatedContract {
            contract_instance_id: ContractInstanceId::new([7u8; 32]),
            mode: RelatedMode::StateOnce,
        }];
        let mod_none: Result<UpdateModification<'static>, StdContractError> =
            UpdateModification::requires(one_related);
        assert!(mod_none.is_ok());
        let raw_none = bincode::serialize(&mod_none).unwrap();
        assert_eq!(&raw_none[..4], &0u32.to_le_bytes());
        assert_eq!(raw_none[4], 0u8);
        assert_eq!(&raw_none[5..13], &1u64.to_le_bytes());
        let decoded_none = decode_update_state_payload(&raw_none).unwrap();
        assert_eq!(decoded_none.related.len(), 1);

        let mod_some: Result<UpdateModification<'static>, StdContractError> =
            Ok(UpdateModification::valid(State::from(vec![10u8, 20, 30])));
        let raw_some = bincode::serialize(&mod_some).unwrap();
        assert_eq!(&raw_some[..4], &0u32.to_le_bytes());
        assert_eq!(raw_some[4], 1u8);
        assert_eq!(&raw_some[5..13], &3u64.to_le_bytes());
        assert_eq!(&raw_some[13..16], &[10u8, 20, 30]);
        assert_eq!(&raw_some[16..24], &0u64.to_le_bytes());
        assert!(decode_update_state_payload(&raw_some).is_ok());

        // Actual list just above the limit must be refused.
        let too_many_list: Vec<RelatedContract> = (0..=MAX_RELATED_CONTRACTS_PER_CALL)
            .map(|_| RelatedContract {
                contract_instance_id: ContractInstanceId::new([1u8; 32]),
                mode: RelatedMode::StateOnce,
            })
            .collect();
        let too_many: Result<UpdateModification<'static>, StdContractError> =
            UpdateModification::requires(too_many_list);
        assert!(decode_update_state_payload(&bincode::serialize(&too_many).unwrap()).is_err());

        // Exact limit succeeds.
        let at_limit_list: Vec<RelatedContract> = (0..MAX_RELATED_CONTRACTS_PER_CALL)
            .map(|_| RelatedContract {
                contract_instance_id: ContractInstanceId::new([2u8; 32]),
                mode: RelatedMode::StateOnce,
            })
            .collect();
        let at_limit: Result<UpdateModification<'static>, StdContractError> =
            UpdateModification::requires(at_limit_list);
        assert_eq!(
            decode_update_state_payload(&bincode::serialize(&at_limit).unwrap())
                .unwrap()
                .related
                .len(),
            MAX_RELATED_CONTRACTS_PER_CALL
        );

        // Forged huge related count after Some(State) must fail before decode.
        let mut forged = raw_some.clone();
        forged[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
        let err = decode_update_state_payload(&forged).unwrap_err();
        assert!(
            err.to_string().contains("exceeding limit"),
            "expected related-count refusal, got: {err}"
        );

        // Forged huge State byte length prefix must fail with SizeLimit before
        // allocating (not post-allocation UnexpectedEof).
        let mut forged_state = Vec::new();
        forged_state.extend_from_slice(&0u32.to_le_bytes());
        forged_state.push(1u8); // Some(State)
        forged_state.extend_from_slice(&(u64::MAX / 2).to_le_bytes());
        let err = decode_update_state_payload(&forged_state).unwrap_err();
        assert!(
            err.to_string().to_ascii_lowercase().contains("size limit"),
            "expected SizeLimit before allocation, got: {err}"
        );
    }

    #[test]
    fn contract_buf_capacity_at_its_boundaries() {
        let cap = |len, streaming| contract_buf_capacity(len, streaming).unwrap() as usize;
        // An older contract gets the whole argument at once, so no header or clamp.
        for len in [0, 1, STREAMING_BUF_CAP + 1, u32::MAX as usize] {
            assert_eq!(cap(len, false), len);
        }
        // A streamed input has a header, even when empty.
        assert_eq!(cap(0, true), STREAMING_HEADER);
        // The longest input that fits in one chunk, and its neighbours.
        let fits = STREAMING_BUF_CAP - STREAMING_HEADER;
        assert_eq!(cap(fits - 1, true), STREAMING_BUF_CAP - 1);
        assert_eq!(cap(fits, true), STREAMING_BUF_CAP);
        assert_eq!(cap(fits + 1, true), STREAMING_BUF_CAP);
        // Adding the header must not wrap to a tiny buffer.
        assert_eq!(cap(u32::MAX as usize, true), STREAMING_BUF_CAP);

        // The length is the `u32` header, so a longer input is refused.
        let too_long = u32::MAX as usize + 1;
        for streaming in [false, true] {
            let err = contract_buf_capacity(too_long, streaming).unwrap_err();
            assert!(
                matches!(
                    err.deref(),
                    crate::wasm_runtime::RuntimeInnerError::ContractExecError(
                        ContractExecError::InvalidArrayLength(len)
                    ) if *len == too_long
                ),
                "got {err:?}"
            );
        }
    }

    #[test]
    fn summarize_and_delta_reject_forged_length_prefixes_and_oversized_buffers() {
        // Forged StateSummary/StateDelta declaring a massive byte length in 12
        // bytes must fail with SizeLimit before allocating.
        let mut forged = Vec::new();
        forged.extend_from_slice(&0u32.to_le_bytes()); // Ok
        forged.extend_from_slice(&u64::MAX.to_le_bytes()); // claimed len
        let sum_err = decode_summarize_state_payload(&forged).unwrap_err();
        assert!(
            sum_err
                .to_string()
                .to_ascii_lowercase()
                .contains("size limit"),
            "expected SizeLimit on StateSummary, got: {sum_err}"
        );
        let delta_err = decode_state_delta_payload(&forged).unwrap_err();
        assert!(
            delta_err
                .to_string()
                .to_ascii_lowercase()
                .contains("size limit"),
            "expected SizeLimit on StateDelta, got: {delta_err}"
        );

        // Bounded helper refuses buffers over max_bytes before reading.
        let ok_bytes = bincode::serialize(&Ok::<_, StdContractError>(StateSummary::from(vec![
            1u8;
            64
        ])))
        .unwrap();
        assert!(
            bincode_deserialize_bounded::<Result<StateSummary<'_>, StdContractError>>(
                &ok_bytes, 32
            )
            .is_err()
        );
        assert!(
            bincode_deserialize_bounded::<Result<StateSummary<'_>, StdContractError>>(
                &ok_bytes,
                ok_bytes.len()
            )
            .is_ok()
        );
    }
}
