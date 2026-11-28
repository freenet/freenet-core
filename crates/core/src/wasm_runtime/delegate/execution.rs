use std::collections::VecDeque;

use freenet_stdlib::prelude::{
    DelegateInterfaceResult, DelegateKey, DelegateMessage, GetContractRequest, InboundDelegateMsg,
    MessageOrigin, OutboundDelegateMsg, Parameters, PutContractRequest, SubscribeContractRequest,
    UpdateContractRequest,
};

use super::super::engine::{InstanceHandle, WasmEngine};
use super::super::native_api::{
    CURRENT_DELEGATE_INSTANCE, DELEGATE_ENV, DelegateCallEnv, DelegateEnvSlot, InstanceId,
    LIVE_DELEGATE_GUESTS,
};
use super::super::secrets_store::UserSecretContext;
use super::super::{Runtime, RuntimeResult};
use super::error::DelegateExecError;

/// RAII guard that removes the instance's entry from the global `DELEGATE_ENV`
/// map on every exit path, including a panic.
///
/// That removal is the load-bearing half, and it is what bounds the lifetime of
/// the raw store pointers the env holds: `DashMap::remove` takes the shard WRITE
/// lock, so it waits for any host call still holding a `Ref` before returning.
///
/// It also clears `CURRENT_DELEGATE_INSTANCE`, but note what that does and does
/// not do since #5480. The thread-local a delegate host function actually reads
/// is the one on the BLOCKING-POOL thread running the guest, installed and
/// cleared by `GuestDelegateInstance` in `wasmtime_engine.rs`. This clear (and
/// the matching `set` in `exec_inbound_with_env`) touches the CALLING thread's
/// copy, which no host function consults on the delegate path.
///
/// They are kept rather than deleted because they cost nothing and keep the
/// calling thread's thread-local honest for any path that ever runs a guest
/// inline. Do not read them as the mechanism that makes host-function dispatch
/// work — that is `GuestDelegateInstance`, and a change there is what would
/// break dispatch.
pub(super) struct DelegateEnvGuard {
    instance_id: InstanceId,
}

impl DelegateEnvGuard {
    pub(super) fn new(instance_id: InstanceId) -> Self {
        Self { instance_id }
    }
}

impl Drop for DelegateEnvGuard {
    fn drop(&mut self) {
        // Clear thread-local first, then remove from global map
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(-1));
        DELEGATE_ENV.remove(&self.instance_id);
    }
}

/// Most outbound messages a delegate may return from one `process()` call, and
/// the most the host accepts across all inbound messages of one request.
///
/// The count is bounded separately from bytes because decoding amplifies: a
/// minimal message is 12 bytes in guest memory and 192 bytes once decoded, so
/// the instance memory limit does not bound host memory. Legitimate delegates
/// return a handful of messages per call.
pub(crate) const MAX_OUTBOUND_MSGS_PER_RUN: usize = 4096;

/// Largest serialized result accepted from one `process()` call.
///
/// Only the top-level message count is checked before decoding. Collections
/// nested inside a message (payloads, contract code and state) are bounded by
/// bytes alone, so the real ceiling on their size is this cap together with
/// the guest's 256 MiB linear memory limit.
pub(crate) const MAX_OUTBOUND_BYTES_PER_RUN: usize = 128 * 1024 * 1024;

/// Most serialized bytes of results kept across all inbound messages of one
/// request. Larger than the per-call cap because `PutContractRequest` carries
/// contract code and state (each up to `MAX_STATE_SIZE`), so several legitimate
/// PUTs in one request must fit.
pub(crate) const MAX_OUTBOUND_BYTES_PER_REQUEST: usize = 256 * 1024 * 1024;

/// Mirror of stdlib's private `DelegateInterfaceResult` layout:
/// `#[repr(C)] { ptr: i64, size: u32 }`. The `descriptor_layout_matches_stdlib`
/// test pins that.
#[repr(C)]
#[derive(Clone, Copy)]
struct DescriptorMirror {
    ptr: i64,
    size: u32,
}

const _: () = assert!(
    std::mem::size_of::<DelegateInterfaceResult>() == std::mem::size_of::<DescriptorMirror>()
);

/// Read the result descriptor the guest's `process()` returned a pointer to.
///
/// `res` is guest-controlled, so it is checked against the linear memory size
/// (with checked arithmetic) and read unaligned, since the guest may return any
/// offset.
fn read_descriptor(
    mem: &freenet_stdlib::memory::WasmLinearMem,
    res: i64,
) -> Result<DescriptorMirror, DelegateExecError> {
    let bad = || {
        DelegateExecError::from(freenet_stdlib::prelude::DelegateError::Other(
            "delegate result descriptor points outside linear memory".into(),
        ))
    };
    let offset = u64::try_from(res).map_err(|_| bad())?;
    let end = offset
        .checked_add(std::mem::size_of::<DescriptorMirror>() as u64)
        .ok_or_else(bad)?;
    if end > mem.size {
        return Err(bad());
    }
    // SAFETY: [offset, offset + size_of::<DescriptorMirror>()) was just checked
    // to lie within the linear memory starting at `start_ptr`; the read is
    // unaligned, so no alignment is assumed. `DescriptorMirror` is plain data
    // for which every bit pattern is valid.
    Ok(unsafe {
        std::ptr::read_unaligned(mem.start_ptr.add(offset as usize) as *const DescriptorMirror)
    })
}

/// Refuse a run whose accumulated results, plus the queue about to be added,
/// exceed the per-request message or byte budget.
pub(crate) fn check_run_budget(
    results: &[OutboundDelegateMsg],
    queue: &VecDeque<OutboundDelegateMsg>,
) -> Result<(), DelegateExecError> {
    use freenet_stdlib::prelude::DelegateError;
    let total = results.len().saturating_add(queue.len());
    if total > MAX_OUTBOUND_MSGS_PER_RUN {
        return Err(DelegateError::Other(format!(
            "per-request message budget exceeded: delegate produced {total} messages in one \
             request, more than the limit of {MAX_OUTBOUND_MSGS_PER_RUN}"
        ))
        .into());
    }
    let bytes = bincode::serialized_size(results)
        .unwrap_or(u64::MAX)
        .saturating_add(
            bincode::serialized_size(&queue.iter().collect::<Vec<_>>()).unwrap_or(u64::MAX),
        );
    if bytes > MAX_OUTBOUND_BYTES_PER_REQUEST as u64 {
        return Err(DelegateError::Other(format!(
            "per-request byte budget exceeded: delegate results of {bytes} bytes in one \
             request exceed the limit of {MAX_OUTBOUND_BYTES_PER_REQUEST}"
        ))
        .into());
    }
    Ok(())
}

fn outbound_context_len(msg: &OutboundDelegateMsg) -> usize {
    match msg {
        OutboundDelegateMsg::ApplicationMessage(m) => m.context.as_ref().len(),
        OutboundDelegateMsg::ContextUpdated(ctx) => ctx.as_ref().len(),
        OutboundDelegateMsg::GetContractRequest(r) => r.context.as_ref().len(),
        OutboundDelegateMsg::PutContractRequest(r) => r.context.as_ref().len(),
        OutboundDelegateMsg::UpdateContractRequest(r) => r.context.as_ref().len(),
        OutboundDelegateMsg::SubscribeContractRequest(r) => r.context.as_ref().len(),
        OutboundDelegateMsg::UnsubscribeContractRequest(r) => r.context.as_ref().len(),
        OutboundDelegateMsg::SendDelegateMessage(m) => m.context.as_ref().len(),
        OutboundDelegateMsg::RequestUserInput(_) => 0,
    }
}

/// Decode the serialized `Result<Vec<OutboundDelegateMsg>, DelegateError>` a
/// delegate returned, refusing it BEFORE allocation if it is too large or
/// claims too many messages, and refusing any outbound context at or above
/// `DelegateContext::MAX_SIZE`.
pub(crate) fn decode_delegate_result(
    serialized: &[u8],
) -> Result<Vec<OutboundDelegateMsg>, DelegateExecError> {
    use freenet_stdlib::prelude::{DelegateContext, DelegateError};
    let refuse = |msg: String| DelegateExecError::from(DelegateError::Other(msg));

    if serialized.len() > MAX_OUTBOUND_BYTES_PER_RUN {
        return Err(refuse(format!(
            "per-call byte limit exceeded: delegate result of {} bytes exceeds the \
             {MAX_OUTBOUND_BYTES_PER_RUN} byte limit",
            serialized.len()
        )));
    }
    // bincode layout of `Result<Vec<_>, _>`: u32 variant tag (0 = Ok), then for
    // Ok a u64 element count. Check the count before the decoder sees it.
    if serialized.len() >= 12 && serialized[..4] == [0, 0, 0, 0] {
        let mut count = [0u8; 8];
        count.copy_from_slice(&serialized[4..12]);
        let count = u64::from_le_bytes(count);
        if count > MAX_OUTBOUND_MSGS_PER_RUN as u64 {
            return Err(refuse(format!(
                "delegate returned {count} messages, more than the limit of \
                 {MAX_OUTBOUND_MSGS_PER_RUN}"
            )));
        }
    }
    let value: Result<Vec<OutboundDelegateMsg>, DelegateError> =
        bincode::deserialize(serialized).map_err(|e| refuse(format!("{e}")))?;
    let msgs = value.map_err(DelegateExecError::from)?;
    for msg in &msgs {
        let ctx_len = outbound_context_len(msg);
        if ctx_len >= DelegateContext::MAX_SIZE {
            return Err(refuse(format!(
                "delegate outbound context of {ctx_len} bytes meets or exceeds the {} byte limit",
                DelegateContext::MAX_SIZE
            )));
        }
    }
    Ok(msgs)
}

/// Drain every message remaining after a terminal arm of `process_outbound`,
/// re-attesting the sender of each unprocessed `SendDelegateMessage` to the
/// real `delegate_key` before pushing it into `results`.
///
/// This exists because a delegate can emit an unprocessed `SendDelegateMessage`
/// queued *behind* a terminal message of any variant (e.g. an
/// `ApplicationMessage`). Every terminal arm ends by draining the remainder of
/// the queue, and each such drain MUST overwrite the attacker-controlled
/// `sender` field — otherwise the target delegate observes a forged
/// `DelegateMessage.sender` (issue #4668; the fix for the `SendDelegateMessage`
/// arm alone was #3282). Centralizing the drain here keeps all terminal arms
/// consistent so a future arm cannot silently reintroduce the blind-drain.
///
/// The contract loop sets `sender` again on every message it delivers (the
/// hop and the reply path in `contract.rs`), from the key of the delegate it
/// ran. That delivery-time assignment is what receivers rely on; this one is
/// kept as a second layer.
///
/// The match lists every `OutboundDelegateMsg` variant exhaustively (rather
/// than a generic passthrough) so that adding a variant to the enum forces a
/// compile-time decision here instead of silently dropping or forwarding it.
fn drain_remaining_with_attestation(
    delegate_key: &DelegateKey,
    outbound_msgs: &mut VecDeque<OutboundDelegateMsg>,
    results: &mut Vec<OutboundDelegateMsg>,
) {
    for remaining in outbound_msgs.drain(..) {
        match remaining {
            OutboundDelegateMsg::ApplicationMessage(mut m) => {
                m.context = freenet_stdlib::prelude::DelegateContext::default();
                results.push(OutboundDelegateMsg::ApplicationMessage(m));
            }
            OutboundDelegateMsg::SendDelegateMessage(mut m) if !m.processed => {
                m.sender = delegate_key.clone();
                results.push(OutboundDelegateMsg::SendDelegateMessage(m));
            }
            msg @ (OutboundDelegateMsg::RequestUserInput(_)
            | OutboundDelegateMsg::ContextUpdated(_)
            | OutboundDelegateMsg::GetContractRequest(_)
            | OutboundDelegateMsg::PutContractRequest(_)
            | OutboundDelegateMsg::UpdateContractRequest(_)
            | OutboundDelegateMsg::SubscribeContractRequest(_)
            | OutboundDelegateMsg::UnsubscribeContractRequest(_)
            | OutboundDelegateMsg::SendDelegateMessage(_)) => results.push(msg),
        }
    }
}

impl Runtime {
    /// Execute the delegate's `process` function with the DelegateCallEnv set up
    /// so that host functions for context and secret access are available.
    ///
    /// Uses RAII guard pattern to ensure cleanup happens even if WASM execution panics.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn exec_inbound_with_env(
        &mut self,
        delegate_key: &DelegateKey,
        params: &Parameters<'_>,
        origin: Option<&MessageOrigin>,
        user_context: Option<&UserSecretContext>,
        msg: &InboundDelegateMsg,
        context: Vec<u8>,
        handle: &InstanceHandle,
        instance_id: i64,
    ) -> RuntimeResult<(Vec<OutboundDelegateMsg>, Vec<u8>)> {
        // Set up the delegate call environment with context, secret store, and
        // contract store access.
        // SAFETY: `self.secret_store` and `self.contract_store` are valid for the
        // duration of the WASM `process()` call below, and the `DelegateEnvGuard`
        // ensures the env is removed from `DELEGATE_ENV` before this function returns.
        // Build the origin_contracts list from the MessageOrigin. Only WebApp
        // attestations grant the receiving delegate access to a contract on
        // behalf of the caller; an inter-delegate caller (Delegate variant)
        // does not propagate contract access — its identity is conveyed only
        // via the `origin` argument forwarded into the WASM `process()` call.
        let origin_contracts = match origin {
            Some(MessageOrigin::WebApp(contract_id)) => vec![*contract_id],
            Some(MessageOrigin::Delegate(_)) | None => Vec::new(),
            // MessageOrigin is `#[non_exhaustive]`; future variants reach
            // this arm because the compiler requires it. Default to "no
            // contract access" (fail closed) AND log a warning so the gap
            // is visible during the PR that adds the new variant — the
            // catch-all should not silently default in production.
            Some(other) => {
                tracing::warn!(
                    delegate_key = %delegate_key,
                    origin = ?other,
                    "Unknown MessageOrigin variant reached fail-closed default; \
                     wasm_runtime::delegate::Runtime::inbound_app_message must \
                     decide explicitly whether this variant grants contract access"
                );
                Vec::new()
            }
        };

        // SAFETY: The `DelegateCallEnv` does not outlive `self`. The raw pointers to
        // `secret_store`, `contract_store`, and `delegate_store` remain valid for the
        // duration of the WASM `process()` call, and are cleaned up via DELEGATE_ENV
        // removal below.
        let env = unsafe {
            DelegateCallEnv::new(
                context,
                &mut self.secret_store,
                &self.contract_store,
                self.state_store_db.clone(),
                delegate_key.clone(),
                &mut self.delegate_store,
                0, // creation_depth: always 0 for top-level calls
                origin_contracts,
                // Clone the connection's user context into the env so the
                // owned `dek_secret` outlives every secret call during this
                // `process()` invocation. The context is read-only here; the
                // delegate cannot mutate or forge it. `None` outside hosted
                // mode keeps secret ops on `SecretScope::Local`.
                user_context.cloned(),
                // This node's created-delegate count, enforcing
                // MAX_CREATED_DELEGATES_PER_NODE across the pool's executors.
                self.created_delegates_count.clone(),
                // This node's attestation map, which a creation by an attested
                // parent extends with the child's inherited origins.
                self.inherited_origins.clone(),
            )
        };

        // HARD check, deliberately not `debug_assert!`: since #5480 this is a
        // MEMORY-SAFETY invariant, not a tidiness one, and it must hold in
        // release builds.
        //
        // A delegate guest now runs on a `spawn_blocking` worker, and on the
        // wall-clock timeout path it KEEPS RUNNING after this function returns
        // (`JoinHandle::abort()` cannot stop a `spawn_blocking` closure). One
        // `RunningInstance` id is shared by every message in a batch (see
        // `interface.rs`), so this insert runs once per message under the SAME
        // id. If an env were inserted while a previous message's guest were
        // still abandoned and running, that guest's `DELEGATE_ENV.get(&id)`
        // would resolve to the NEW env and dereference its raw store pointers
        // while this thread holds `&mut` to the very same stores -- aliasing UB
        // across two threads.
        //
        // Today the batch loop aborts on the first error, so this is
        // unreachable. That is an accident of control flow, not a guarantee: an
        // edit making the loop error-tolerant ("collect errors and continue",
        // "retry the message") would silently reintroduce it. Fail closed so
        // such an edit gets an error instead of undefined behaviour.
        //
        // BOTH halves are needed, and `DELEGATE_ENV` alone is the WRONG test.
        // `DelegateEnvGuard::drop` removes the env on every exit path of this
        // function INCLUDING the wall-clock-timeout `Err`, so by the time a
        // caller sees that error the entry is already gone while the guest is
        // still running on an abandoned blocking thread. `contains_key` asks
        // "is an env registered"; the question that matters is "is a guest
        // running", and those diverged the moment the guest could outlive the
        // call. `LIVE_DELEGATE_GUESTS` answers the second one — without it this
        // check would read false in precisely the scenario its own comment
        // above describes.
        if DELEGATE_ENV.contains_key(&instance_id) || LIVE_DELEGATE_GUESTS.contains(&instance_id) {
            return Err(anyhow::anyhow!(
                "delegate instance {instance_id} is already active (env registered, or a \
                 guest still running on an abandoned blocking thread); refusing to \
                 re-enter it (#5480)"
            )
            .into());
        }

        DELEGATE_ENV.insert(instance_id, DelegateEnvSlot::new(env));
        CURRENT_DELEGATE_INSTANCE.with(|c| c.set(instance_id));

        // Create RAII guard to ensure cleanup on all exit paths (including panic)
        let _guard = DelegateEnvGuard::new(instance_id);

        // Execute the WASM process function.
        let result = self.exec_inbound(params, origin, msg, handle);

        // Propagate the error BEFORE reading the context back. The `?` is
        // deliberately ahead of the read, not behind it (#5480).
        //
        // On the wall-clock-timeout path this thread returns while the guest is
        // STILL RUNNING on an abandoned blocking-pool thread, because
        // `JoinHandle::abort()` cannot stop a `spawn_blocking` closure. Reading
        // `context` here would therefore be a genuinely concurrent access to a
        // field the abandoned guest can still write through `context_write`.
        //
        // That IS a data race if the read happens above the `?`, and it became
        // one in #5593: `context` is now a `RefCell<Vec<u8>>` and
        // `context_write` mutates it through `DELEGATE_ENV.get` -- a shard READ
        // lock -- plus `borrow_mut()`. Shard read locks are SHARED, so nothing
        // separates the two threads any more. `RefCell`'s borrow flag is a
        // non-atomic `Cell<isize>`, so its own runtime check cannot detect the
        // overlap; and `to_vec()` reallocating the `Vec` while `clone()` reads
        // it is a use-after-free of the old buffer. `RefCell` is `!Sync`, but
        // the `unsafe impl Sync for DelegateCallEnv` overrides that, so the
        // compiler says nothing and there is no `unsafe` at either edit site.
        //
        // Before #5593 the mutator took `get_mut`, a shard WRITE lock, and the
        // ordering here did not matter. That was one call site's habit rather
        // than an invariant, which is exactly why it stopped holding. Do not
        // restore the habit as the defence; keep the read below the `?`.
        //
        // The read is pure waste on every error path regardless: `result?` used
        // to discard it a line later. Skipping it costs nothing, removes the
        // only concurrent touch of the env from this thread, and lets the
        // SAFETY argument rest on "the guest thread alone reaches the env"
        // rather than on a per-field exception.
        let outbound = result?;

        // #5857: a secret read that failed for a reason other than the secret
        // being absent poisoned this call. The guest may have taken it for
        // absence (every stdlib guest to date does), so its answer cannot be
        // trusted. Fail the whole call: a frozen delegate then becomes loud
        // with no change to its code, and the caller can retry. Checked here,
        // after the guest has finished, so the env is read by one thread only.
        if let Some(failure) = DELEGATE_ENV
            .get(&instance_id)
            .and_then(|env| env.secret_read_failure())
        {
            return Err(
                DelegateExecError::from(freenet_stdlib::prelude::DelegateError::Other(format!(
                    "delegate secret storage read failed (not a missing secret); \
                     the call was aborted so it cannot be mistaken for an empty \
                     store, retry it: {failure}"
                )))
                .into(),
            );
        }

        // Reached only on success, which means `execute_wasm_blocking` received
        // the guest's result. The job sends that result only after the guest
        // closure has returned and dropped its captures, so the guest has
        // finished and nothing else can be touching the env. (It no longer
        // joins the blocking thread on the multi-thread path; the send-after-
        // return ordering is what carries this, see the send site in
        // `execute_wasm_blocking`.)
        let updated_context = DELEGATE_ENV
            .get(&instance_id)
            .map(|env| env.context.borrow().clone())
            .unwrap_or_default();

        Ok((outbound, updated_context))
    }

    pub(super) fn exec_inbound(
        &mut self,
        params: &Parameters<'_>,
        origin: Option<&MessageOrigin>,
        msg: &InboundDelegateMsg,
        handle: &InstanceHandle,
    ) -> RuntimeResult<Vec<OutboundDelegateMsg>> {
        let param_buf_ptr = {
            let mut param_buf = self.init_buf(handle, params)?;
            param_buf.write(params)?;
            param_buf.ptr()
        };
        let origin_buf_ptr = {
            let bytes = match origin {
                Some(o) => bincode::serialize(o)?,
                None => Vec::new(),
            };
            let mut origin_buf = self.init_buf(handle, &bytes)?;
            origin_buf.write(bytes)?;
            origin_buf.ptr()
        };
        let msg_ptr = {
            let msg = bincode::serialize(msg)?;
            let mut msg_buf = self.init_buf(handle, &msg)?;
            msg_buf.write(msg)?;
            msg_buf.ptr()
        };
        let inbound_msg_name = match msg {
            InboundDelegateMsg::ApplicationMessage(_) => "ApplicationMessage",
            InboundDelegateMsg::UserResponse(_) => "UserResponse",
            InboundDelegateMsg::GetContractResponse(_) => "GetContractResponse",
            InboundDelegateMsg::PutContractResponse(_) => "PutContractResponse",
            InboundDelegateMsg::UpdateContractResponse(_) => "UpdateContractResponse",
            InboundDelegateMsg::SubscribeContractResponse(_) => "SubscribeContractResponse",
            InboundDelegateMsg::ContractNotification(_) => "ContractNotification",
            InboundDelegateMsg::DelegateMessage(_) => "DelegateMessage",
            // Appended in stdlib 0.10.0.
            InboundDelegateMsg::UnsubscribeContractResponse(_) => "UnsubscribeContractResponse",
            InboundDelegateMsg::WakeupFired { .. } => "WakeupFired",
            // Appended in stdlib 0.12.0.
            InboundDelegateMsg::Lifecycle(_) => "Lifecycle",
            // `InboundDelegateMsg` is `#[non_exhaustive]` (stdlib 0.6.0+).
            // Future variants land here for tracing only — they still flow
            // through the wasm boundary as raw bincode below; classifying
            // them as "Unknown" affects logs only, not delivery.
            _ => "Unknown",
        };
        tracing::debug!(inbound_msg_name, "Calling delegate with inbound message");

        let res = self.engine.call_3i64(
            handle,
            "process",
            param_buf_ptr as i64,
            origin_buf_ptr as i64,
            msg_ptr as i64,
        )?;

        let linear_mem = self.linear_mem(handle)?;
        let descriptor = read_descriptor(&linear_mem, res)?;
        let (data_ptr, data_len) = (descriptor.ptr, descriptor.size);
        // The descriptor is guest-controlled: check the range it names lies
        // inside linear memory before building a slice over it.
        let end = u64::try_from(data_ptr)
            .ok()
            .and_then(|p| p.checked_add(u64::from(data_len)));
        if data_ptr < 0 || end.is_none_or(|e| e > linear_mem.size) {
            return Err(
                DelegateExecError::from(freenet_stdlib::prelude::DelegateError::Other(
                    "delegate result descriptor points outside linear memory".into(),
                ))
                .into(),
            );
        }
        // SAFETY: the range [data_ptr, data_ptr + data_len) was just checked to
        // lie within the live linear memory starting at `start_ptr`.
        let serialized = unsafe {
            std::slice::from_raw_parts(
                linear_mem.start_ptr.add(data_ptr as usize),
                data_len as usize,
            )
        };
        let outbound = decode_delegate_result(serialized)?;
        self.log_delegate_exec_result(inbound_msg_name, &outbound);
        Ok(outbound)
    }

    pub(super) fn log_delegate_exec_result(
        &self,
        inbound_msg_name: &str,
        outbound: &[OutboundDelegateMsg],
    ) {
        if tracing::enabled!(tracing::Level::DEBUG) {
            let outbound_message_names = outbound
                .iter()
                .map(|m| match m {
                    OutboundDelegateMsg::ApplicationMessage(am) => format!(
                        "ApplicationMessage(payload_len={}, processed={}, context_len={})",
                        am.payload.len(),
                        am.processed,
                        am.context.as_ref().len()
                    ),
                    OutboundDelegateMsg::RequestUserInput(_) => "RequestUserInput".to_string(),
                    OutboundDelegateMsg::ContextUpdated(_) => "ContextUpdated".to_string(),
                    OutboundDelegateMsg::GetContractRequest(req) => {
                        format!("GetContractRequest(contract={})", req.contract_id)
                    }
                    OutboundDelegateMsg::PutContractRequest(req) => {
                        format!("PutContractRequest(contract={})", req.contract.key())
                    }
                    OutboundDelegateMsg::UpdateContractRequest(req) => {
                        format!("UpdateContractRequest(contract={})", req.contract_id)
                    }
                    OutboundDelegateMsg::SubscribeContractRequest(req) => {
                        format!("SubscribeContractRequest(contract={})", req.contract_id)
                    }
                    OutboundDelegateMsg::UnsubscribeContractRequest(req) => {
                        format!("UnsubscribeContractRequest(contract={})", req.contract_id)
                    }
                    OutboundDelegateMsg::SendDelegateMessage(msg) => {
                        format!(
                            "SendDelegateMessage(target={}, payload_len={})",
                            msg.target,
                            msg.payload.len()
                        )
                    }
                })
                .collect::<Vec<String>>()
                .join(", ");
            tracing::debug!(
                inbound_msg_name,
                outbound_message_names,
                "Delegate returned outbound messages"
            );
        } else {
            tracing::debug!(
                inbound_msg_name,
                outbound_len = outbound.len(),
                "Delegate returned outbound messages"
            );
        }
    }

    pub(super) fn log_process_outbound_entry(
        &self,
        delegate_key: &DelegateKey,
        origin: Option<&MessageOrigin>,
        outbound_msgs: &VecDeque<OutboundDelegateMsg>,
    ) {
        tracing::debug!(
            delegate_key = ?delegate_key,
            ?origin,
            outbound_msgs_len = outbound_msgs.len(),
            outbound_msg_details = debug(if tracing::enabled!(tracing::Level::DEBUG) {
                outbound_msgs.iter().map(|msg| {
                    match msg {
                        OutboundDelegateMsg::ApplicationMessage(m) => format!("AppMsg(payload_len={})", m.payload.len()),
                        OutboundDelegateMsg::RequestUserInput(_) => "UserInputReq".to_string(),
                        OutboundDelegateMsg::ContextUpdated(_) => "ContextUpdate".to_string(),
                        OutboundDelegateMsg::GetContractRequest(r) => format!("GetContractReq({})", r.contract_id),
                        OutboundDelegateMsg::PutContractRequest(r) => format!("PutContractReq({})", r.contract.key()),
                        OutboundDelegateMsg::UpdateContractRequest(r) => format!("UpdateContractReq({})", r.contract_id),
                        OutboundDelegateMsg::SubscribeContractRequest(r) => format!("SubscribeContractReq({})", r.contract_id),
                        OutboundDelegateMsg::UnsubscribeContractRequest(r) => format!("UnsubscribeContractReq({})", r.contract_id),
                        OutboundDelegateMsg::SendDelegateMessage(m) => format!("SendDelegateMsg(target={})", m.target),
                    }
                }).collect::<Vec<_>>()
            } else {
                Vec::new()
            }),
            "process_outbound called"
        );
    }

    /// Process outbound messages from a delegate.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn process_outbound(
        &mut self,
        delegate_key: &DelegateKey,
        _handle: &InstanceHandle,
        _instance_id: i64,
        _params: &Parameters<'_>,
        origin: Option<&MessageOrigin>,
        outbound_msgs: &mut VecDeque<OutboundDelegateMsg>,
        context: &mut Vec<u8>,
        results: &mut Vec<OutboundDelegateMsg>,
    ) -> RuntimeResult<()> {
        self.log_process_outbound_entry(delegate_key, origin, outbound_msgs);

        // `results` is shared by every inbound message of the request, so bound
        // it here: the queue is about to be moved into it.
        check_run_budget(results, outbound_msgs)?;

        while let Some(outbound) = outbound_msgs.pop_front() {
            match outbound {
                OutboundDelegateMsg::ApplicationMessage(mut msg) => {
                    tracing::debug!(
                        payload_len = msg.payload.len(),
                        processed = msg.processed,
                        "Adding ApplicationMessage to results"
                    );
                    msg.context = freenet_stdlib::prelude::DelegateContext::default();
                    results.push(OutboundDelegateMsg::ApplicationMessage(msg));
                    drain_remaining_with_attestation(delegate_key, outbound_msgs, results);
                    break;
                }

                OutboundDelegateMsg::RequestUserInput(req) => {
                    tracing::debug!(
                        request_id = req.request_id,
                        "Passing RequestUserInput to executor for user prompting"
                    );
                    results.push(OutboundDelegateMsg::RequestUserInput(req));
                    drain_remaining_with_attestation(delegate_key, outbound_msgs, results);
                    break;
                }

                OutboundDelegateMsg::ContextUpdated(new_context) => {
                    replace_context_bounded(delegate_key, context, new_context.as_ref());
                }
                OutboundDelegateMsg::GetContractRequest(req) if !req.processed => {
                    tracing::debug!(
                        contract_id = %req.contract_id,
                        "Passing GetContractRequest to executor for async handling"
                    );
                    results.push(OutboundDelegateMsg::GetContractRequest(req));
                    drain_remaining_with_attestation(delegate_key, outbound_msgs, results);
                    break;
                }
                OutboundDelegateMsg::GetContractRequest(GetContractRequest {
                    context: ctx,
                    ..
                }) => {
                    tracing::debug!("GetContractRequest processed");
                    replace_context_bounded(delegate_key, context, ctx.as_ref());
                }
                OutboundDelegateMsg::PutContractRequest(req) if !req.processed => {
                    tracing::debug!(
                        contract = %req.contract.key(),
                        "Passing PutContractRequest to executor for async handling"
                    );
                    results.push(OutboundDelegateMsg::PutContractRequest(req));
                    drain_remaining_with_attestation(delegate_key, outbound_msgs, results);
                    break;
                }
                OutboundDelegateMsg::PutContractRequest(PutContractRequest {
                    context: ctx,
                    ..
                }) => {
                    tracing::debug!("PutContractRequest processed");
                    replace_context_bounded(delegate_key, context, ctx.as_ref());
                }
                OutboundDelegateMsg::UpdateContractRequest(req) if !req.processed => {
                    tracing::debug!(
                        contract_id = %req.contract_id,
                        "Passing UpdateContractRequest to executor for async handling"
                    );
                    results.push(OutboundDelegateMsg::UpdateContractRequest(req));
                    drain_remaining_with_attestation(delegate_key, outbound_msgs, results);
                    break;
                }
                OutboundDelegateMsg::UpdateContractRequest(UpdateContractRequest {
                    context: ctx,
                    ..
                }) => {
                    tracing::debug!("UpdateContractRequest processed");
                    replace_context_bounded(delegate_key, context, ctx.as_ref());
                }
                OutboundDelegateMsg::SubscribeContractRequest(req) if !req.processed => {
                    tracing::debug!(
                        contract_id = %req.contract_id,
                        "Passing SubscribeContractRequest to executor for async handling"
                    );
                    results.push(OutboundDelegateMsg::SubscribeContractRequest(req));
                    drain_remaining_with_attestation(delegate_key, outbound_msgs, results);
                    break;
                }
                OutboundDelegateMsg::SubscribeContractRequest(SubscribeContractRequest {
                    context: ctx,
                    ..
                }) => {
                    tracing::debug!("SubscribeContractRequest processed");
                    replace_context_bounded(delegate_key, context, ctx.as_ref());
                }
                // freenet-stdlib 0.10.0 added this variant (freenet/freenet-stdlib#98);
                // core has no unsubscribe path behind it yet (tracked in #5600).
                // Fail LOUDLY rather than drop it: silently swallowing the
                // request would leave the delegate blocked forever on an
                // `UnsubscribeContractResponse` that no one is going to send,
                // and would make "unsubscribed" look successful while the
                // subscription is still live.
                OutboundDelegateMsg::UnsubscribeContractRequest(req) => {
                    tracing::warn!(
                        delegate_key = %delegate_key,
                        contract_id = %req.contract_id,
                        "Delegate requested UnsubscribeContractRequest, which this node does not \
                         implement yet (see #5600); failing the delegate execution"
                    );
                    return Err(DelegateExecError::UnexpectedMessage(
                        "UnsubscribeContractRequest is not implemented by this node yet (#5600)",
                    )
                    .into());
                }

                OutboundDelegateMsg::SendDelegateMessage(mut msg) if !msg.processed => {
                    tracing::debug!(
                        target_delegate = %msg.target,
                        "Passing SendDelegateMessage to executor for delivery"
                    );
                    // Sender attestation: overwrite sender with the actual delegate
                    // key. The contract loop sets it again on delivery, and that is
                    // the layer receivers rely on (see
                    // `drain_remaining_with_attestation`).
                    msg.sender = delegate_key.clone();
                    results.push(OutboundDelegateMsg::SendDelegateMessage(msg));
                    // Attest any remaining SendDelegateMessage variants to prevent
                    // spoofing via drain bypass (see PR #3282 review, issue #4668).
                    drain_remaining_with_attestation(delegate_key, outbound_msgs, results);
                    break;
                }
                OutboundDelegateMsg::SendDelegateMessage(DelegateMessage {
                    context: ctx, ..
                }) => {
                    tracing::debug!("SendDelegateMessage processed");
                    replace_context_bounded(delegate_key, context, ctx.as_ref());
                }
            }
        }
        Ok(())
    }
}

/// Replaces `context` with `next` if it strictly fits under
/// `DelegateContext::MAX_SIZE`; otherwise clears `context` so a subsequent
/// `DelegateContext::new` call within the same batch or on a later call cannot
/// panic.
fn replace_context_bounded(delegate_key: &DelegateKey, context: &mut Vec<u8>, next: &[u8]) {
    if next.len() < freenet_stdlib::prelude::DelegateContext::MAX_SIZE {
        // avoid alloc churn: buffer reuse instead of to_vec
        context.clear();
        context.extend_from_slice(next);
    } else {
        tracing::warn!(
            delegate_key = %delegate_key,
            bytes = next.len(),
            max = freenet_stdlib::prelude::DelegateContext::MAX_SIZE,
            "Delegate outbound context met or exceeded DelegateContext::MAX_SIZE; dropping context"
        );
        context.clear();
    }
}

#[cfg(test)]
mod bound_tests {
    use super::*;
    use freenet_stdlib::prelude::{DelegateContext, DelegateError};

    fn encode(n: usize) -> Vec<u8> {
        let msgs: Vec<OutboundDelegateMsg> = (0..n)
            .map(|_| OutboundDelegateMsg::ContextUpdated(DelegateContext::default()))
            .collect();
        bincode::serialize(&Ok::<_, DelegateError>(msgs)).unwrap()
    }

    #[test]
    fn under_the_cap_decodes() {
        let out = decode_delegate_result(&encode(MAX_OUTBOUND_MSGS_PER_RUN)).unwrap();
        assert_eq!(out.len(), MAX_OUTBOUND_MSGS_PER_RUN);
    }

    #[test]
    fn over_the_cap_is_refused() {
        let err = decode_delegate_result(&encode(MAX_OUTBOUND_MSGS_PER_RUN + 1)).unwrap_err();
        assert!(err.to_string().contains("more than the limit"), "{err}");
    }

    #[test]
    fn huge_claimed_count_is_refused_without_allocating() {
        let mut bytes = vec![0u8; 4];
        bytes.extend_from_slice(&u64::MAX.to_le_bytes());
        // Pad so that decoding would not hit EOF before reaching the element
        // count: only the pre-check can produce the count-limit error.
        bytes.extend_from_slice(&[0u8; 64]);
        let err = decode_delegate_result(&bytes).unwrap_err();
        assert!(err.to_string().contains("more than the limit"), "{err}");
    }

    #[test]
    fn guest_error_result_is_returned_bounded() {
        let big = "e".repeat(5_000_000);
        let bytes = bincode::serialize(&Err::<Vec<OutboundDelegateMsg>, _>(DelegateError::Other(
            big,
        )))
        .unwrap();
        let err = decode_delegate_result(&bytes).unwrap_err();
        assert!(err.to_string().len() < 2048);
    }

    #[test]
    fn request_budget_counts_results_and_queue() {
        let mk = |n| -> Vec<OutboundDelegateMsg> {
            (0..n)
                .map(|_| OutboundDelegateMsg::ContextUpdated(DelegateContext::default()))
                .collect()
        };
        let half = MAX_OUTBOUND_MSGS_PER_RUN / 2;
        let ok_queue: VecDeque<_> = mk(half).into();
        assert!(check_run_budget(&mk(half), &ok_queue).is_ok());
        let big_queue: VecDeque<_> = mk(half + 1).into();
        let err = check_run_budget(&mk(half), &big_queue).unwrap_err();
        assert!(
            err.to_string().contains("per-request message budget"),
            "{err}"
        );
    }

    #[test]
    fn replace_context_bounded_drops_at_and_above_max_size() {
        let key = DelegateKey::new(
            [1u8; 32],
            freenet_stdlib::prelude::CodeHash::from_code(b"test-delegate"),
        );
        let mut ctx = b"initial".to_vec();

        let max_valid = vec![0xAB; DelegateContext::MAX_SIZE - 1];
        replace_context_bounded(&key, &mut ctx, &max_valid);
        assert_eq!(ctx.len(), DelegateContext::MAX_SIZE - 1);

        let at_limit = vec![0xCD; DelegateContext::MAX_SIZE];
        replace_context_bounded(&key, &mut ctx, &at_limit);
        assert!(ctx.is_empty(), "MAX_SIZE must be dropped");

        replace_context_bounded(&key, &mut ctx, b"ok");
        assert_eq!(ctx, b"ok");

        let over_limit = vec![0xEF; DelegateContext::MAX_SIZE + 1];
        replace_context_bounded(&key, &mut ctx, &over_limit);
        assert!(ctx.is_empty(), "MAX_SIZE + 1 must be dropped");
    }

    #[test]
    fn decode_delegate_result_rejects_oversize_outbound_context() {
        // Forge a raw bincode `Ok(vec![OutboundDelegateMsg::ContextUpdated(bytes)])`
        // bypassing `DelegateContext::new`'s length assertion.
        // Layout: Result::Ok (u32 = 0), Vec len (u64 = 1),
        // OutboundDelegateMsg::ContextUpdated tag (u32 = 2), Vec<u8> len (u64), bytes.
        let encode_context_updated = |len: usize| -> Vec<u8> {
            let mut out = Vec::with_capacity(24 + len);
            out.extend_from_slice(&0u32.to_le_bytes()); // Result::Ok
            out.extend_from_slice(&1u64.to_le_bytes()); // Vec len = 1
            out.extend_from_slice(&2u32.to_le_bytes()); // ContextUpdated discriminant
            out.extend_from_slice(&(len as u64).to_le_bytes());
            out.resize(out.len() + len, 0x42);
            out
        };

        let ok = decode_delegate_result(&encode_context_updated(DelegateContext::MAX_SIZE - 1))
            .expect("MAX_SIZE - 1 context must decode");
        assert_eq!(ok.len(), 1);
        assert_eq!(outbound_context_len(&ok[0]), DelegateContext::MAX_SIZE - 1);

        for bad_len in [DelegateContext::MAX_SIZE, DelegateContext::MAX_SIZE + 1] {
            let err = decode_delegate_result(&encode_context_updated(bad_len))
                .expect_err("context >= MAX_SIZE must be rejected");
            assert!(
                err.to_string().contains("meets or exceeds"),
                "unexpected error for {bad_len}: {err}"
            );
        }
    }

    fn forge_delegate_context(len: usize) -> DelegateContext {
        let raw = bincode::serialize(&vec![0x5Au8; len]).expect("serialize raw vec");
        bincode::deserialize(&raw).expect("deserialize forged DelegateContext")
    }

    #[test]
    fn decode_delegate_result_checks_every_outbound_variant_at_max_size() {
        use freenet_stdlib::prelude::{
            ApplicationMessage, ClientResponse, CodeHash, ContractCode, ContractContainer,
            ContractInstanceId, ContractWasmAPIVersion, DelegateMessage, GetContractRequest,
            Parameters, PutContractRequest, RelatedContracts, SubscribeContractRequest,
            UnsubscribeContractRequest, UpdateContractRequest, UpdateData, UserInputRequest,
            WrappedContract, WrappedState,
        };

        let contract_id = ContractInstanceId::new([0x11; 32]);
        let contract = ContractContainer::from(ContractWasmAPIVersion::V1(WrappedContract::new(
            std::sync::Arc::new(ContractCode::from(b"wasm".to_vec())),
            Parameters::from(Vec::new()),
        )));
        let sender = DelegateKey::new([1u8; 32], CodeHash::from_code(b"sender"));
        let target = DelegateKey::new([2u8; 32], CodeHash::from_code(b"target"));

        let build_variants = |len: usize| -> Vec<(&'static str, OutboundDelegateMsg)> {
            let ctx = || forge_delegate_context(len);
            let mut app_msg = ApplicationMessage::new(b"hi".to_vec());
            app_msg.context = ctx();
            let mut dm = DelegateMessage::new(target.clone(), sender.clone(), b"body".to_vec());
            dm.context = ctx();
            vec![
                (
                    "ApplicationMessage",
                    OutboundDelegateMsg::ApplicationMessage(app_msg),
                ),
                ("ContextUpdated", OutboundDelegateMsg::ContextUpdated(ctx())),
                (
                    "GetContractRequest",
                    OutboundDelegateMsg::GetContractRequest(GetContractRequest {
                        contract_id,
                        context: ctx(),
                        processed: false,
                    }),
                ),
                (
                    "PutContractRequest",
                    OutboundDelegateMsg::PutContractRequest(PutContractRequest {
                        contract: contract.clone(),
                        state: WrappedState::new(b"s".to_vec()),
                        related_contracts: RelatedContracts::default(),
                        context: ctx(),
                        processed: false,
                    }),
                ),
                (
                    "UpdateContractRequest",
                    OutboundDelegateMsg::UpdateContractRequest(UpdateContractRequest {
                        contract_id,
                        update: UpdateData::State(freenet_stdlib::prelude::State::from(
                            b"u".to_vec(),
                        )),
                        context: ctx(),
                        processed: false,
                    }),
                ),
                (
                    "SubscribeContractRequest",
                    OutboundDelegateMsg::SubscribeContractRequest(SubscribeContractRequest {
                        contract_id,
                        context: ctx(),
                        processed: false,
                    }),
                ),
                (
                    "UnsubscribeContractRequest",
                    OutboundDelegateMsg::UnsubscribeContractRequest(UnsubscribeContractRequest {
                        contract_id,
                        context: ctx(),
                        processed: false,
                    }),
                ),
                (
                    "SendDelegateMessage",
                    OutboundDelegateMsg::SendDelegateMessage(dm),
                ),
            ]
        };

        for (name, msg) in build_variants(DelegateContext::MAX_SIZE - 1) {
            let encoded = bincode::serialize(&Ok::<_, DelegateError>(vec![msg]))
                .expect("serialize ok variant");
            let decoded = decode_delegate_result(&encoded)
                .unwrap_or_else(|e| panic!("{name} at MAX_SIZE - 1 must decode, got: {e}"));
            assert_eq!(decoded.len(), 1);
            assert_eq!(
                outbound_context_len(&decoded[0]),
                DelegateContext::MAX_SIZE - 1
            );
        }

        for (name, msg) in build_variants(DelegateContext::MAX_SIZE) {
            let encoded = bincode::serialize(&Ok::<_, DelegateError>(vec![msg]))
                .expect("serialize oversize variant");
            let Err(err) = decode_delegate_result(&encoded) else {
                panic!("{name} at MAX_SIZE must be rejected");
            };
            assert!(
                err.to_string().contains("meets or exceeds"),
                "unexpected error for {name}: {err}"
            );
        }

        // RequestUserInput has no context field and must decode cleanly.
        let ui_msg = OutboundDelegateMsg::RequestUserInput(UserInputRequest {
            request_id: 1,
            message: freenet_stdlib::prelude::NotificationMessage::try_from(&serde_json::json!({
                "message": "allow?"
            }))
            .expect("notification message"),
            responses: vec![ClientResponse::new(b"ok".to_vec())],
        });
        let encoded_ui = bincode::serialize(&Ok::<_, DelegateError>(vec![ui_msg]))
            .expect("serialize RequestUserInput");
        let decoded_ui = decode_delegate_result(&encoded_ui).expect("RequestUserInput must decode");
        assert_eq!(outbound_context_len(&decoded_ui[0]), 0);
    }

    #[test]
    fn drain_remaining_strips_application_message_context() {
        let key = DelegateKey::new(
            [2u8; 32],
            freenet_stdlib::prelude::CodeHash::from_code(b"test-delegate"),
        );
        let msg = freenet_stdlib::prelude::ApplicationMessage::new(b"hi".to_vec())
            .with_context(DelegateContext::new(b"secret-ctx".to_vec()));
        let mut queue = VecDeque::from(vec![OutboundDelegateMsg::ApplicationMessage(msg)]);
        let mut results = Vec::new();
        drain_remaining_with_attestation(&key, &mut queue, &mut results);
        assert_eq!(results.len(), 1);
        let OutboundDelegateMsg::ApplicationMessage(drained) = &results[0] else {
            panic!("expected ApplicationMessage, got {:?}", results[0]);
        };
        assert!(drained.context.as_ref().is_empty());
    }

    #[test]
    fn descriptor_layout_matches_stdlib() {
        let serialized_len;
        let d: DelegateInterfaceResult = {
            let r: Result<Vec<OutboundDelegateMsg>, DelegateError> = Ok(vec![]);
            serialized_len = bincode::serialized_size(&r).unwrap() as u32;
            r.into()
        };
        // SAFETY: sizes are equal (const-asserted above); both are `repr(C)`.
        let m =
            unsafe { std::mem::transmute_copy::<DelegateInterfaceResult, DescriptorMirror>(&d) };
        assert_ne!(m.ptr, 0);
        assert_eq!(m.size, serialized_len);
    }

    fn mem_over(buf: &[u8]) -> freenet_stdlib::memory::WasmLinearMem {
        // SAFETY: `buf` outlives the returned view within each test.
        unsafe { freenet_stdlib::memory::WasmLinearMem::new(buf.as_ptr(), buf.len() as u64) }
    }

    #[test]
    fn descriptor_out_of_range_is_refused() {
        let buf = vec![0u8; 64];
        let mem = mem_over(&buf);
        for res in [-1i64, i64::MIN, 1 << 40, i64::MAX, 64, 64 - 11] {
            let err = read_descriptor(&mem, res).err().expect("must be refused");
            assert!(
                err.to_string().contains("outside linear memory"),
                "{res}: {err}"
            );
        }
    }

    #[test]
    fn unaligned_descriptor_is_read() {
        let mut buf = vec![0u8; 64];
        let (ptr, size) = (0x0102_0304_0506_0708i64, 0x0a0b_0c0du32);
        // Offset 3 is misaligned for an i64.
        buf[3..11].copy_from_slice(&ptr.to_ne_bytes());
        buf[11..15].copy_from_slice(&size.to_ne_bytes());
        let d = read_descriptor(&mem_over(&buf), 3).unwrap();
        assert_eq!((d.ptr, d.size), (ptr, size));
    }
}

#[cfg(test)]
mod pins {
    /// Bound `exec_inbound_with_env`'s body, failing closed if the window is
    /// truncated.
    ///
    /// Shared by the pins below so they cannot drift apart, and so a truncated
    /// window fails ONE place loudly rather than making each pin vacuous
    /// independently. A "must be present" lookup over a shortened window misses
    /// and reports the property violated; a "must be absent" one passes over
    /// nothing. Both are wrong, and balanced braces is the cheap structural
    /// check that catches either.
    fn scrape_exec_inbound_with_env(src: &str) -> &str {
        let start = src
            .find("fn exec_inbound_with_env(")
            .expect("`exec_inbound_with_env` not found — this pin has drifted");
        // Bound at the next method so a later occurrence cannot satisfy an
        // assertion about this one.
        let rest = &src[start..];
        let end = ["\n    pub(super) fn ", "\n    fn ", "\n}"]
            .iter()
            .filter_map(|needle| rest.find(needle))
            .min()
            .map(|off| start + off)
            .unwrap_or(src.len());
        let body = &src[start..end];

        let opens = body.matches('{').count();
        let closes = body.matches('}').count();
        assert_eq!(
            opens, closes,
            "`exec_inbound_with_env`: scraped window is truncated ({opens} `{{` vs \
             {closes} `}}`), so any pin over it is unreliable. Widen the end \
             delimiters; do NOT delete the check."
        );

        body
    }

    /// Source-scrape pin (#5480): in `exec_inbound_with_env`, the `?` that
    /// propagates the call's result MUST come BEFORE the `context` read-back.
    ///
    /// This is an ordering the compiler cannot enforce and that reads as a
    /// harmless rearrangement. It is not. On the wall-clock-timeout path the
    /// creating thread returns while the guest is still running on an abandoned
    /// `spawn_blocking` thread, so a read placed above the `?` runs concurrently
    /// with `native_api`'s `context_write`. Since #5593 both sides take only a
    /// SHARED `DELEGATE_ENV.get` and reach the `Vec` through a `RefCell`, whose
    /// borrow flag is a non-atomic `Cell<isize>` — a data race that `RefCell`'s
    /// own check cannot detect, that `!Sync` would normally catch, and that the
    /// `unsafe impl Sync for DelegateCallEnv` suppresses. Neither edit site
    /// needs `unsafe`, so nothing else would flag the change.
    ///
    /// Below the `?` the read is reached only on success, which means
    /// `execute_wasm_blocking` received the guest's result, which the job sends
    /// only after the guest closure has returned: the guest is provably
    /// finished.
    /// Source-scrape pin (#5480 review): `DelegateEnvGuard` must be constructed
    /// as a LOCAL of `exec_inbound_with_env`.
    ///
    /// This is the fact that makes the merged #5554 safe, and until this pin
    /// nothing checked it. #5554 parks delegates off the serial
    /// `contract_handling` loop, so a delegate's round trip can span two loop
    /// iterations. When #5554 merged, the serial loop was the only thing
    /// guaranteeing one `process()` per delegate. Since the delegate lane
    /// (`contract::delegate_lane`) two tasks start delegate runs, and that
    /// guarantee is now held by the delegate executor's lock
    /// (`PooledDelegateRunner`, one `process()` node-wide at a time) plus
    /// `DelegateGate` (no run of a delegate interleaved with its own
    /// round-trip, between the lane and the loop). What keeps it sound at this
    /// level is that the guard drops HERE, inside this function, so
    /// `DELEGATE_ENV` is cleared before the `Err` reaches
    /// `inbound_app_message`, before `DelegateRunOutcome::Failed`, and
    /// therefore before a park can release a queued run for the same delegate,
    /// and before the delegate executor's lock is released to the next caller,
    /// which may be the lane or the loop.
    ///
    /// The realistic regression is not deletion but HOISTING: moving the guard
    /// up into `inbound_app_message` so one guard spans the whole batch reads
    /// like an efficiency win — one insert/remove per batch instead of per
    /// message — and would put an abandoned guest's writes back within reach of
    /// a queued run.
    ///
    /// `LIVE_DELEGATE_GUESTS` does NOT cover this. It is keyed by instance id,
    /// and a fresh run for the same delegate gets a fresh `RunningInstance` with
    /// a fresh id, so the set never observes the overlap. The scope of one local
    /// variable is the whole protection.
    #[test]
    fn the_env_guard_is_constructed_inside_exec_inbound_with_env() {
        let src = include_str!("execution.rs");
        let body = scrape_exec_inbound_with_env(src);

        assert!(
            body.contains("let _guard = DelegateEnvGuard::new(instance_id);"),
            "`exec_inbound_with_env` must construct its `DelegateEnvGuard` \
             itself. If this guard has been hoisted into `inbound_app_message` \
             so one covers a whole batch, the env now outlives the call that \
             created it and #5554's park can release a queued run for the same \
             delegate while an abandoned guest is still writing (#5480, #5554)"
        );

        // The construction must also precede the guest call it protects —
        // present but below `exec_inbound` would clean up an env that was never
        // guarded during execution.
        let guard = body
            .find("let _guard = DelegateEnvGuard::new(instance_id);")
            .expect("checked above");
        let call = body
            .find("self.exec_inbound(")
            .expect("`exec_inbound_with_env` must call `exec_inbound`");
        assert!(
            guard < call,
            "the `DelegateEnvGuard` must be constructed BEFORE `exec_inbound`, \
             so it covers the guest call rather than trailing it"
        );
    }

    #[test]
    fn context_readback_happens_after_the_result_is_propagated() {
        let src = include_str!("execution.rs");
        let body = scrape_exec_inbound_with_env(src);

        let propagate = body
            .find("let outbound = result?;")
            .expect("`exec_inbound_with_env` must propagate the call result with `?`");
        let readback = body
            .find("DELEGATE_ENV\n            .get(&instance_id)")
            .expect("`exec_inbound_with_env` must read the context back from DELEGATE_ENV");

        assert!(
            propagate < readback,
            "the `context` read-back must sit AFTER `let outbound = result?;`. Above \
             it, the read runs on the wall-clock-timeout path while the guest is \
             still live on an abandoned blocking thread, racing `context_write` on \
             a `RefCell` that `unsafe impl Sync` has stripped the protection from \
             (#5480, #5593). Nothing but this pin would catch the move."
        );
    }
}
