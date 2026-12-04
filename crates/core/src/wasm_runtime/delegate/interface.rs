use std::collections::VecDeque;

use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use freenet_stdlib::prelude::{
    ApplicationMessage, DelegateContainer, DelegateContext, DelegateKey, InboundDelegateMsg,
    MessageOrigin, OutboundDelegateMsg, Parameters,
};

use super::super::native_api;
use super::super::secrets_store::{UserId, UserSecretContext};
use super::super::{Runtime, RuntimeResult};

pub(crate) trait DelegateRuntimeInterface {
    /// Run `key` on `inbound`. Its context is the one kept for `user_context`'s
    /// user; see [`Self::inbound_app_message_as`] to name that user separately.
    /// Production calls go through the executor, which always names the user.
    #[cfg(test)]
    fn inbound_app_message(
        &mut self,
        key: &DelegateKey,
        params: &Parameters,
        origin: Option<&MessageOrigin>,
        user_context: Option<&UserSecretContext>,
        inbound: Vec<InboundDelegateMsg>,
    ) -> RuntimeResult<Vec<OutboundDelegateMsg>> {
        let context_user = user_context.map(|u| *u.user_id());
        self.inbound_app_message_as(key, params, origin, user_context, context_user, inbound)
    }

    /// Run `key` on `inbound`, with the user whose context the run uses
    /// given apart from `user_context`, which scopes the run's secrets.
    /// Production runs pass the same user for both: every run, a delegate
    /// reached by a message from another delegate included, runs under the
    /// user whose request led to it.
    fn inbound_app_message_as(
        &mut self,
        key: &DelegateKey,
        params: &Parameters,
        origin: Option<&MessageOrigin>,
        user_context: Option<&UserSecretContext>,
        context_user: Option<UserId>,
        inbound: Vec<InboundDelegateMsg>,
    ) -> RuntimeResult<Vec<OutboundDelegateMsg>>;

    /// Register a delegate and prepare its secrets-store entry.
    ///
    /// This is a pass-through to `SecretsStore::register_delegate`, which
    /// accepts `cipher` and `nonce` for wire-format compatibility with clients
    /// built against older `freenet-stdlib` releases and then DISCARDS them:
    /// since #4140 / #4146 the delegate's local-scope DEK is derived from the
    /// node KEK via HKDF-SHA256 (`SecretsStore::derive_delegate_dek`). They are
    /// not key material, and a caller may pass any value — all-zero bytes
    /// included. (`freenet-stdlib` 0.8.0 removed the `DEFAULT_CIPHER` /
    /// `DEFAULT_NONCE` constants that used to be sent here; the fields are
    /// fixed-size `[u8; 32]` / `[u8; 24]`, so "any value" means any bytes, not
    /// an empty slice.)
    ///
    /// This says nothing about [`SecretScope::User`] secrets, whose DEK is
    /// derived from a caller-supplied `dek_secret` and is deliberately
    /// node-KEK-independent.
    fn register_delegate(
        &mut self,
        delegate: DelegateContainer,
        cipher: XChaCha20Poly1305,
        nonce: XNonce,
    ) -> RuntimeResult<()>;

    fn unregister_delegate(&mut self, key: &DelegateKey) -> RuntimeResult<()>;
}

impl DelegateRuntimeInterface for Runtime {
    fn inbound_app_message_as(
        &mut self,
        delegate_key: &DelegateKey,
        params: &Parameters,
        origin: Option<&MessageOrigin>,
        user_context: Option<&UserSecretContext>,
        context_user: Option<UserId>,
        inbound: Vec<InboundDelegateMsg>,
    ) -> RuntimeResult<Vec<OutboundDelegateMsg>> {
        let mut results = Vec::with_capacity(inbound.len());
        if inbound.is_empty() {
            // Nothing runs, but a request naming a registered delegate with
            // params that do not derive its key is refused here as well, so it
            // does not read as a success. An unregistered key keeps its empty
            // answer: an app may send an empty request only to open its
            // notification path, and that is not changed here.
            if let Some(code_hash) = self.delegate_store.code_hash_from_key(delegate_key) {
                Runtime::check_delegate_params(delegate_key, &code_hash, params)?;
            }
            return Ok(results);
        }
        let mut running = self.prepare_delegate_call(params, delegate_key, 4096)?;
        let instance_id = running.id;

        tracing::debug!(
            delegate_key = %delegate_key,
            "Starting delegate execution"
        );

        // Context state maintained across process() calls.
        //
        // `self.delegate_contexts` persists the delegate's `ctx.write()` bytes
        // across separate `inbound_app_message_as` invocations so that, e.g., the
        // bytes a delegate writes when emitting `RequestUserInput` are still
        // readable via `ctx.read()` when the executor re-enters with the
        // matching `UserResponse`. Without this, the delegate hits "received
        // UserResponse with no pending context" because the Vec only used to
        // live for one `inbound_app_message_as` call. See
        // `native_api::DelegateContextCache`.
        //
        // Amortised TTL sweep on every entry prevents the cache from holding
        // bytes for prompts whose `UserResponse` never arrives (user
        // dismisses, app crashes, network partition).
        native_api::prune_expired_contexts(&self.delegate_contexts);
        // Keep the inherited-origins map tidy. Mark this delegate as just-used
        // so the cleanup keeps its entry, then drop entries for delegates that
        // have gone unused long enough. See `InheritedOriginsEntry`.
        native_api::touch_inherited_origin(&self.inherited_origins, delegate_key);
        native_api::prune_expired_inherited_origins(&self.inherited_origins);
        // One context per delegate and hosted user.
        let context_user = context_user.as_ref();
        let mut context: Vec<u8> = self
            .delegate_contexts
            .get(delegate_key, context_user)
            .unwrap_or_default();

        // Process all messages, collecting the result.
        // Cleanup happens after the loop regardless of success/failure.
        let process_result: RuntimeResult<()> = (|| {
            for msg in inbound {
                // The wildcard arm at the bottom of this match exists
                // solely because `InboundDelegateMsg` is `#[non_exhaustive]`
                // (stdlib 0.6.0+); every currently-known variant is
                // enumerated above. Re-listing them in a `pat | _` shape
                // (as `wildcard_enum_match_arm` would prefer) is needless
                // duplication that defeats the safety net the wildcard
                // provides for future variants.
                #[allow(clippy::wildcard_enum_match_arm)]
                match msg {
                    InboundDelegateMsg::ApplicationMessage(ApplicationMessage {
                        payload,
                        processed,
                        ..
                    }) => {
                        let msg_ctx = bounded_context_for_message(delegate_key, &mut context);
                        let app_msg = InboundDelegateMsg::ApplicationMessage(
                            ApplicationMessage::new(payload)
                                .processed(processed)
                                .with_context(msg_ctx),
                        );

                        let (outbound, updated_context) = self.exec_inbound_with_env(
                            delegate_key,
                            params,
                            origin,
                            user_context,
                            &app_msg,
                            std::mem::take(&mut context),
                            &running.handle,
                            instance_id,
                        )?;
                        context = updated_context;

                        let mut outbound_queue = VecDeque::from(outbound);
                        self.process_outbound(
                            delegate_key,
                            &running.handle,
                            instance_id,
                            params,
                            origin,
                            &mut outbound_queue,
                            &mut context,
                            &mut results,
                        )?;
                    }
                    InboundDelegateMsg::UserResponse(response) => {
                        let (outbound, updated_context) = self.exec_inbound_with_env(
                            delegate_key,
                            params,
                            origin,
                            user_context,
                            &InboundDelegateMsg::UserResponse(response),
                            std::mem::take(&mut context),
                            &running.handle,
                            instance_id,
                        )?;
                        context = updated_context;

                        let mut outbound_queue = VecDeque::from(outbound);
                        self.process_outbound(
                            delegate_key,
                            &running.handle,
                            instance_id,
                            params,
                            origin,
                            &mut outbound_queue,
                            &mut context,
                            &mut results,
                        )?;
                    }
                    InboundDelegateMsg::GetContractResponse(response) => {
                        let (outbound, updated_context) = self.exec_inbound_with_env(
                            delegate_key,
                            params,
                            origin,
                            user_context,
                            &InboundDelegateMsg::GetContractResponse(response),
                            std::mem::take(&mut context),
                            &running.handle,
                            instance_id,
                        )?;
                        context = updated_context;

                        let mut outbound_queue = VecDeque::from(outbound);
                        self.process_outbound(
                            delegate_key,
                            &running.handle,
                            instance_id,
                            params,
                            origin,
                            &mut outbound_queue,
                            &mut context,
                            &mut results,
                        )?;
                    }
                    msg @ (InboundDelegateMsg::PutContractResponse(_)
                    | InboundDelegateMsg::UpdateContractResponse(_)
                    | InboundDelegateMsg::SubscribeContractResponse(_)
                    | InboundDelegateMsg::ContractNotification(_)
                    | InboundDelegateMsg::DelegateMessage(_)) => {
                        let (outbound, updated_context) = self.exec_inbound_with_env(
                            delegate_key,
                            params,
                            origin,
                            user_context,
                            &msg,
                            std::mem::take(&mut context),
                            &running.handle,
                            instance_id,
                        )?;
                        context = updated_context;

                        let mut outbound_queue = VecDeque::from(outbound);
                        self.process_outbound(
                            delegate_key,
                            &running.handle,
                            instance_id,
                            params,
                            origin,
                            &mut outbound_queue,
                            &mut context,
                            &mut results,
                        )?;
                    }
                    // `InboundDelegateMsg` is `#[non_exhaustive]` (stdlib
                    // 0.6.0+). Future variants are forwarded to the WASM
                    // through the same generic exec path so a delegate
                    // built against a newer stdlib can handle them; the
                    // host neither inspects nor classifies their payload.
                    other => {
                        let (outbound, updated_context) = self.exec_inbound_with_env(
                            delegate_key,
                            params,
                            origin,
                            user_context,
                            &other,
                            std::mem::take(&mut context),
                            &running.handle,
                            instance_id,
                        )?;
                        context = updated_context;

                        let mut outbound_queue = VecDeque::from(outbound);
                        self.process_outbound(
                            delegate_key,
                            &running.handle,
                            instance_id,
                            params,
                            origin,
                            &mut outbound_queue,
                            &mut context,
                            &mut results,
                        )?;
                    }
                }
            }
            Ok(())
        })();

        // Always clean up the WASM Instance, even on error.
        self.drop_running_instance(&mut running);

        process_result?;

        // Persist the (possibly mutated) context so the next call into this
        // delegate sees what `ctx.write()` left behind. Skip the insert when
        // empty to keep the map sparse — `unwrap_or_default()` covers the
        // unset case symmetrically on read.
        //
        // Defense-in-depth: drop contexts that meet or exceed
        // `DelegateContext::MAX_SIZE` before persisting. `context_write` and
        // `process_outbound` enforce this bound earlier, and `DelegateContext::new`
        // asserts `bytes.len() < MAX_SIZE` on subsequent calls.
        if context.is_empty() {
            self.delegate_contexts.remove(delegate_key, context_user);
        } else if context.len() < freenet_stdlib::prelude::DelegateContext::MAX_SIZE {
            self.delegate_contexts
                .store(delegate_key, context_user, context);
        } else {
            tracing::warn!(
                delegate_key = %delegate_key,
                bytes = context.len(),
                max = freenet_stdlib::prelude::DelegateContext::MAX_SIZE,
                "Delegate context met or exceeded DelegateContext::MAX_SIZE; \
                 dropping the persisted context to avoid a crash on the next call"
            );
            self.delegate_contexts.remove(delegate_key, context_user);
        }

        tracing::debug!(
            count = results.len(),
            "Final results returned by inbound_app_message"
        );
        Ok(results)
    }

    #[inline]
    fn register_delegate(
        &mut self,
        delegate: DelegateContainer,
        cipher: XChaCha20Poly1305,
        nonce: XNonce,
    ) -> RuntimeResult<()> {
        let key = delegate.key().clone();
        self.secret_store
            .register_delegate(key.clone(), cipher, nonce)?;
        // Roll the cipher registration back if the store refuses, mirroring
        // `native_api.rs`'s delegate-creation path. `store_delegate` became
        // fallible for a NEW reason when it started verifying that a delegate's
        // key is derived from its own code (see
        // `DelegateStore::verify_delegate_identity`), so without this a refused
        // registration leaves an entry in `SecretsStore::ciphers` and nothing
        // durable to show it: the caller sees an error, the delegate is not
        // stored, and the map has grown. The content is benign — since #4140 the
        // DEK is HKDF-derived from the node KEK, so the entry is re-derivable and
        // holds no secret the node did not already have — but `ciphers` is keyed
        // by a 64-byte value the requester chooses and is not bounded, so a
        // rejection path that grows it silently is the wrong shape regardless.
        if let Err(err) = self.delegate_store.store_delegate(delegate) {
            self.secret_store.remove_delegate_cipher(&key);
            return Err(err);
        }
        Ok(())
    }

    #[inline]
    fn unregister_delegate(&mut self, key: &DelegateKey) -> RuntimeResult<()> {
        // A key the store has not indexed is not registered here, so there is
        // nothing stored to remove, and the store is asked to remove only the
        // exact key it indexed.
        let Some(code_hash) = self.delegate_store.code_hash_from_key(key) else {
            self.delegate_contexts.remove_delegate(key);
            self.secret_store.remove_delegate_cipher(key);
            return Ok(());
        };
        self.delegate_store.remove_delegate(key)?;
        // Drop persisted ctx.write() bytes and cached in-memory DEK entry so
        // an unregistered delegate does not retain stale state or heap entries.
        // On-disk secrets remain untouched.
        self.delegate_contexts.remove_delegate(key);
        self.secret_store.remove_delegate_cipher(key);
        // Drop the compiled module only once NO remaining delegate runs that
        // code. The cache is keyed by code hash now (#5268), so one delegate's
        // removal must not evict the module its still-registered siblings —
        // other parameterizations of the same WASM — share. Mirrors the
        // reference check `remove_delegate` already applies to the `.wasm` blob,
        // and runs after it so the removed key is out of the index.
        if !self.delegate_store.code_still_referenced(&code_hash) {
            self.delegate_modules.lock().unwrap().remove(&code_hash);
        }
        Ok(())
    }
}

/// Build a bounded `DelegateContext` for an inbound batch message.
///
/// Clears `context` if it met or exceeded `DelegateContext::MAX_SIZE` so
/// `DelegateContext::new` cannot panic between batch messages.
fn bounded_context_for_message(
    delegate_key: &DelegateKey,
    context: &mut Vec<u8>,
) -> DelegateContext {
    if context.len() >= DelegateContext::MAX_SIZE {
        tracing::warn!(
            delegate_key = %delegate_key,
            bytes = context.len(),
            max = DelegateContext::MAX_SIZE,
            "Delegate context met or exceeded DelegateContext::MAX_SIZE \
             between batch messages; clearing context"
        );
        context.clear();
    }
    // clone kept: delegates read message-level context
    DelegateContext::new(context.clone())
}

#[cfg(test)]
mod batch_context_guard_tests {
    use super::*;
    use freenet_stdlib::prelude::CodeHash;

    #[test]
    fn bounded_context_for_message_clears_at_and_above_max_size_without_panicking() {
        let key = DelegateKey::new([0x44; 32], CodeHash::from_code(b"batch-guard-test"));

        let mut ok_buf = vec![0x11; DelegateContext::MAX_SIZE - 1];
        let ok_ctx = bounded_context_for_message(&key, &mut ok_buf);
        assert_eq!(ok_ctx.as_ref().len(), DelegateContext::MAX_SIZE - 1);
        assert_eq!(ok_buf.len(), DelegateContext::MAX_SIZE - 1);

        for bad_len in [DelegateContext::MAX_SIZE, DelegateContext::MAX_SIZE + 1] {
            let mut bad_buf = vec![0x22; bad_len];
            let ctx = bounded_context_for_message(&key, &mut bad_buf);
            assert!(
                ctx.as_ref().is_empty(),
                "oversize context ({bad_len}) must yield empty DelegateContext"
            );
            assert!(
                bad_buf.is_empty(),
                "oversize context ({bad_len}) must be cleared in place"
            );
        }
    }

    #[test]
    fn unregister_delegate_clears_secret_store_cipher() {
        let src = include_str!("interface.rs");
        let (prod, _) = src
            .split_once("\n#[cfg(test)]\nmod batch_context_guard_tests")
            .expect("interface.rs must contain test module");
        let start = prod
            .find("fn unregister_delegate(")
            .expect("unregister_delegate missing");
        let body: String = prod[start..]
            .lines()
            .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
            .collect::<Vec<_>>()
            .join("\n");
        let removals = body
            .matches("self.secret_store.remove_delegate_cipher(key)")
            .count();
        assert_eq!(
            removals, 2,
            "unregister_delegate must remove the cached cipher on both the unindexed and indexed branches"
        );
    }
}
