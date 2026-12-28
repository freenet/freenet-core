use super::*;
use crate::wasm_runtime::{
    ContractRuntimeInterface, ContractStoreBridge, InMemoryContractStore, MockStateStorage,
    UserSecretContext,
};
use std::collections::HashMap;

/// Configurable validation behavior for testing related contracts.
#[derive(Clone, Debug)]
#[allow(dead_code)] // Variants constructed in test code only
pub(crate) enum ValidateOverride {
    /// Return `RequestRelated(ids)` on first call (when related map is empty),
    /// then `Valid` on second call (when related contracts are populated).
    RequestRelated(Vec<ContractInstanceId>),
    /// Always return `RequestRelated(ids)` regardless of provided related contracts.
    /// Used to test depth>1 rejection / repeated request rejection.
    AlwaysRequestRelated(Vec<ContractInstanceId>),
    /// Always return `Invalid`.
    Invalid,
    /// Return `RequestRelated` with an empty vec (malformed request).
    EmptyRequestRelated,
    /// `Valid` exactly when the predicate holds for the state bytes.
    ValidWhen(fn(&[u8]) -> bool),
    /// Always `Valid`, recording the bytes of every state validated, so a test
    /// can assert which states were (and were not) validated.
    Record(std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>),
    /// `Valid`, but only once the gate is released: the validate call BLOCKS
    /// the calling thread until then, the way a long contract WASM call holds
    /// the contract loop.
    Block(std::sync::Arc<BlockingGate>),
    /// Return `RequestRelated(ids)` while no related state is populated; once
    /// populated, `Valid` exactly when `valid` holds for the bytes of the first
    /// populated related state, else `Invalid`. Models a contract whose
    /// validity depends on another contract's state.
    ValidWhenRelated {
        ids: Vec<ContractInstanceId>,
        valid: fn(&[u8]) -> bool,
    },
    /// Like `RequestRelated(ids)`, additionally recording how many related
    /// states each `validate_state` call was given.
    RequestRelatedRecording {
        ids: Vec<ContractInstanceId>,
        seen: std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
    },
    /// The host's compute deadline fires during `validate_state`
    /// (`ContractExecError::MaxComputeTimeExceeded`) for states the predicate
    /// accepts; other states are `Valid`.
    HostTimeoutWhen(fn(&[u8]) -> bool),
    /// The guest's `validate_state` returns an error (a deserialization
    /// failure) for states the predicate accepts; other states are `Valid`.
    GuestErrorWhen(fn(&[u8]) -> bool),
    /// Like `ValidWhenRelated`, but `valid` also sees the state being
    /// validated: `Valid` exactly when `valid(state, first related state)`.
    ValidWhenStateAndRelated {
        ids: Vec<ContractInstanceId>,
        valid: fn(&[u8], &[u8]) -> bool,
    },
    /// `validate_state` fails with `error()` for states the predicate accepts;
    /// other states are `Valid`.
    ErrorWhen {
        when: fn(&[u8]) -> bool,
        error: fn() -> crate::wasm_runtime::ContractError,
    },
    /// `RequestRelated(ids)` while no related state is populated; once one is,
    /// `validate_state` fails with `error()`.
    RequestRelatedThenError {
        ids: Vec<ContractInstanceId>,
        error: fn() -> crate::wasm_runtime::ContractError,
    },
}

/// A synchronous gate for [`ValidateOverride::Block`].
#[derive(Default)]
pub(crate) struct BlockingGate {
    /// `(entered, released)`.
    state: std::sync::Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}

impl std::fmt::Debug for BlockingGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BlockingGate")
    }
}

impl BlockingGate {
    /// Whether a caller has reached the gate.
    #[cfg(test)]
    pub(crate) fn entered(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).0
    }

    #[cfg(test)]
    pub(crate) fn release(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).1 = true;
        self.changed.notify_all();
    }

    /// Blocks the calling thread like a long contract WASM call does. On a
    /// multi-thread runtime it does so inside `block_in_place`, as
    /// `execute_wasm_blocking` does for real contract WASM: that hands the
    /// worker's queued tasks to another thread. Blocking the worker outright
    /// instead would strand whatever task was queued behind the loop on that
    /// worker (a task the loop just woke sits in that worker's LIFO slot,
    /// which other workers do not steal), which production does not do.
    fn wait(&self) {
        if matches!(
            tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()),
            Ok(tokio::runtime::RuntimeFlavor::MultiThread)
        ) {
            tokio::task::block_in_place(|| self.wait_inner());
        } else {
            self.wait_inner();
        }
    }

    fn wait_inner(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.0 = true;
        while !state.1 {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }
}

/// Configurable `update_state` behavior for testing related contract flows.
#[derive(Clone, Debug)]
#[allow(dead_code)] // Variants constructed in test code only
pub(crate) enum UpdateOverride {
    /// Return `UpdateModification::requires(...)` on first call (no
    /// `RelatedState` entry present in the updates yet) and accept the
    /// merge on second call (RelatedState entries populated by the
    /// bridged-upsert retry path). Mirrors `ValidateOverride::RequestRelated`
    /// but at the update-side of the fetch loop.
    RequiresRelated(Vec<ContractInstanceId>),
    /// Always return `UpdateModification::requires(...)` regardless of
    /// whether RelatedState entries are already populated. Drives the
    /// depth-limit branch in `bridged_upsert_contract_state`.
    AlwaysRequiresRelated(Vec<ContractInstanceId>),
    /// Always return `ContractError::InvalidUpdateWithInfo` with the given
    /// reason string. Used to test same-version / idempotent-push rejection
    /// paths (issue #4151): the returned error must be classified as
    /// `is_invalid_update_rejection()` and logged at DEBUG, not INFO.
    RejectInvalidUpdate { reason: String },
    /// Models a non-idempotent contract: every call to `update_state`
    /// returns a state that is byte-different from the previous one even
    /// when the input update is the same. The mock prepends an internal
    /// monotonically-increasing counter to the state bytes, mimicking the
    /// shape of a real contract that embeds a timestamp / position-
    /// dependent signature / re-signed payload — the smoking-gun shape
    /// the in-peer detector is built to catch (see #4251 and the
    /// `bdtchyck…wasm` analysis in `~/.claude/jobs/.../wasm-analysis.md`).
    /// Used by tests to verify the idempotency probe fires on a real-
    /// world-shaped failure mode.
    NonIdempotent(std::sync::Arc<std::sync::atomic::AtomicU64>),
    /// Models the #4295 false-positive shape: a correct, logically-
    /// idempotent contract whose serialization is non-canonical
    /// (HashMap/HashSet iteration order). Every call returns the logical
    /// input state's bytes ROTATED left by one — byte-different from the
    /// input but the same byte MULTISET — so the detectors must classify
    /// it as benign flutter, NOT a violation.
    ReorderBytes,
    /// Models a correct CANONICALIZING contract (the F3 false-positive
    /// shape for the identical-input probe): `update_state` normalizes a
    /// raw state ONCE — here, by stripping leading `0xFF` marker bytes, a
    /// genuine content (multiset) change — and is then STABLE: an input
    /// already in canonical form (no leading `0xFF`) is returned
    /// unchanged. The realistic scenario is a fresh PUT whose raw client
    /// bytes were installed without running `update_state`; the first
    /// merge canonicalizes, every later one is a fixpoint. The
    /// identical-input probe must NOT flag this shape.
    CanonicalizeOnce,
    /// A full-state merge given as a pure function `merge(current, incoming)`,
    /// folded over every `State` entry in the batch. Lets a test run the
    /// executor's probes against a merge with known algebraic properties.
    MergeWith(fn(&[u8], &[u8]) -> Vec<u8>),
    /// [`sim_hooks::merge_by_version`] folded over every `State`, `Delta`
    /// and `StateAndDelta` entry (a delta is a full state in this mock, as in
    /// the default merge), so a broadcast delta merges like a full state.
    #[cfg(any(test, feature = "testing"))]
    MergeByVersion,
    /// [`Self::MergeWith`] for a merge that can refuse: `None` is returned as a
    /// contract error (`InvalidUpdateWithInfo`).
    TryMergeWith(fn(&[u8], &[u8]) -> Option<Vec<u8>>),
    /// [`Self::MergeWith`], except that when the batch carries no
    /// `RelatedState` entry and `needs(current)` holds, it returns
    /// `requires(related)`. Models a contract that needs related state only
    /// for some stored states.
    RequiresRelatedWhen {
        related: ContractInstanceId,
        needs: fn(&[u8]) -> bool,
        merge: fn(&[u8], &[u8]) -> Vec<u8>,
    },
}

/// A lightweight mock runtime at the `ContractRuntimeInterface` level that lets
/// simulation tests exercise the **production** `ContractExecutor` code path
/// without requiring real WASM binaries.
///
/// Unlike `MockRuntime` (which has its own `ContractExecutor` impl with hash-based
/// merge), `MockWasmRuntime` delegates to the same `bridged_*` methods that
/// `Executor<Runtime>` uses, exercising init_tracker, validation, subscriber
/// notification pipeline, corrupted state recovery, and contract key indexing.
/// Simulation hooks (#6190, `dev_tool::sim_merge_budget`). Process-global
/// because simulation contract ids are random; a test that arms them must run
/// in its own process (it does: `run_alone_in_child_process`).
#[cfg(any(test, feature = "testing"))]
pub(crate) mod sim_hooks {
    use super::*;
    use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};

    /// Contracts whose first id byte is a multiple of this merge
    /// non-idempotently (fresh bytes on every apply). 0 disables the hook and
    /// the merge counter.
    pub(crate) static BAD_CONTRACT_MODULUS: AtomicU8 = AtomicU8::new(0);
    /// `update_state` calls per contract id while armed.
    pub(crate) static MERGE_COUNTS: std::sync::Mutex<Option<HashMap<ContractInstanceId, u64>>> =
        std::sync::Mutex::new(None);
    static NONCE: AtomicU64 = AtomicU64::new(1);

    /// Contracts whose `validate_state` asks for one related contract and is
    /// `Valid` once that contract's (non-empty) state is supplied. Keyed by the
    /// contract's instance id, so a test arms it with ids no other simulation
    /// in the process uses.
    pub(crate) static RELATED_REQUIREMENTS: std::sync::Mutex<
        Option<HashMap<ContractInstanceId, ContractInstanceId>>,
    > = std::sync::Mutex::new(None);

    /// Contracts whose `update_state` merges by version, as a real contract
    /// merges order-independently: a state is an 8-byte little-endian version
    /// followed by its data, and a merge keeps the higher version (see
    /// [`merge_by_version`]). Without it the mock adopts whatever state
    /// arrives last, so a stale copy delivered after a newer one reverts the
    /// node. Keyed by instance id like [`RELATED_REQUIREMENTS`].
    pub(crate) static VERSIONED_MERGES: std::sync::Mutex<
        Option<std::collections::HashSet<ContractInstanceId>>,
    > = std::sync::Mutex::new(None);

    /// How many contracts [`VERSIONED_MERGES`] holds, kept under its lock, so
    /// [`on_update_state`] skips the lock while no test has armed one.
    pub(crate) static VERSIONED_MERGES_ARMED: AtomicUsize = AtomicUsize::new(0);

    /// Merge two versioned states (see [`VERSIONED_MERGES`]): the higher
    /// version wins, and on a tie the larger bytes win, so the result does
    /// not depend on which state was stored first. A state shorter than its
    /// version prefix counts as version 0.
    pub(crate) fn merge_by_version(stored: &[u8], incoming: &[u8]) -> Vec<u8> {
        let rank = |s: &[u8]| {
            let version = s
                .get(..8)
                .map(|b| u64::from_le_bytes(b.try_into().expect("8 bytes")))
                .unwrap_or(0);
            (version, s.to_vec())
        };
        if rank(incoming) > rank(stored) {
            incoming.to_vec()
        } else {
            stored.to_vec()
        }
    }

    /// [`merge_by_version`] folded over every `State`, `Delta` and
    /// `StateAndDelta` entry of an update, starting from `stored`. A delta is
    /// a full state in this mock, as in the default merge; related entries
    /// are skipped.
    pub(crate) fn fold_by_version(stored: &[u8], update_data: &[UpdateData<'_>]) -> Vec<u8> {
        let mut out = stored.to_vec();
        for update in update_data {
            let incoming = match update {
                UpdateData::State(s) => s.as_ref(),
                UpdateData::Delta(d) => d.as_ref(),
                UpdateData::StateAndDelta { state, .. } => state.as_ref(),
                UpdateData::RelatedState { .. }
                | UpdateData::RelatedDelta { .. }
                | UpdateData::RelatedStateAndDelta { .. } => continue,
                // `UpdateData` is `#[non_exhaustive]`; ignore future
                // variants, as the default merge does.
                _ => continue,
            };
            out = merge_by_version(&out, incoming);
        }
        out
    }

    /// The `validate_state` override for `key` if a test armed one.
    pub(crate) fn related_requirement(key: &ContractInstanceId) -> Option<ValidateOverride> {
        let related = RELATED_REQUIREMENTS
            .lock()
            .unwrap()
            .as_ref()?
            .get(key)
            .copied()?;
        Some(ValidateOverride::ValidWhenRelated {
            ids: vec![related],
            valid: |bytes| !bytes.is_empty(),
        })
    }

    /// Count the call while the bad-contract hook is armed, then return the
    /// override for `key`: the versioned merge if a test armed one for it,
    /// else the non-settling override if the bad-contract hook selects it.
    /// Two atomic loads and no lock while neither hook is armed.
    pub(crate) fn on_update_state(key: &ContractInstanceId) -> Option<UpdateOverride> {
        let modulus = BAD_CONTRACT_MODULUS.load(Ordering::Relaxed);
        if modulus != 0 {
            *MERGE_COUNTS
                .lock()
                .unwrap()
                .get_or_insert_with(HashMap::new)
                .entry(*key)
                .or_insert(0) += 1;
        }
        if VERSIONED_MERGES_ARMED.load(Ordering::Relaxed) > 0
            && VERSIONED_MERGES
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|set| set.contains(key))
        {
            return Some(UpdateOverride::MergeByVersion);
        }
        if modulus == 0 {
            return None;
        }
        (key.as_bytes()[0] % modulus == 0).then(|| {
            UpdateOverride::NonIdempotent(std::sync::Arc::new(AtomicU64::new(
                NONCE.fetch_add(1 << 20, Ordering::Relaxed),
            )))
        })
    }
}

#[cfg(test)]
mod versioned_merge_tests {
    use super::sim_hooks::{fold_by_version, merge_by_version};
    use freenet_stdlib::prelude::{State, StateDelta, UpdateData};

    fn versioned(version: u64, data: &[u8]) -> Vec<u8> {
        let mut s = version.to_le_bytes().to_vec();
        s.extend_from_slice(data);
        s
    }

    #[test]
    fn higher_version_wins_in_either_order() {
        let (v1, v2) = (versioned(1, b"old"), versioned(2, b"new"));
        assert_eq!(merge_by_version(&v1, &v2), v2);
        assert_eq!(merge_by_version(&v2, &v1), v2);
    }

    #[test]
    fn a_tie_resolves_the_same_in_either_order() {
        let (a, b) = (versioned(3, b"aaa"), versioned(3, b"bbb"));
        assert_eq!(merge_by_version(&a, &b), b);
        assert_eq!(merge_by_version(&b, &a), b);
    }

    #[test]
    fn a_state_shorter_than_the_prefix_is_version_zero() {
        let short = vec![0xFF; 7];
        let v1 = versioned(1, b"");
        assert_eq!(merge_by_version(&short, &v1), v1);
        assert_eq!(merge_by_version(&v1, &short), v1);
        // Two version-0 states still tie-break on bytes.
        assert_eq!(merge_by_version(&short, &[0x01]), short);
        assert_eq!(merge_by_version(&[0x01], &short), short);
    }

    #[test]
    fn a_delta_merges_as_a_full_state() {
        let (v1, v2) = (versioned(1, b"old"), versioned(2, b"new"));
        let stale = [UpdateData::Delta(StateDelta::from(v1.clone()))];
        assert_eq!(
            fold_by_version(&v2, &stale),
            v2,
            "a stale delta must not revert"
        );
        let newer = [UpdateData::Delta(StateDelta::from(v2.clone()))];
        assert_eq!(fold_by_version(&v1, &newer), v2, "a newer delta must apply");
        let both = [UpdateData::StateAndDelta {
            state: State::from(v2.clone()),
            delta: StateDelta::from(v1.clone()),
        }];
        assert_eq!(fold_by_version(&v1, &both), v2);
        let mixed = [
            UpdateData::State(State::from(v2.clone())),
            UpdateData::Delta(StateDelta::from(v1.clone())),
        ];
        assert_eq!(fold_by_version(&v1, &mixed), v2);
    }

    /// The calling function's path within the crate, for [`in_own_process`]:
    /// taken from the function itself, so a test cannot name another one.
    macro_rules! this_test {
        () => {{
            fn here() {}
            let path = std::any::type_name_of_val(&here);
            let path = path.strip_suffix("::here").expect("a nested fn path");
            path.split_once("::").expect("a crate prefix").1
        }};
    }

    /// Runs `body` in a child copy of this test binary, alone: the hooks it
    /// arms are process-global, and plain `cargo test` runs the lib's tests
    /// as threads of one process. `test` is the caller's [`this_test!`]. The
    /// parent checks that the child really ran exactly this test, so a rename
    /// fails closed.
    fn in_own_process(test: &str, body: impl FnOnce()) {
        const CHILD: &str = "FREENET_VERSIONED_MERGE_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            body();
            return;
        }
        let name = test;
        let out = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([name, "--exact", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .expect("spawn the child test");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && stdout.contains("1 passed"),
            "child run of {name} failed or ran no test:\n{stdout}\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn key(byte: u8) -> freenet_stdlib::prelude::ContractKey {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};
        ContractKey::from_id_and_code(
            ContractInstanceId::new([byte; 32]),
            CodeHash::new([byte; 32]),
        )
    }

    #[test]
    fn the_armed_count_follows_merge_by_version_and_forget() {
        in_own_process(this_test!(), || {
            use super::sim_hooks::VERSIONED_MERGES_ARMED;
            use crate::dev_tool::sim_related_state;
            use std::sync::atomic::Ordering;
            let (a, b) = (*key(0xA1).id(), *key(0xA2).id());
            assert_eq!(VERSIONED_MERGES_ARMED.load(Ordering::Relaxed), 0);
            sim_related_state::merge_by_version(a);
            sim_related_state::merge_by_version(b);
            sim_related_state::merge_by_version(a);
            assert_eq!(VERSIONED_MERGES_ARMED.load(Ordering::Relaxed), 2);
            sim_related_state::forget(a);
            assert_eq!(VERSIONED_MERGES_ARMED.load(Ordering::Relaxed), 1);
            assert!(super::sim_hooks::on_update_state(&a).is_none());
            sim_related_state::forget(b);
            assert_eq!(VERSIONED_MERGES_ARMED.load(Ordering::Relaxed), 0);
            assert!(super::sim_hooks::on_update_state(&b).is_none());
        });
    }

    #[test]
    fn a_versioned_merge_takes_precedence_and_keeps_the_merge_count() {
        in_own_process(this_test!(), || {
            use super::UpdateOverride;
            use super::sim_hooks::{BAD_CONTRACT_MODULUS, MERGE_COUNTS, on_update_state};
            use crate::dev_tool::sim_related_state;
            use std::sync::atomic::Ordering;
            let (versioned, other) = (*key(0xB1).id(), *key(0xB2).id());
            // Modulus 1 selects every contract as a bad contract.
            BAD_CONTRACT_MODULUS.store(1, Ordering::Relaxed);
            sim_related_state::merge_by_version(versioned);
            assert!(matches!(
                on_update_state(&versioned),
                Some(UpdateOverride::MergeByVersion)
            ));
            assert!(matches!(
                on_update_state(&other),
                Some(UpdateOverride::NonIdempotent(_))
            ));
            let counts = MERGE_COUNTS.lock().unwrap().clone().unwrap_or_default();
            assert_eq!(counts.get(&versioned), Some(&1), "counted while versioned");
            assert_eq!(counts.get(&other), Some(&1));
            BAD_CONTRACT_MODULUS.store(0, Ordering::Relaxed);
            sim_related_state::forget(versioned);
        });
    }

    #[test]
    fn update_state_merges_by_version_when_armed() {
        in_own_process(this_test!(), || {
            use super::*;
            use crate::dev_tool::sim_related_state;
            use freenet_stdlib::prelude::Parameters;
            let mut runtime = MockWasmRuntime {
                contract_store: InMemoryContractStore::default(),
                validate_overrides: HashMap::new(),
                update_overrides: HashMap::new(),
                get_state_delta_error_when: None,
                update_validates_ids: Default::default(),
                delegate_script: DelegateScript::default(),
                delegate_calls: DelegateCallLog::default(),
                delegate_contexts: DelegateContexts::default(),
                delegate_observations: DelegateObservations::default(),
                capabilities: None,
                delegate_codes: HashMap::new(),
                inherited_origins: HashMap::new(),
                registered_params: RegisteredParams::default(),
                unregistered_delegates: UnregisteredDelegates::default(),
                delegate_wrong_variant: std::sync::Arc::default(),
                delegate_pause_after: std::sync::Arc::default(),
                delegate_run_hook: std::sync::Arc::default(),
                delegate_lane: None,
            };
            let key = key(0xC1);
            let (v1, v2) = (versioned(1, b"old"), versioned(2, b"new"));
            let stale = [UpdateData::Delta(StateDelta::from(v1.clone()))];
            let apply = |runtime: &mut MockWasmRuntime| {
                runtime
                    .update_state(
                        &key,
                        &Parameters::from(vec![]),
                        &WrappedState::new(v2.clone()),
                        &stale,
                    )
                    .expect("update applies")
                    .new_state
                    .expect("a new state")
                    .as_ref()
                    .to_vec()
            };
            // Unarmed, the default merge adopts the stale delta.
            assert_eq!(apply(&mut runtime), v1);
            sim_related_state::merge_by_version(*key.id());
            assert_eq!(
                apply(&mut runtime),
                v2,
                "armed, the stale delta must not revert"
            );
            sim_related_state::forget(*key.id());
        });
    }
}

pub(crate) struct MockWasmRuntime {
    pub(crate) contract_store: InMemoryContractStore,
    /// Per-contract validation overrides for testing related contract flows.
    pub(crate) validate_overrides: HashMap<ContractInstanceId, ValidateOverride>,
    /// Per-contract update_state overrides for testing the
    /// `requires(missing)` fetch-and-retry path.
    pub(crate) update_overrides: HashMap<ContractInstanceId, UpdateOverride>,
    /// Optional predicate on subscriber summary bytes: when it returns `true`,
    /// `get_state_delta` returns a deserialization `ContractError` (modeling a
    /// client whose cached summary fails CBOR decode, e.g. empty/truncated).
    pub(crate) get_state_delta_error_when: Option<fn(&[u8]) -> bool>,
    /// Contracts that declare `__frnt__update_validates` (see
    /// `ContractRuntimeInterface::update_validates`).
    pub(crate) update_validates_ids: std::collections::HashSet<ContractInstanceId>,
    /// Scripted delegate runs (#5544). Each `execute_delegate_request` pops the
    /// next entry; an exhausted script returns no messages, which the caller
    /// reads as "the delegate is done".
    pub(crate) delegate_script: DelegateScript,
    /// One entry appended per `execute_delegate_request`, so a test can assert
    /// HOW MANY times the delegate's `process()` was entered and in what order
    /// relative to a park. This is what makes the per-delegate exclusion
    /// falsifiable: the invariant is "no second entry while parked".
    pub(crate) delegate_calls: DelegateCallLog,
    /// Model of the runtime's real `DelegateContextCache` (#5544 S7).
    ///
    /// One entry per delegate and hosted user, last-write-wins, like the real
    /// cache. The user is the one named by the run's `user_context`; a run
    /// with no `user_context` uses the delegate's entry for no user, which is
    /// the only entry a node that is not hosted ever uses. Last-write-wins is
    /// the property that makes a second run of a parked delegate hazardous.
    /// Without this model the mock could only show that an extra `process()`
    /// happened; with it, a test can show that the extra run CORRUPTED a
    /// parked continuation, which is the thing that actually matters.
    ///
    /// Two exclusion bypasses (the notification path and the inter-delegate
    /// hop) shipped in this PR's first round and were caught by review rather
    /// than by a test, precisely because the mock modelled call counts and not
    /// context continuity. Both are now caught by construction.
    pub(crate) delegate_contexts: DelegateContexts,
    /// What each invocation OBSERVED on entry, in order. The discriminator for
    /// an interleaving bug: a resumed run must observe the context ITS OWN
    /// pre-park run wrote, not one a foreign run left behind.
    pub(crate) delegate_observations: DelegateObservations,
    /// Delegate capability state, for tests of lifecycle delivery and the
    /// unprompted-run budget. `None` (the default) behaves like an executor
    /// without capabilities.
    pub(crate) capabilities:
        Option<std::sync::Arc<crate::contract::delegate_capabilities::DelegateCapabilities>>,
    /// Delegate keys this "node" has never registered (#5727). A request to one
    /// fails with the same `DelegateError::Missing` the real executor builds
    /// from `RuntimeInnerError::DelegateNotFound`, before `process()` would be
    /// entered, so it is neither recorded nor consumes a script entry.
    pub(crate) unregistered_delegates: UnregisteredDelegates,
    /// Delegate code this "node" stores, for the start-up manifest refresh
    /// (`ContractExecutor::delegate_code`). Empty by default: no code.
    pub(crate) delegate_codes: HashMap<DelegateKey, Vec<u8>>,
    /// The node's inherited-origin map, as `ContractExecutor::inherited_origins_of`
    /// answers it. Empty unless a test plants a child delegate's parent app.
    pub(crate) inherited_origins: HashMap<DelegateKey, Vec<ContractInstanceId>>,
    /// What `ContractExecutor::registered_delegate_params` answers per key:
    /// `Some(params)` for a delegate registered with those parameters, `None`
    /// for one whose parameters this "node" cannot establish (`NoRecord`). A key with no
    /// entry answers empty parameters, unless it is in
    /// `unregistered_delegates` — i.e. the mock otherwise models every
    /// delegate as registered with empty parameters, as before #5616.
    pub(crate) registered_params: RegisteredParams,
    /// Force `execute_delegate_request` to answer with a `HostResponse` variant
    /// that is NOT a delegate response.
    ///
    /// Exists so the "unexpected response" arm of
    /// `handle_delegate_with_contract_requests` is reachable BEHAVIOURALLY.
    /// Nothing else can drive it — every other mock path returns
    /// `DelegateResponse` or `Err` — which is exactly why that prohibition was
    /// pinned from source, and why the source pin turned out to be defeatable
    /// by a helper-call indirection. A prohibition worth pinning is worth being
    /// able to execute.
    pub(crate) delegate_wrong_variant: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// A one-shot pause after the next delegate run through the lane runner
    /// (see [`PauseAfterNextRun`]). Lets a test hold a loop round-trip
    /// BETWEEN two `process()` calls, with the runner's lock released.
    pub(crate) delegate_pause_after: DelegatePauseSlot,
    /// Called with the delegate key at the start of every scripted delegate
    /// run, on whichever task runs it. Lets a test observe node state WHILE
    /// a run is in progress.
    pub(crate) delegate_run_hook: DelegateRunHook,
    /// A delegate lane runner over this mock's delegate state, when a test
    /// opted in with [`MockWasmRuntime::enable_delegate_lane`]. `None` (the
    /// default) keeps every delegate run on the contract loop, as every test
    /// written before the lane expects.
    pub(crate) delegate_lane: Option<std::sync::Arc<MockDelegateRunner>>,
}

/// The delegate half of [`MockWasmRuntime`], as handles a lane runner can
/// share with the executor.
#[derive(Clone)]
pub(crate) struct MockDelegateState {
    script: DelegateScript,
    calls: DelegateCallLog,
    contexts: DelegateContexts,
    observations: DelegateObservations,
    unregistered: UnregisteredDelegates,
    wrong_variant: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pause_after: DelegatePauseSlot,
    run_hook: DelegateRunHook,
}

/// See [`MockWasmRuntime::delegate_run_hook`].
pub(crate) type DelegateRunHook =
    std::sync::Arc<std::sync::Mutex<Option<Box<dyn FnMut(&DelegateKey) + Send>>>>;

/// Shared slot for a [`PauseAfterNextRun`].
pub(crate) type DelegatePauseSlot = std::sync::Arc<std::sync::Mutex<Option<PauseAfterNextRun>>>;

/// Taken by the next delegate run through [`MockDelegateRunner`]: once that
/// run's `process()` has returned and the runner's lock is released, the
/// caller marks `reached` and waits for one `release` permit.
#[derive(Clone)]
pub(crate) struct PauseAfterNextRun {
    pub(crate) reached: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub(crate) release: std::sync::Arc<tokio::sync::Semaphore>,
}

impl Default for PauseAfterNextRun {
    fn default() -> Self {
        Self {
            reached: std::sync::Arc::default(),
            release: std::sync::Arc::new(tokio::sync::Semaphore::new(0)),
        }
    }
}

/// The mock's delegate runner: one lock around the scripted run, shared by the
/// executor's own delegate calls and the lane, like `PooledDelegateRunner`.
pub(crate) struct MockDelegateRunner {
    state: MockDelegateState,
    lock: tokio::sync::Mutex<()>,
}

impl crate::contract::delegate_lane::DelegateRunner for MockDelegateRunner {
    fn run<'a>(
        &'a self,
        req: DelegateRequest<'a>,
        origin_contract: Option<&'a ContractInstanceId>,
        caller_delegate: Option<&'a DelegateKey>,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&'a UserSecretContext>,
    ) -> futures::future::BoxFuture<'a, Response> {
        Box::pin(async move {
            let result = {
                let _serial = self.lock.lock().await;
                let user = user_context.map(|u| *u.user_id());
                let attestation = Attestation {
                    origin_contract,
                    caller_delegate,
                    connection_scope,
                };
                scripted_delegate_request(&self.state, req, user, user, attestation)
            };
            let pause = self
                .state
                .pause_after
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(pause) = pause {
                pause
                    .reached
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                pause
                    .release
                    .acquire()
                    .await
                    .expect("pause semaphore closed")
                    .forget();
            }
            result
        })
    }
}

impl MockWasmRuntime {
    fn delegate_state(&self) -> MockDelegateState {
        MockDelegateState {
            script: self.delegate_script.clone(),
            calls: self.delegate_calls.clone(),
            contexts: self.delegate_contexts.clone(),
            observations: self.delegate_observations.clone(),
            unregistered: self.unregistered_delegates.clone(),
            wrong_variant: self.delegate_wrong_variant.clone(),
            pause_after: self.delegate_pause_after.clone(),
            run_hook: self.delegate_run_hook.clone(),
        }
    }

    /// Serve client delegate requests on a delegate lane, as the production
    /// pool does. Call before handing the handler to `contract_handling`.
    #[cfg(test)]
    pub(crate) fn enable_delegate_lane(&mut self) {
        self.delegate_lane = Some(std::sync::Arc::new(MockDelegateRunner {
            state: self.delegate_state(),
            lock: tokio::sync::Mutex::new(()),
        }));
    }
}

/// One scripted delegate invocation.
#[derive(Default, Clone)]
pub(crate) struct ScriptedRun {
    /// Messages this invocation emits.
    pub outbound: Vec<OutboundDelegateMsg>,
    /// Context bytes this invocation writes on exit (`None` leaves it alone),
    /// modelling the delegate's `ctx.write()`.
    pub writes_context: Option<Vec<u8>>,
}

impl From<Vec<OutboundDelegateMsg>> for ScriptedRun {
    fn from(outbound: Vec<OutboundDelegateMsg>) -> Self {
        Self {
            outbound,
            writes_context: None,
        }
    }
}

/// What one invocation saw when it entered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DelegateObservation {
    pub delegate_key: DelegateKey,
    /// Inbound message kinds, so a test can tell WHICH logical run this was —
    /// a `UserResponse` is a resume, a `ContractNotification` is the
    /// notification path, and so on. Identifying the run by script position
    /// would not work: the whole point of an interleaving bug is that the runs
    /// arrive in a different order than intended.
    pub inbound_kinds: Vec<&'static str>,
    /// The context this invocation read on entry.
    pub observed_context: Option<Vec<u8>>,
    /// The parameters the run was given (empty for registration requests).
    pub params: Vec<u8>,
    /// The hosted user whose secrets the run was given, or `None` for a run
    /// with no user (`SecretScope::Local`).
    pub secret_user: Option<crate::wasm_runtime::UserId>,
    /// The `MessageOrigin` the real runtime would hand this run, resolved by
    /// the production `resolve_message_origin` from what the executor was
    /// given. Lets a test see, for
    /// instance, that an inter-delegate hop's target observes
    /// `MessageOrigin::Delegate(caller)`.
    pub origin: Option<MessageOrigin>,
    /// The `sender` of each inbound `DelegateMessage`, in order: what a
    /// delegate reads to tell which delegate a message (or a reply) came from.
    pub delegate_message_senders: Vec<DelegateKey>,
}

/// What the executor was told about who is calling, for [`DelegateObservation::origin`].
#[derive(Clone, Copy)]
struct Attestation<'a> {
    origin_contract: Option<&'a ContractInstanceId>,
    caller_delegate: Option<&'a DelegateKey>,
    connection_scope: crate::client_events::ConnectionScope,
}

/// Shared handle to a mock delegate's scripted runs.
pub(crate) type DelegateScript =
    std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<ScriptedRun>>>;

/// Shared handle to the log of delegate invocations.
pub(crate) type DelegateCallLog = std::sync::Arc<std::sync::Mutex<Vec<DelegateKey>>>;

/// Key of the modelled context store: the delegate and the hosted user whose
/// context it is (`None` for a run with no user).
pub(crate) type DelegateContextKey = (DelegateKey, Option<crate::wasm_runtime::UserId>);

/// Shared handle to the modelled context store, one entry per delegate and
/// hosted user.
pub(crate) type DelegateContexts =
    std::sync::Arc<std::sync::Mutex<std::collections::HashMap<DelegateContextKey, Vec<u8>>>>;

/// Shared handle to the per-invocation observation log.
pub(crate) type DelegateObservations = std::sync::Arc<std::sync::Mutex<Vec<DelegateObservation>>>;

/// Shared handle to the mock's per-delegate registered parameters.
pub(crate) type RegisteredParams =
    std::sync::Arc<std::sync::Mutex<HashMap<DelegateKey, Option<Vec<u8>>>>>;

/// Shared handle to the set of delegate keys the mock treats as never registered.
pub(crate) type UnregisteredDelegates =
    std::sync::Arc<std::sync::Mutex<std::collections::HashSet<DelegateKey>>>;

/// Name the inbound variants so an observation can identify its logical run.
fn inbound_kind(msg: &InboundDelegateMsg<'_>) -> &'static str {
    match msg {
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
        _ => "Other",
    }
}

impl ContractRuntimeInterface for MockWasmRuntime {
    fn update_validates(&mut self, key: &ContractKey, _parameters: &Parameters<'_>) -> bool {
        self.update_validates_ids.contains(key.id())
    }

    fn validate_state(
        &mut self,
        key: &ContractKey,
        _parameters: &Parameters<'_>,
        _state: &WrappedState,
        related: &RelatedContracts<'_>,
    ) -> crate::wasm_runtime::RuntimeResult<ValidateResult> {
        let instance_id = key.id();
        let armed = self.validate_overrides.get(instance_id).cloned();
        #[cfg(any(test, feature = "testing"))]
        let armed = armed.or_else(|| sim_hooks::related_requirement(instance_id));
        if let Some(override_behavior) = armed {
            return Ok(match override_behavior {
                ValidateOverride::RequestRelated(ids) => {
                    // First call (related empty) → RequestRelated.
                    // Second call (related populated after fetch) → Valid.
                    let has_populated = related
                        .clone()
                        .into_owned()
                        .states()
                        .any(|(_, s)| s.is_some());
                    if has_populated {
                        ValidateResult::Valid
                    } else {
                        ValidateResult::RequestRelated(ids)
                    }
                }
                ValidateOverride::AlwaysRequestRelated(ids) => ValidateResult::RequestRelated(ids),
                ValidateOverride::Invalid => ValidateResult::Invalid,
                ValidateOverride::EmptyRequestRelated => ValidateResult::RequestRelated(vec![]),
                ValidateOverride::ValidWhen(valid) => {
                    if valid(_state.as_ref()) {
                        ValidateResult::Valid
                    } else {
                        ValidateResult::Invalid
                    }
                }
                ValidateOverride::Record(seen) => {
                    seen.lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(_state.as_ref().to_vec());
                    ValidateResult::Valid
                }
                ValidateOverride::Block(gate) => {
                    gate.wait();
                    ValidateResult::Valid
                }
                ValidateOverride::ValidWhenRelated { ids, valid } => {
                    let owned = related.clone().into_owned();
                    let first = owned.states().find_map(|(_, s)| s.as_ref());
                    match first {
                        None => ValidateResult::RequestRelated(ids),
                        Some(s) if valid(s.as_ref()) => ValidateResult::Valid,
                        Some(_) => ValidateResult::Invalid,
                    }
                }
                ValidateOverride::RequestRelatedRecording { ids, seen } => {
                    let owned = related.clone().into_owned();
                    let n = owned.states().filter(|(_, s)| s.is_some()).count();
                    seen.lock().unwrap_or_else(|e| e.into_inner()).push(n);
                    if n > 0 {
                        ValidateResult::Valid
                    } else {
                        ValidateResult::RequestRelated(ids)
                    }
                }
                ValidateOverride::ValidWhenStateAndRelated { ids, valid } => {
                    let owned = related.clone().into_owned();
                    let first = owned.states().find_map(|(_, s)| s.as_ref());
                    match first {
                        None => ValidateResult::RequestRelated(ids),
                        Some(r) if valid(_state.as_ref(), r.as_ref()) => ValidateResult::Valid,
                        Some(_) => ValidateResult::Invalid,
                    }
                }
                ValidateOverride::ErrorWhen { when, error } => {
                    if !when(_state.as_ref()) {
                        return Ok(ValidateResult::Valid);
                    }
                    return Err(error());
                }
                ValidateOverride::RequestRelatedThenError { ids, error } => {
                    let populated = related
                        .clone()
                        .into_owned()
                        .states()
                        .any(|(_, s)| s.is_some());
                    if populated {
                        return Err(error());
                    }
                    ValidateResult::RequestRelated(ids)
                }
                ValidateOverride::HostTimeoutWhen(when) => {
                    if !when(_state.as_ref()) {
                        return Ok(ValidateResult::Valid);
                    }
                    return Err(crate::wasm_runtime::ContractError::from(
                        crate::wasm_runtime::ContractExecError::MaxComputeTimeExceeded,
                    ));
                }
                ValidateOverride::GuestErrorWhen(when) => {
                    if !when(_state.as_ref()) {
                        return Ok(ValidateResult::Valid);
                    }
                    return Err(crate::wasm_runtime::ContractError::from(
                        crate::wasm_runtime::ContractExecError::ContractError(
                            freenet_stdlib::prelude::ContractError::Deser(
                                "mock validate_state deserialization failure".into(),
                            ),
                        ),
                    ));
                }
            });
        }
        Ok(ValidateResult::Valid)
    }

    fn update_state(
        &mut self,
        _key: &ContractKey,
        _parameters: &Parameters<'_>,
        _state: &WrappedState,
        update_data: &[UpdateData<'_>],
    ) -> crate::wasm_runtime::RuntimeResult<UpdateModification<'static>> {
        // If a per-contract override is wired, replay the production
        // require-then-merge flow: first call (no RelatedState in the
        // update_data slice) returns `requires`; once the bridged path
        // re-attempts with `RelatedState` entries appended, fall through
        // to the default merge.
        #[cfg(any(test, feature = "testing"))]
        let sim_override = sim_hooks::on_update_state(_key.id())
            .filter(|_| !self.update_overrides.contains_key(_key.id()));
        #[cfg(not(any(test, feature = "testing")))]
        let sim_override: Option<UpdateOverride> = None;
        if let Some(override_) = self
            .update_overrides
            .get(_key.id())
            .cloned()
            .or(sim_override)
        {
            match override_ {
                UpdateOverride::RequiresRelated(ids) => {
                    let has_related = update_data
                        .iter()
                        .any(|u| matches!(u, UpdateData::RelatedState { .. }));
                    if !has_related {
                        let related: Vec<RelatedContract> = ids
                            .iter()
                            .map(|id| RelatedContract {
                                contract_instance_id: *id,
                                mode: RelatedMode::StateOnce,
                            })
                            .collect();
                        return Ok(UpdateModification::requires(related)
                            .map_err(|e| anyhow::anyhow!("{e}"))?);
                    }
                }
                UpdateOverride::AlwaysRequiresRelated(ids) => {
                    let related: Vec<RelatedContract> = ids
                        .iter()
                        .map(|id| RelatedContract {
                            contract_instance_id: *id,
                            mode: RelatedMode::StateOnce,
                        })
                        .collect();
                    return Ok(UpdateModification::requires(related)
                        .map_err(|e| anyhow::anyhow!("{e}"))?);
                }
                UpdateOverride::RejectInvalidUpdate { reason } => {
                    // Simulate the WASM contract returning InvalidUpdateWithInfo
                    // (e.g., "New state version X must be higher than current version X").
                    // This produces an error that `ExecutorError::is_invalid_update_rejection()`
                    // must classify as a benign idempotent-push rejection.
                    use crate::wasm_runtime::ContractExecError;
                    use freenet_stdlib::prelude::ContractError as StdlibContractError;
                    let inner_err = StdlibContractError::InvalidUpdateWithInfo { reason };
                    return Err(crate::wasm_runtime::ContractError::from(
                        ContractExecError::ContractError(inner_err),
                    ));
                }
                UpdateOverride::NonIdempotent(counter) => {
                    // Pick the "logical" input state — same precedence as
                    // the default branch — then prepend a monotonically-
                    // increasing 8-byte counter. Re-running with the
                    // produced state as input still bumps the counter,
                    // so the result is byte-different every call.
                    let logical = update_data
                        .iter()
                        .find_map(|u| match u {
                            UpdateData::State(s) => Some(s.as_ref().to_vec()),
                            UpdateData::Delta(d) => Some(d.as_ref().to_vec()),
                            UpdateData::StateAndDelta { state, .. } => {
                                Some(state.as_ref().to_vec())
                            }
                            UpdateData::RelatedState { .. }
                            | UpdateData::RelatedDelta { .. }
                            | UpdateData::RelatedStateAndDelta { .. } => None,
                            // `UpdateData` is `#[non_exhaustive]`; allow future
                            // variants to fall through to the `_state` fallback.
                            _ => None,
                        })
                        .unwrap_or_else(|| _state.as_ref().to_vec());
                    let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut out = Vec::with_capacity(8 + logical.len().saturating_sub(8));
                    out.extend_from_slice(&n.to_le_bytes());
                    // Strip any prior counter prefix so the state stays a
                    // fixed size — matching the 464-byte shape we saw in
                    // production rather than growing unboundedly.
                    let tail_start = logical.len().min(8);
                    out.extend_from_slice(&logical[tail_start..]);
                    return Ok(UpdateModification::valid(out.into()));
                }
                UpdateOverride::ReorderBytes => {
                    // Same logical-input precedence as the other overrides,
                    // then rotate: byte-different output, identical byte
                    // multiset (the #4295 serialization-flutter shape).
                    let mut out = update_data
                        .iter()
                        .find_map(|u| match u {
                            UpdateData::State(s) => Some(s.as_ref().to_vec()),
                            UpdateData::Delta(d) => Some(d.as_ref().to_vec()),
                            UpdateData::StateAndDelta { state, .. } => {
                                Some(state.as_ref().to_vec())
                            }
                            UpdateData::RelatedState { .. }
                            | UpdateData::RelatedDelta { .. }
                            | UpdateData::RelatedStateAndDelta { .. } => None,
                            // `UpdateData` is `#[non_exhaustive]`; fall
                            // through to the `_state` fallback.
                            _ => None,
                        })
                        .unwrap_or_else(|| _state.as_ref().to_vec());
                    if !out.is_empty() {
                        out.rotate_left(1);
                    }
                    return Ok(UpdateModification::valid(out.into()));
                }
                UpdateOverride::CanonicalizeOnce => {
                    // Canonical form: leading 0xFF marker bytes stripped.
                    // Non-canonical input → normalized output (a genuine
                    // multiset change). Canonical input → returned
                    // unchanged (fixpoint).
                    let logical = update_data
                        .iter()
                        .find_map(|u| match u {
                            UpdateData::State(s) => Some(s.as_ref().to_vec()),
                            UpdateData::Delta(d) => Some(d.as_ref().to_vec()),
                            UpdateData::StateAndDelta { state, .. } => {
                                Some(state.as_ref().to_vec())
                            }
                            UpdateData::RelatedState { .. }
                            | UpdateData::RelatedDelta { .. }
                            | UpdateData::RelatedStateAndDelta { .. } => None,
                            // `UpdateData` is `#[non_exhaustive]`; fall
                            // through to the `_state` fallback.
                            _ => None,
                        })
                        .unwrap_or_else(|| _state.as_ref().to_vec());
                    let canonical_start = logical
                        .iter()
                        .position(|b| *b != 0xFF)
                        .unwrap_or(logical.len());
                    let out = logical[canonical_start..].to_vec();
                    return Ok(UpdateModification::valid(out.into()));
                }
                UpdateOverride::TryMergeWith(merge) => {
                    let mut out = _state.as_ref().to_vec();
                    for update in update_data {
                        if let UpdateData::State(incoming) = update {
                            let Some(next) = merge(&out, incoming.as_ref()) else {
                                use crate::wasm_runtime::ContractExecError;
                                use freenet_stdlib::prelude::ContractError as StdlibContractError;
                                let inner_err = StdlibContractError::InvalidUpdateWithInfo {
                                    reason: "merge refused".into(),
                                };
                                return Err(crate::wasm_runtime::ContractError::from(
                                    ContractExecError::ContractError(inner_err),
                                ));
                            };
                            out = next;
                        }
                    }
                    return Ok(UpdateModification::valid(out.into()));
                }
                UpdateOverride::RequiresRelatedWhen {
                    related,
                    needs,
                    merge,
                } => {
                    let has_related = update_data
                        .iter()
                        .any(|u| matches!(u, UpdateData::RelatedState { .. }));
                    if !has_related && needs(_state.as_ref()) {
                        return Ok(UpdateModification::requires(vec![RelatedContract {
                            contract_instance_id: related,
                            mode: RelatedMode::StateOnce,
                        }])
                        .map_err(|e| anyhow::anyhow!("{e}"))?);
                    }
                    let mut out = _state.as_ref().to_vec();
                    for update in update_data {
                        if let UpdateData::State(incoming) = update {
                            out = merge(&out, incoming.as_ref());
                        }
                    }
                    return Ok(UpdateModification::valid(out.into()));
                }
                #[cfg(any(test, feature = "testing"))]
                UpdateOverride::MergeByVersion => {
                    let out = sim_hooks::fold_by_version(_state.as_ref(), update_data);
                    return Ok(UpdateModification::valid(out.into()));
                }
                UpdateOverride::MergeWith(merge) => {
                    let mut out = _state.as_ref().to_vec();
                    for update in update_data {
                        if let UpdateData::State(incoming) = update {
                            out = merge(&out, incoming.as_ref());
                        }
                    }
                    return Ok(UpdateModification::valid(out.into()));
                }
            }
        }
        // Accept the last full state or delta from update_data as the new state
        let mut new_state = None;
        for ud in update_data {
            match ud {
                UpdateData::State(state) => {
                    new_state = Some(state.clone().into_owned());
                }
                UpdateData::Delta(delta) => {
                    new_state = Some(State::from(delta.as_ref().to_vec()));
                }
                UpdateData::StateAndDelta { state, .. } => {
                    new_state = Some(state.clone().into_owned());
                }
                UpdateData::RelatedState { .. }
                | UpdateData::RelatedDelta { .. }
                | UpdateData::RelatedStateAndDelta { .. } => {
                    // Ignore related data for the merge
                }
                // `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0.
                // Mock-only path: ignore future variants for the merge.
                _ => {}
            }
        }
        match new_state {
            Some(state) => Ok(UpdateModification::valid(state)),
            None => Ok(UpdateModification::valid(_state.as_ref().to_vec().into())),
        }
    }

    fn summarize_state(
        &mut self,
        _key: &ContractKey,
        _parameters: &Parameters<'_>,
        state: &WrappedState,
    ) -> crate::wasm_runtime::RuntimeResult<StateSummary<'static>> {
        Ok(StateSummary::from(
            blake3::hash(state.as_ref()).as_bytes().to_vec(),
        ))
    }

    fn get_state_delta(
        &mut self,
        _key: &ContractKey,
        _parameters: &Parameters<'_>,
        state: &WrappedState,
        summary: &StateSummary<'_>,
    ) -> crate::wasm_runtime::RuntimeResult<StateDelta<'static>> {
        if self
            .get_state_delta_error_when
            .is_some_and(|pred| pred(summary.as_ref()))
        {
            return Err(crate::wasm_runtime::ContractError::from(
                crate::wasm_runtime::ContractExecError::ContractError(
                    freenet_stdlib::prelude::ContractError::Deser(
                        "cbor decode failed: Io(EndOfFile(()))".to_string(),
                    ),
                ),
            ));
        }
        // Pessimistic: always return the full state as the delta
        Ok(StateDelta::from(state.as_ref().to_vec()))
    }
}

impl ContractStoreBridge for MockWasmRuntime {
    fn code_hash_from_id(&self, id: &ContractInstanceId) -> Option<CodeHash> {
        self.contract_store.code_hash_from_id(id)
    }

    fn fetch_contract_code(
        &self,
        key: &ContractKey,
        params: &Parameters<'_>,
    ) -> Option<ContractContainer> {
        self.contract_store.fetch_contract(key, params)
    }

    fn code_blob_stored(&self, code_hash: &CodeHash) -> bool {
        self.contract_store.code_blob_stored(code_hash)
    }

    fn fetch_code_by_hash(
        &self,
        code_hash: &CodeHash,
    ) -> Option<std::sync::Arc<ContractCode<'static>>> {
        self.contract_store.fetch_code_by_hash(code_hash)
    }

    fn store_contract(&mut self, contract: ContractContainer) -> Result<(), anyhow::Error> {
        self.contract_store.store_contract(contract)
    }

    fn remove_contract(&mut self, key: &ContractKey) -> Result<(), anyhow::Error> {
        self.contract_store.remove_contract(key)
    }
}

impl crate::wasm_runtime::ContractRuntimeBridge for MockWasmRuntime {}

/// The scripted delegate run behind both `execute_delegate_request` and
/// `execute_delegate_hop`, and behind the mock lane runner. `context_user`
/// selects the context entry, as in the real runtime.
fn scripted_delegate_request(
    state: &MockDelegateState,
    req: DelegateRequest<'_>,
    secret_user: Option<crate::wasm_runtime::UserId>,
    context_user: Option<crate::wasm_runtime::UserId>,
    attestation: Attestation<'_>,
) -> Response {
    // Scripted, for the #5544 park/resume tests. Without a script this
    // stays the "not supported" error it has always been, so no existing
    // test changes behaviour.
    let key = req.key().clone();
    if let Some(hook) = state
        .run_hook
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_mut()
    {
        hook(&key);
    }
    if state
        .wrong_variant
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        // An internal invariant violation: the executor answering a
        // delegate request with something that is not a delegate response.
        // Any non-delegate variant does; `StreamChunk` is simply the
        // cheapest to construct.
        return Ok(freenet_stdlib::client_api::HostResponse::StreamChunk {
            stream_id: 0,
            index: 0,
            total: 1,
            data: Default::default(),
        });
    }

    if state.unregistered.lock().unwrap().contains(&key) {
        return Err(ExecutorError::request(
            freenet_stdlib::client_api::DelegateError::Missing(key),
        ));
    }

    // Model the real `DelegateContextCache` read-modify-write around every
    // invocation (#5544 S7): read on entry, record what was seen, write on
    // exit. Same key (delegate and hosted user), same last-write-wins
    // semantics as the runtime's.
    let context_key: DelegateContextKey = (key.clone(), context_user);
    let observed_context = state.contexts.lock().unwrap().get(&context_key).cloned();
    // Only `ApplicationMessages` carries inbound to classify; the
    // registration variants carry none. The wildcard is required by
    // `#[non_exhaustive]` and is listed alongside the known variants so a
    // future one is not silently swallowed.
    let (inbound_kinds, params, delegate_message_senders): (
        Vec<&'static str>,
        Vec<u8>,
        Vec<DelegateKey>,
    ) = match &req {
        DelegateRequest::ApplicationMessages {
            inbound, params, ..
        } => (
            inbound.iter().map(inbound_kind).collect(),
            params.as_ref().to_vec(),
            inbound
                .iter()
                .filter_map(|m| {
                    if let InboundDelegateMsg::DelegateMessage(dm) = m {
                        Some(dm.sender.clone())
                    } else {
                        None
                    }
                })
                .collect(),
        ),
        DelegateRequest::RegisterDelegate { .. } | DelegateRequest::UnregisterDelegate(_) | _ => {
            (Vec::new(), Vec::new(), Vec::new())
        }
    };

    let origin = super::runtime::resolve_message_origin(
        attestation.caller_delegate,
        attestation.origin_contract,
        attestation.connection_scope,
    );
    let script = state.script.lock().unwrap().pop_front();
    let record = |rt: &MockDelegateState, writes: Option<Vec<u8>>| {
        rt.calls.lock().unwrap().push(key.clone());
        rt.observations.lock().unwrap().push(DelegateObservation {
            delegate_key: key.clone(),
            inbound_kinds: inbound_kinds.clone(),
            observed_context: observed_context.clone(),
            params: params.clone(),
            secret_user,
            origin: origin.clone(),
            delegate_message_senders: delegate_message_senders.clone(),
        });
        if let Some(bytes) = writes {
            rt.contexts
                .lock()
                .unwrap()
                .insert(context_key.clone(), bytes);
        }
    };

    let Some(run) = script else {
        if state.calls.lock().unwrap().is_empty() {
            return Err(ExecutorError::other(anyhow::anyhow!(
                "delegates not supported in MockWasmRuntime"
            )));
        }
        // Script exhausted after a real scripted run: the delegate has
        // nothing more to say. Record the entry so exclusion assertions
        // still see it.
        record(state, None);
        return Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse {
            key,
            values: Vec::new(),
        });
    };
    record(state, run.writes_context);
    Ok(freenet_stdlib::client_api::HostResponse::DelegateResponse {
        key,
        values: run.outbound,
    })
}

impl ContractExecutor for Executor<MockWasmRuntime, MockStateStorage> {
    fn lookup_key(&self, instance_id: &ContractInstanceId) -> Option<ContractKey> {
        self.bridged_lookup_key(instance_id)
    }

    /// Keeps the state (the mock has no disk to reclaim), but a contract whose
    /// validate RECORDS (`ValidateOverride::Record`) also records its eviction
    /// there as `b"evicted"`, so a test can read the order the loop ran a PUT
    /// and an `EvictContract` in.
    async fn remove_contract(
        &mut self,
        key: &ContractKey,
        _expected_generation: u64,
    ) -> Result<(), ExecutorError> {
        if let Some(ValidateOverride::Record(seen)) = self.runtime.validate_overrides.get(key.id())
        {
            seen.lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(b"evicted".to_vec());
        }
        Ok(())
    }

    fn delegate_capabilities(
        &self,
    ) -> Option<std::sync::Arc<crate::contract::delegate_capabilities::DelegateCapabilities>> {
        self.runtime.capabilities.clone()
    }

    fn delegate_code(&self, key: &DelegateKey) -> Option<Vec<u8>> {
        self.runtime.delegate_codes.get(key).cloned()
    }

    fn inherited_origins_of(&self, key: &DelegateKey) -> Vec<ContractInstanceId> {
        self.runtime
            .inherited_origins
            .get(key)
            .cloned()
            .unwrap_or_default()
    }

    fn registered_delegate_params(
        &self,
        key: &DelegateKey,
    ) -> Result<Parameters<'static>, crate::wasm_runtime::ParamsUnavailable> {
        use crate::wasm_runtime::ParamsUnavailable;
        if let Some(entry) = self.runtime.registered_params.lock().unwrap().get(key) {
            return entry
                .clone()
                .map(Parameters::from)
                .ok_or(ParamsUnavailable::NoRecord);
        }
        if self
            .runtime
            .unregistered_delegates
            .lock()
            .unwrap()
            .contains(key)
        {
            return Err(ParamsUnavailable::NotRegistered);
        }
        Ok(Parameters::from(Vec::<u8>::new()))
    }

    fn op_manager_handle(&self) -> Option<std::sync::Arc<crate::node::OpManager>> {
        self.op_manager.clone()
    }

    fn fetch_code_by_hash(
        &self,
        code_hash: &CodeHash,
    ) -> Option<std::sync::Arc<ContractCode<'static>>> {
        self.runtime.fetch_code_by_hash(code_hash)
    }

    async fn fetch_contract(
        &mut self,
        key: ContractKey,
        return_contract_code: bool,
    ) -> Result<(Option<WrappedState>, Option<ContractContainer>), ExecutorError> {
        self.bridged_fetch_contract(key, return_contract_code).await
    }

    async fn upsert_contract_state(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
    ) -> Result<UpsertResult, ExecutorError> {
        self.bridged_upsert_contract_state(key, update, related_contracts, code)
            .await
    }

    async fn upsert_contract_state_with_policy(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
        broadcast_policy: super::UpsertBroadcastPolicy,
    ) -> Result<UpsertResult, ExecutorError> {
        self.bridged_upsert_contract_state_with_policy(
            key,
            update,
            related_contracts,
            code,
            broadcast_policy,
        )
        .await
    }

    async fn upsert_contract_state_deferrable(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
    ) -> Result<UpsertOutcome, ExecutorError> {
        super::runtime::bridged_upsert_outcome(
            self.bridged_upsert_contract_state_inner(
                key,
                update,
                related_contracts,
                code,
                true,
                super::UpsertBroadcastPolicy::Always,
            )
            .await,
        )
    }

    async fn upsert_contract_state_deferrable_with_policy(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
        broadcast_policy: super::UpsertBroadcastPolicy,
    ) -> Result<UpsertOutcome, ExecutorError> {
        super::runtime::bridged_upsert_outcome(
            self.bridged_upsert_contract_state_inner(
                key,
                update,
                related_contracts,
                code,
                true,
                broadcast_policy,
            )
            .await,
        )
    }

    fn register_contract_notifier(
        &mut self,
        instance_id: ContractInstanceId,
        cli_id: ClientId,
        notification_ch: tokio::sync::mpsc::Sender<crate::client_events::HostNotification>,
        summary: Option<StateSummary<'_>>,
        user: Option<crate::wasm_runtime::UserId>,
    ) -> Result<(), Box<RequestError>> {
        self.bridged_register_contract_notifier(instance_id, cli_id, notification_ch, summary, user)
    }

    fn remove_client(&mut self, client_id: ClientId) {
        self.bridged_remove_client(client_id)
    }

    fn remove_client_subscription(
        &mut self,
        instance_id: ContractInstanceId,
        client_id: ClientId,
    ) -> bool {
        self.bridged_remove_client_subscription(instance_id, client_id)
    }

    async fn execute_delegate_request(
        &mut self,
        req: DelegateRequest<'_>,
        origin_contract: Option<&ContractInstanceId>,
        caller_delegate: Option<&DelegateKey>,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&UserSecretContext>,
    ) -> Response {
        if let Some(runner) = self.runtime.delegate_lane.clone() {
            use crate::contract::delegate_lane::DelegateRunner;
            return runner
                .run(
                    req,
                    origin_contract,
                    caller_delegate,
                    connection_scope,
                    user_context,
                )
                .await;
        }
        let user = user_context.map(|u| *u.user_id());
        let attestation = Attestation {
            origin_contract,
            caller_delegate,
            connection_scope,
        };
        scripted_delegate_request(&self.runtime.delegate_state(), req, user, user, attestation)
    }

    fn delegate_runner(
        &self,
    ) -> Option<std::sync::Arc<dyn crate::contract::delegate_lane::DelegateRunner>> {
        self.runtime
            .delegate_lane
            .clone()
            .map(|r| r as std::sync::Arc<dyn crate::contract::delegate_lane::DelegateRunner>)
    }

    async fn execute_delegate_hop(
        &mut self,
        req: DelegateRequest<'_>,
        caller_delegate: &DelegateKey,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&UserSecretContext>,
    ) -> Response {
        if let Some(runner) = self.runtime.delegate_lane.clone() {
            use crate::contract::delegate_lane::DelegateRunner;
            // The hop's attested caller rides through the runner, as in
            // `RuntimePool::execute_delegate_hop`.
            return runner
                .run(
                    req,
                    None,
                    Some(caller_delegate),
                    connection_scope,
                    user_context,
                )
                .await;
        }
        let user = user_context.map(|u| *u.user_id());
        let attestation = Attestation {
            origin_contract: None,
            caller_delegate: Some(caller_delegate),
            connection_scope,
        };
        scripted_delegate_request(&self.runtime.delegate_state(), req, user, user, attestation)
    }

    fn hosted_mode(&self) -> bool {
        self.hosted_mode
    }

    fn take_delegate_context(
        &mut self,
        delegate: &DelegateKey,
        user: Option<&crate::wasm_runtime::UserId>,
    ) -> Option<Vec<u8>> {
        self.runtime
            .delegate_contexts
            .lock()
            .unwrap()
            .remove(&(delegate.clone(), user.copied()))
    }

    fn restore_delegate_context(
        &mut self,
        delegate: &DelegateKey,
        user: Option<&crate::wasm_runtime::UserId>,
        context: Vec<u8>,
    ) {
        self.runtime
            .delegate_contexts
            .lock()
            .unwrap()
            .insert((delegate.clone(), user.copied()), context);
    }

    fn get_subscription_info(&self) -> Vec<crate::message::SubscriptionInfo> {
        self.get_subscription_info()
    }

    async fn summarize_contract_state(
        &mut self,
        key: ContractKey,
    ) -> Result<StateSummary<'static>, ExecutorError> {
        self.bridged_summarize_contract_state(key).await
    }

    async fn get_contract_state_delta(
        &mut self,
        key: ContractKey,
        their_summary: StateSummary<'static>,
    ) -> Result<StateDelta<'static>, ExecutorError> {
        self.bridged_get_contract_state_delta(key, their_summary)
            .await
    }
}

impl Executor<MockWasmRuntime, MockStateStorage> {
    pub async fn new_mock_wasm(
        _identifier: &str,
        shared_storage: MockStateStorage,
        contract_store: Option<InMemoryContractStore>,
        op_manager: Option<std::sync::Arc<crate::node::OpManager>>,
    ) -> anyhow::Result<Self> {
        let state_store =
            crate::wasm_runtime::StateStore::new(shared_storage.clone(), 10_000_000).unwrap();

        let runtime = MockWasmRuntime {
            contract_store: contract_store.unwrap_or_default(),
            validate_overrides: HashMap::new(),
            update_overrides: HashMap::new(),
            get_state_delta_error_when: None,
            update_validates_ids: Default::default(),
            delegate_script: DelegateScript::default(),
            delegate_calls: DelegateCallLog::default(),
            delegate_contexts: DelegateContexts::default(),
            delegate_observations: DelegateObservations::default(),
            capabilities: None,
            delegate_codes: HashMap::new(),
            inherited_origins: HashMap::new(),
            registered_params: RegisteredParams::default(),
            unregistered_delegates: UnregisteredDelegates::default(),
            delegate_wrong_variant: std::sync::Arc::default(),
            delegate_pause_after: std::sync::Arc::default(),
            delegate_run_hook: std::sync::Arc::default(),
            delegate_lane: None,
        };

        let executor = Executor::new(
            state_store,
            || Ok(()),
            OperationMode::Local,
            runtime,
            op_manager,
        )
        .await?;
        executor.share_summary_cache_with_op_manager();
        Ok(executor)
    }

    /// Like [`new_mock_wasm`](Self::new_mock_wasm) but with an UNCACHED
    /// `StateStore`, so every state load hits the backing storage (and is
    /// therefore observable via `MockStateStorage::get_count`). Used by the
    /// summarize/delta change-detector tests to prove the fast path skips the
    /// state load+hash entirely on an unchanged contract — with the moka state
    /// cache on, a load would be served from memory and the `get_count` probe
    /// could not distinguish fast path from slow path.
    #[cfg(test)]
    pub async fn new_mock_wasm_uncached(
        _identifier: &str,
        shared_storage: MockStateStorage,
    ) -> anyhow::Result<Self> {
        let state_store = crate::wasm_runtime::StateStore::new_uncached(shared_storage);

        let runtime = MockWasmRuntime {
            contract_store: InMemoryContractStore::default(),
            validate_overrides: HashMap::new(),
            update_overrides: HashMap::new(),
            get_state_delta_error_when: None,
            update_validates_ids: Default::default(),
            delegate_script: DelegateScript::default(),
            delegate_calls: DelegateCallLog::default(),
            delegate_contexts: DelegateContexts::default(),
            delegate_observations: DelegateObservations::default(),
            capabilities: None,
            delegate_codes: HashMap::new(),
            inherited_origins: HashMap::new(),
            registered_params: RegisteredParams::default(),
            unregistered_delegates: UnregisteredDelegates::default(),
            delegate_wrong_variant: std::sync::Arc::default(),
            delegate_pause_after: std::sync::Arc::default(),
            delegate_run_hook: std::sync::Arc::default(),
            delegate_lane: None,
        };

        Executor::new(state_store, || Ok(()), OperationMode::Local, runtime, None).await
    }

    /// Like [`new_mock_wasm_uncached`](Self::new_mock_wasm_uncached) but also wires
    /// a real `OpManager`, so `Ring::hosting_contracts_count()` reflects contracts
    /// hosted via `op_manager.ring.host_contract(..)`. Used by the summary-cache
    /// sizing test to prove `ensure_cache_covers_hosted_set` grows the caches to
    /// the live hosted count (observable via `MockStateStorage::get_count`).
    #[cfg(test)]
    pub async fn new_mock_wasm_uncached_with_op_manager(
        _identifier: &str,
        shared_storage: MockStateStorage,
        op_manager: std::sync::Arc<crate::node::OpManager>,
    ) -> anyhow::Result<Self> {
        let state_store = crate::wasm_runtime::StateStore::new_uncached(shared_storage);

        let runtime = MockWasmRuntime {
            contract_store: InMemoryContractStore::default(),
            validate_overrides: HashMap::new(),
            update_overrides: HashMap::new(),
            get_state_delta_error_when: None,
            update_validates_ids: Default::default(),
            delegate_script: DelegateScript::default(),
            delegate_calls: DelegateCallLog::default(),
            delegate_contexts: DelegateContexts::default(),
            delegate_observations: DelegateObservations::default(),
            capabilities: None,
            delegate_codes: HashMap::new(),
            inherited_origins: HashMap::new(),
            registered_params: RegisteredParams::default(),
            unregistered_delegates: UnregisteredDelegates::default(),
            delegate_wrong_variant: std::sync::Arc::default(),
            delegate_pause_after: std::sync::Arc::default(),
            delegate_run_hook: std::sync::Arc::default(),
            delegate_lane: None,
        };

        Executor::new(
            state_store,
            || Ok(()),
            OperationMode::Local,
            runtime,
            Some(op_manager),
        )
        .await
    }

    /// Mutable access to the inner `MockWasmRuntime` so tests can install
    /// per-contract `validate_overrides` / `update_overrides` after the
    /// executor is wrapped in a handler. The `runtime` field is private to
    /// the `executor` module, so this accessor exists to surface it.
    #[cfg(test)]
    pub(crate) fn mock_runtime_mut(&mut self) -> &mut MockWasmRuntime {
        &mut self.runtime
    }
}
