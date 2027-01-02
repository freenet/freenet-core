mod contract;
mod contract_store;
mod delegate;
pub(crate) mod delegate_api;
pub(crate) mod delegate_interest;
mod delegate_store;
pub(crate) mod delegate_subscriptions;
pub(crate) mod engine;
pub use engine::compile_worker::metrics::CompileTelemetry;
mod error;
mod guest_mem;
pub(crate) mod mock_state_storage;
mod module_cache;
mod native_api;
mod runtime;
pub mod secret_export;
pub mod secret_snapshots;
mod secrets_store;
// Narrow re-export rather than making `secrets_store` crate-visible: this is the one
// correct way in this codebase to create a secret file (owner-only AT CREATION, not
// chmod-ed afterwards), and the conformance focus salt needs it too. Widening the
// whole module for one helper would expose the secrets store's internals crate-wide
// for convenience.
pub(crate) use secrets_store::kek_check::kek_mismatch_detected;
#[cfg(test)]
pub(crate) use secrets_store::read_failures::FailureKind;
pub(crate) use secrets_store::read_failures::{SECRET_READ_FAILURES, SecretReadFailures};
pub(crate) use secrets_store::sweep::create_owner_only;
pub(crate) use secrets_store::{refused_unauthenticated_overwrites, refused_under_kek_mismatch};
pub(crate) mod simulation_runtime;
mod state_store;
#[cfg(all(test, feature = "wasmtime-backend"))]
pub(crate) mod tests;

pub(crate) use contract::{
    ContractRuntimeBridge, ContractRuntimeInterface, ContractStoreBridge, classify_compile_result,
    classify_result,
};
pub use contract_store::{ContractStore, SharedCodeCache, SharedContractIndex, new_code_cache};
pub(crate) use delegate::{DelegateExecError, DelegateRuntimeInterface};
pub(crate) use delegate_store::key_derives_from;
pub use delegate_store::{
    DelegateStore, ParamsUnavailable, SharedDelegateCodeCache, SharedDelegateIndex,
    registered_params,
};

/// The per-node store state every pool executor's `ContractStore` and
/// `DelegateStore` share, rather than each building its own.
///
/// Bundled instead of passed as four parallel arguments because they must be
/// adopted together: an executor that shares the index but not the byte cache
/// (the pre-#5268 shape) silently keeps `pool_size` copies of the same WASM,
/// and an executor that shares neither cannot see a delegate a sibling
/// registered. Cloning this is cheap: every field but the flag is a handle.
#[derive(Clone)]
pub struct SharedStores {
    pub contract_index: SharedContractIndex,
    pub contract_code: SharedCodeCache,
    pub delegate_index: SharedDelegateIndex,
    pub delegate_code: SharedDelegateCodeCache,
    /// Whether the `DelegateStore` built from these deletes temporary `.reg`
    /// records and `.wasm` blobs. `false` here; set only for the delegate
    /// executor's store
    /// (`ExecutorFactory::create_delegate_executor`). See
    /// `DelegateStore::new_with_shared`.
    pub clean_delegate_tmp_records: bool,
}

impl SharedStores {
    /// Build one set of shared handles, each byte cache bounded by `max_size`.
    #[allow(dead_code)]
    pub fn new(max_size: u64) -> Self {
        Self {
            contract_index: std::sync::Arc::new(crate::util::compact_dashmap()),
            contract_code: contract_store::new_code_cache(max_size),
            delegate_index: std::sync::Arc::new(crate::util::compact_dashmap()),
            delegate_code: delegate_store::new_code_cache(max_size),
            clean_delegate_tmp_records: false,
        }
    }

    /// Build one set of shared handles reusing an existing contract-code cache
    /// (shared with `OpManager` for #5707 code-hash-first lookups so the node
    /// keeps a single `SOURCE_CODE_CACHE_MAX_BYTES` contract-code cache).
    pub fn with_contract_code(max_size: u64, contract_code: SharedCodeCache) -> Self {
        Self {
            contract_index: std::sync::Arc::new(crate::util::compact_dashmap()),
            contract_code,
            delegate_index: std::sync::Arc::new(crate::util::compact_dashmap()),
            delegate_code: delegate_store::new_code_cache(max_size),
            clean_delegate_tmp_records: false,
        }
    }
}
pub(crate) use engine::compile_limits::MAX_MODULE_BYTES;
pub(crate) use engine::{
    BackendEngine, DELEGATE_STORE_ARENA_BYTES, STORE_ARENA_FALLBACK_TOTAL_RAM_BYTES,
    store_arena_budget_for,
};
pub(crate) use error::{
    ContractError, DELEGATE_HOSTED_RUN_WITHOUT_USER, DELEGATE_PARAMS_MISMATCH,
    DELEGATE_UNREGISTER_HOSTED, DELEGATE_UNREGISTER_NOT_LOCAL, RuntimeInnerError, RuntimeResult,
};
pub use mock_state_storage::MockStateStorage;
// Linux: the compile worker sizes against the same min(MemTotal, cgroup).
#[cfg(any(test, target_os = "linux"))]
pub(crate) use module_cache::combine_ram_limits;
pub use module_cache::default_module_cache_budget_bytes;
pub(crate) use module_cache::{
    DELEGATE_MODULE_CACHE_BUDGET_DIVISOR, InterestPredicate, ModuleCache, ModuleCacheMetrics,
    default_module_cache_budget_bytes_for_profile, evict_idle, read_own_anon_rss_bytes,
    read_own_rss_bytes, read_total_ram_bytes,
};
// Only `contract::executor::declared_cache_ceiling` reads this through the
// module root, and that is test-only since #5647.
#[cfg(test)]
pub(crate) use module_cache::budget_for_ram;
// Clamp bounds are referenced only by the config-default round-trip test, which
// asserts the resolved default lands within [MIN, MAX] without hardcoding the
// byte values (so the test can't drift from the clamp). Gated to test builds so
// the re-export isn't an unused import under `-D warnings` in release.
#[cfg(test)]
pub(crate) use module_cache::{
    MAX_DEFAULT_MODULE_CACHE_BUDGET_BYTES, MIN_DEFAULT_MODULE_CACHE_BUDGET_BYTES, MODULE_MAX_IDLE,
};
#[cfg(test)]
pub(crate) use native_api::new_delegate_context_cache;
pub(crate) use native_api::{
    DELEGATE_CONTEXT_FALLBACK_TOTAL_RAM_BYTES, DelegateContextCache, SharedDelegateCounter,
    SharedInheritedOrigins, new_delegate_context_cache_with_memory_limit, new_delegate_counter,
    new_inherited_origins, release_created_delegate_slot,
};
// Narrow re-export rather than making `native_api` crate-visible: only the
// conformance test driver (outside the `wasm_runtime` subtree) needs the
// clock-override primitive, and widening the whole module would also expose
// unrelated delegate-context/inherited-origins internals crate-wide. Gated to
// test builds — production code that needs it (`execute_wasm_blocking`) is a
// descendant of `wasm_runtime` and reaches `native_api::time` directly.
#[cfg(test)]
pub(crate) use native_api::time::override_contract_clock;
// Only constructed by name in test code (e.g. resolve_message_origin tests);
// production read/write paths access the entry through the DashMap without
// naming the type, so gate the re-export to avoid an unused-import warning.
#[cfg(test)]
pub(crate) use native_api::InheritedOriginsEntry;
// Built directly only by tests that seed the delegate context store.
#[cfg(test)]
pub(crate) use native_api::DelegateContextEntry;
// Read only by the test-only `declared_cache_ceiling_terms` aggregate.
#[cfg(test)]
pub(crate) use native_api::delegate_context_budget_for;
pub(crate) use runtime::{
    CONFIGURED_DISK_BUDGET_ALLOWANCE_DIVISOR, MIN_WASMTIME_CACHE_SIZE_BYTES_FOR_DISK,
    RuntimeConfig, SharedModuleCache, default_wasmtime_cache_size_bytes_for_dir,
};
pub use runtime::{ContractExecError, Runtime};
pub use secrets_store::{
    BlobCensus, DEFAULT_LAST_SEEN_DEBOUNCE_SECS, DEFAULT_LOCAL_DELEGATE_SECRET_QUOTA_BYTES,
    DEFAULT_PER_USER_INACTIVE_TTL_SECS, DEFAULT_PER_USER_SECRET_QUOTA_BYTES, ExportSecretEntry,
    KekCheckInspection, KekCheckState, KekResetError, KekResetReport, MigrationReport, SecretScope,
    SecretStoreError, SecretsStore, UserId, UserSecretContext, inspect_kek_check, kek_reset,
    should_spawn_inactive_user_sweep, spawn_inactive_user_sweep, stamp_user_last_seen,
    wall_clock_unix_secs,
};
// NOTE: InMemoryContractStore and SimulationStores are available but currently unused
// They provide infrastructure for more sophisticated simulation scenarios
#[allow(unused_imports)]
pub(crate) use simulation_runtime::{InMemoryContractStore, SimulationStores};
pub use state_store::StateStore;
pub(crate) use state_store::StoredStateHashes;
// `MAX_STATE_SIZE` is `pub` (not `pub(crate)`) so it can be re-exported from the
// crate root as `dev_tool::MAX_CONTRACT_STATE_SIZE` for fdev's client-side check.
#[cfg(test)]
pub(crate) use state_store::MAX_PARAMETERS_SIZE;
pub use state_store::MAX_STATE_SIZE;
pub use state_store::{ParametersTooLarge, check_new_contract_parameters};
pub(crate) use state_store::{StateStorage, StateStoreError, state_hash};

/// Rename a code-hash-named WASM file from the legacy all-lowercase Base58
/// name to the canonical mixed-case name (issue #4214).
///
/// `freenet-stdlib` used to lowercase `CodeHash::encode()` output, which is the
/// name both the contract and delegate stores use for on-disk WASM files. Once
/// stdlib stops lowercasing, a node upgrading across that change would compute
/// the mixed-case name and fail to find code it persisted earlier — silently
/// re-fetching contracts from the network and orphaning locally-registered
/// delegate code. This one-time, self-healing rename keeps that state reachable.
///
/// `encoded` is the canonical `CodeHash::encode()` output. It is a no-op when
/// the canonical file already exists, when the encoding has no uppercase
/// characters (nothing to migrate), or when no legacy file is present.
fn migrate_legacy_lowercased_code_file(dir: &std::path::Path, encoded: &str, extension: &str) {
    let canonical = dir.join(encoded).with_extension(extension);
    if canonical.exists() {
        return;
    }
    let legacy_encoded = encoded.to_lowercase();
    if legacy_encoded == encoded {
        return;
    }
    let legacy = dir.join(&legacy_encoded).with_extension(extension);
    if !legacy.exists() {
        return;
    }
    match std::fs::rename(&legacy, &canonical) {
        Ok(()) => tracing::info!(
            "migrated legacy lowercased code file {} -> {}",
            legacy.display(),
            canonical.display()
        ),
        Err(e) => tracing::warn!(
            "failed to migrate legacy lowercased code file {}: {e}",
            legacy.display()
        ),
    }
}

/// In the name of a temporary code blob (`write_file_atomically` on a
/// `<code hash>.wasm` path), which never has the extension `wasm` itself.
const WASM_TMP_MARKER: &str = ".wasm.tmp-";

/// Whether `path` is a temporary code blob, which only a crash mid-write
/// leaves behind.
fn is_temporary_code_file(path: &std::path::Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.contains(WASM_TMP_MARKER))
}

/// Write `bytes` to `path` so that `path` only ever holds its old content or
/// all of `bytes`, whatever interrupts the write (a crash, a full disk).
///
/// The bytes go to `<path>.tmp-<pid>-<seq>` in the same directory, a name no
/// other writer uses, which is synced and then renamed over `path`. On an error
/// the temporary file is removed; one left by a crash is deleted at start-up
/// by the store that owns the directory.
///
/// On Unix the directory is synced too, so a caller may commit an index row
/// that relies on the file: without that, a power cut on ext4 can keep the row
/// and lose the rename.
fn write_file_atomically(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut tmp_path = path.as_os_str().to_owned();
    tmp_path.push(format!(
        ".tmp-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let write = || -> std::io::Result<()> {
        let mut file = std::fs::File::create(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        // Windows may refuse to rename a file that is still open.
        drop(file);
        std::fs::rename(&tmp_path, path)
    };
    write().inspect_err(|_| {
        // Best effort: do not leave the temporary file behind.
        drop(std::fs::remove_file(&tmp_path));
    })?;
    // Best effort: the file is in place, and some filesystems cannot sync a
    // directory.
    #[cfg(unix)]
    if let Some(dir) = path.parent()
        && let Err(error) = std::fs::File::open(dir).and_then(|dir| dir.sync_all())
    {
        tracing::debug!(dir = %dir.display(), %error, "could not sync the directory of a new file");
    }
    Ok(())
}

#[cfg(test)]
mod atomic_write_tests {
    use super::write_file_atomically;

    #[test]
    fn replaces_the_file_and_leaves_no_temporary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("code.wasm");
        for bytes in [&b"a longer first version"[..], b"second", b""] {
            write_file_atomically(&path, bytes).unwrap();
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn a_failed_write_keeps_the_target_and_removes_the_temporary() {
        let dir = tempfile::tempdir().unwrap();
        // A file cannot be renamed over a directory, on any platform.
        let path = dir.path().join("code.wasm");
        std::fs::create_dir(&path).unwrap();
        assert!(write_file_atomically(&path, b"bytes").is_err());
        assert!(path.is_dir());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}

#[cfg(test)]
mod migration_tests {
    use super::migrate_legacy_lowercased_code_file;

    #[test]
    fn renames_legacy_lowercased_file_to_canonical() {
        let dir = crate::util::tests::get_temp_dir();
        std::fs::create_dir_all(dir.path()).unwrap();
        // Canonical encoding contains uppercase Base58 characters.
        let canonical = "AbCdEf123";
        let legacy = dir.path().join("abcdef123").with_extension("wasm");
        std::fs::write(&legacy, b"wasm-bytes").unwrap();

        migrate_legacy_lowercased_code_file(dir.path(), canonical, "wasm");

        let canonical_path = dir.path().join(canonical).with_extension("wasm");
        assert!(canonical_path.exists(), "canonical file should exist");
        assert!(!legacy.exists(), "legacy file should be renamed away");
        assert_eq!(std::fs::read(&canonical_path).unwrap(), b"wasm-bytes");
    }

    #[test]
    fn prefers_canonical_when_both_exist() {
        let dir = crate::util::tests::get_temp_dir();
        std::fs::create_dir_all(dir.path()).unwrap();
        let canonical = "AbCdEf123";
        let canonical_path = dir.path().join(canonical).with_extension("wasm");
        let legacy = dir.path().join("abcdef123").with_extension("wasm");
        std::fs::write(&canonical_path, b"canonical").unwrap();
        std::fs::write(&legacy, b"legacy").unwrap();

        migrate_legacy_lowercased_code_file(dir.path(), canonical, "wasm");

        // Canonical is left untouched and the legacy file is not consumed.
        assert_eq!(std::fs::read(&canonical_path).unwrap(), b"canonical");
        assert!(legacy.exists(), "legacy file must not clobber canonical");
    }

    #[test]
    fn noop_when_encoding_has_no_uppercase() {
        let dir = crate::util::tests::get_temp_dir();
        std::fs::create_dir_all(dir.path()).unwrap();
        // All-lowercase canonical name: there is no distinct legacy name, so the
        // helper must not touch an identically-named file.
        let canonical = "abcdef123";
        let path = dir.path().join(canonical).with_extension("wasm");
        std::fs::write(&path, b"data").unwrap();

        migrate_legacy_lowercased_code_file(dir.path(), canonical, "wasm");

        assert!(path.exists());
        assert_eq!(std::fs::read(&path).unwrap(), b"data");
    }

    #[test]
    fn noop_when_no_legacy_file_present() {
        let dir = crate::util::tests::get_temp_dir();
        std::fs::create_dir_all(dir.path()).unwrap();
        // Canonical has uppercase but nothing is on disk: must not create files.
        migrate_legacy_lowercased_code_file(dir.path(), "AbCdEf123", "wasm");
        assert!(!dir.path().join("AbCdEf123").with_extension("wasm").exists());
        assert!(!dir.path().join("abcdef123").with_extension("wasm").exists());
    }
}
