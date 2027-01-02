use super::*;

// ============================================================================
// RuntimePool - Pool of executors for concurrent contract execution
// ============================================================================

/// Health status information for the RuntimePool.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct PoolHealthStatus {
    /// Number of executors currently available in the pool
    pub available: usize,
    /// Number of executors currently checked out (in use)
    pub checked_out: usize,
    /// Total pool size (should equal available + checked_out)
    pub total: usize,
    /// Number of POOL executors that were replaced due to failures.
    pub replacements: usize,
    /// Number of times the delegate executor ([`PooledDelegateRunner`]),
    /// which is outside the pool, was replaced. Not included in
    /// `replacements`, which with `total` describes the pool only.
    pub delegate_replacements: usize,
    /// Number of distinct contracts currently being processed.
    /// Observability-only: the sequential event loop means this is always 0 or 1.
    pub contracts_in_flight: usize,
}

/// How long an [`InUseCodeHashes`] snapshot is reused before it is recomputed.
///
/// Matches the module cache's own interest-shadow refresh throttle: the split it
/// feeds is consumed at the 5-minute snapshot cadence and at admission-gate
/// time, so bounded staleness is harmless, while an unthrottled recompute would
/// run the O(in-use) scan once per cached entry during an eviction sweep.
const IN_USE_CODE_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Answers "is any contract this node currently has demand for running this
/// WASM code?" — the module cache's interest predicate, restated at code-hash
/// granularity because the cache is keyed by code hash rather than by contract
/// instance (#5268).
///
/// `Ring::contract_in_use` is a per-instance question and the cache no longer
/// holds instances, so the mapping has to run the other way: enumerate the
/// in-use instances (a small set — live client subscriptions plus downstream
/// subscribers) and resolve each through the shared contract index to the code
/// it runs. The resulting set is memoized for
/// [`IN_USE_CODE_REFRESH_INTERVAL`] so an eviction sweep over thousands of
/// cached modules does not re-derive it per entry.
struct InUseCodeHashes {
    /// Yields the instance ids currently in use. A closure rather than an
    /// `Arc<Ring>` so the memoization and the instance→code mapping can be
    /// tested without standing up a Ring, and so a test can count how often the
    /// source is consulted.
    in_use_ids: Box<dyn Fn() -> Vec<ContractInstanceId> + Send + Sync>,
    index: crate::wasm_runtime::SharedContractIndex,
    refresh_interval: Duration,
    /// `(computed_at, in-use code hashes)`. Real wall-clock `Instant` for the
    /// same reason the cache's own throttles use one: this rate-limits a
    /// telemetry/eviction-heuristic recompute, not node behavior.
    snapshot: Mutex<Option<(Instant, HashSet<CodeHash>)>>,
}

impl InUseCodeHashes {
    fn new(ring: Arc<crate::ring::Ring>, index: crate::wasm_runtime::SharedContractIndex) -> Self {
        Self::with_source(
            Box::new(move || ring.in_use_contract_ids()),
            index,
            IN_USE_CODE_REFRESH_INTERVAL,
        )
    }

    fn with_source(
        in_use_ids: Box<dyn Fn() -> Vec<ContractInstanceId> + Send + Sync>,
        index: crate::wasm_runtime::SharedContractIndex,
        refresh_interval: Duration,
    ) -> Self {
        Self {
            in_use_ids,
            index,
            refresh_interval,
            snapshot: Mutex::new(None),
        }
    }

    /// # Lock ordering (do not invert)
    ///
    /// This runs as the module cache's interest predicate, so the caller already
    /// holds the module-cache mutex. Nesting is therefore
    /// `module cache → this snapshot mutex → the hosting DashMaps` (via
    /// `in_use_ids`) and the contract-index DashMap.
    ///
    /// It is deadlock-free only because nothing on the other three ever reaches
    /// BACK for the module cache: `Ring::in_use_contract_ids` and the index are
    /// pure reads that call nothing in `wasm_runtime`. Adding a module-cache
    /// touch to any hosting path — or calling `contains` while holding a hosting
    /// lock — would close the cycle, so keep this the innermost consumer, not a
    /// participant.
    fn contains(&self, code: &CodeHash) -> bool {
        let mut snapshot = match self.snapshot.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        let stale = snapshot
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= self.refresh_interval);
        if stale {
            let fresh: HashSet<CodeHash> = (self.in_use_ids)()
                .into_iter()
                .filter_map(|id| self.index.get(&id).map(|entry| *entry.value()))
                .collect();
            *snapshot = Some((Instant::now(), fresh));
        }
        snapshot
            .as_ref()
            .expect("just populated when stale")
            .1
            .contains(code)
    }
}

/// A pool of executors that enables concurrent contract execution.
///
/// This pool manages multiple `Executor<Runtime>` instances, allowing multiple
/// contract operations to run in parallel. The pool uses a semaphore to control
/// access to executors and ensures thread-safe executor borrowing and returning.
///
/// # Architecture
///
/// The pool maintains a fixed number of executors (typically CPU count) and uses
/// a semaphore to gate access. When an operation needs an executor:
/// 1. It acquires a semaphore permit (blocking if all executors are busy)
/// 2. Takes an available executor from the pool
/// 3. Executes the operation
/// 4. Returns the executor to the pool and releases the permit
///
/// This design ensures:
/// - Bounded parallelism (no unbounded thread spawning)
/// - Fair access to executors
/// - Proper cleanup on errors
///
/// # Pool Health Tracking
///
/// The pool tracks actual executor count separately from the semaphore to detect
/// capacity degradation. If executors are lost due to panics or other issues,
/// the pool can detect and report this mismatch.
pub struct RuntimePool {
    /// Pool of available executors. `None` slots indicate executors currently in use.
    runtimes: Vec<Option<Executor<Runtime>>>,
    /// Semaphore controlling access to executors (permits = available executors)
    available: Semaphore,
    /// Configuration for creating new executors
    config: Arc<Config>,
    /// Reference to the operation manager (cloneable, shared by all executors)
    op_manager: Arc<OpManager>,
    /// Total pool size (for health checking)
    pool_size: usize,
    /// Count of executors currently checked out (for health checking)
    checked_out: AtomicUsize,
    /// Count of executors that were lost/replaced (for monitoring)
    replacements_count: AtomicUsize,
    /// Shared StateStore used by all executors (ReDb uses exclusive file locking)
    shared_state_store: StateStore<Storage>,
    /// Shared notification channels for all subscribed clients.
    /// Stored at pool level to avoid race condition where subscriptions registered
    /// while an executor is checked out would be missed by that executor.
    shared_notifications: SharedNotifications,
    /// Shared subscriber summaries for computing deltas.
    shared_summaries: SharedSummaries,
    /// Per-client subscription count for O(1) limit enforcement.
    shared_client_counts: SharedClientCounts,
    /// Per-node store state every executor's `ContractStore`/`DelegateStore`
    /// shares: the instance indexes (so a contract or delegate stored / indexed
    /// / removed via any executor is visible to all the others, #4218) and the
    /// source-WASM byte caches (so the node holds ONE copy of each blob rather
    /// than `pool_size` copies, #5268). Cloned into every executor at
    /// construction and into replacements.
    shared_stores: SharedStores,
    /// Shared `ctx.write()` cache, one entry per delegate and hosted user (see
    /// `DelegateContextCache`).
    shared_delegate_contexts: crate::wasm_runtime::DelegateContextCache,
    /// Manifests, consent-once grants and the unprompted-run budget for this
    /// node's delegates (`contract::delegate_capabilities`). Per node, never
    /// a process global: simulation tests run many nodes in one process.
    ///
    /// `None` in hosted mode: there every client can present any app's token
    /// from what the node sees as a local connection, and runs have no
    /// per-user secret namespace, so neither app identity nor a node-wide
    /// grant means anything there.
    delegate_capabilities:
        Option<Arc<crate::contract::delegate_capabilities::DelegateCapabilities>>,
    /// Receiver for delegate notifications (taken once by `contract_handling()`).
    delegate_notification_rx: Option<super::DelegateNotificationReceiver>,
    /// Per-contract executor usage tracking (for observability).
    /// Not used for enforcement since the event loop is sequential.
    /// Tracked via RAII `InFlightGuard` in: `fetch_contract`, `upsert_contract_state`,
    /// `summarize_contract_state`, `get_contract_state_delta`.
    /// Intentionally NOT tracked in: `execute_delegate_request` and
    /// `execute_delegate_hop` (no contract key),
    /// `register_contract_notifier` (synchronous, no executor checkout),
    /// `lookup_key`, `get_subscription_info`, `remove_client`
    /// (read-only / no executor checkout).
    in_flight_contracts: HashMap<ContractKey, usize>,
    /// Bounds how many hosted-mode secret exports may run OFF-LOOP concurrently
    /// (#4381 P5). Each admitted export holds one permit (in its `ExportJob`)
    /// AND one pool executor for its duration. Sized to
    /// [`effective_export_permits`] (`min(MAX_CONCURRENT_EXPORTS, pool_size-1)`)
    /// so that at full pool size >=1 executor is left for normal contract ops.
    /// `try_begin_export` enforces that for whatever the pool holds right now
    /// (see `effective_export_permits`). `Arc` so an admitted `ExportJob` can
    /// hold an owned permit across the spawned background task without borrowing
    /// the pool.
    ///
    /// NOTE: this is EXPORT-only. The live secret IMPORT (#4592) is handled
    /// on the contract loop and takes no permit here. What serializes it with
    /// delegate `store_secret` is NOT the loop (since the delegate lane, the
    /// lane runs delegates too) but the delegate executor's lock: `import_secrets`
    /// runs under `PooledDelegateRunner::with_executor`, as every delegate
    /// `process()` does. See the `import_secrets` impl and the `ImportSecrets`
    /// arm in `contract.rs` (the store write path assumes node-wide write
    /// serialization).
    export_semaphore: Arc<Semaphore>,
    /// Inactive-user reclaim sweep task (#4561, P5 of #4381). `Some` ONLY when
    /// hosted mode is on AND `per-user-inactive-ttl > 0`. The pool owns the
    /// abort guard so the sweep — which holds a clone of the shared ReDb
    /// `Storage` — is aborted when the pool is dropped on node shutdown, matching
    /// the #4401 teardown discipline for every other `Storage`-holding task.
    /// `None` on a Local single-user node, so that node spawns nothing and the
    /// reclaim machinery is entirely inert.
    _inactive_user_sweep: Option<crate::util::AbortOnDrop>,
    /// Periodic Local-scope secret snapshot maintenance sweep (per-secret
    /// retention across dormant/superseded delegates + global 64 MiB cap).
    /// Owned by the pool so node shutdown aborts it and drops its `Storage`
    /// clone cleanly.
    _secret_snapshot_sweep: Option<crate::util::AbortOnDrop>,
    /// The ONE executor every delegate `process()` runs on, lane or loop, and
    /// the factory that builds a replacement for any executor. See
    /// [`PooledDelegateRunner`].
    delegate_runner: Arc<PooledDelegateRunner>,
}

/// Everything needed to build an executor that shares this pool's state.
/// Held by [`PooledDelegateRunner`] so it can replace its own executor after a
/// WASM panic without reaching back into the pool, which the loop owns.
struct ExecutorFactory {
    config: Arc<Config>,
    op_manager: Arc<OpManager>,
    shared_state_store: StateStore<Storage>,
    shared_notifications: SharedNotifications,
    shared_summaries: SharedSummaries,
    shared_client_counts: SharedClientCounts,
    /// Shared compiled contract module cache (avoids 16x duplication across pool
    /// executors), keyed by CODE hash so instances differing only in parameters
    /// share one compiled module (#5268).
    shared_contract_modules: SharedModuleCache<CodeHash>,
    shared_stores: SharedStores,
    /// Shared compiled delegate module cache, keyed by CODE hash for the same
    /// reason the contract one is (#5268).
    shared_delegate_modules: SharedModuleCache<CodeHash>,
    shared_delegate_contexts: crate::wasm_runtime::DelegateContextCache,
    /// This node's created-delegate count, shared by every executor so
    /// `MAX_CREATED_DELEGATES_PER_NODE` is enforced per node rather than per
    /// executor. Pool-owned so a replacement executor inherits the live count
    /// instead of resetting it to zero. See `SharedDelegateCounter`.
    shared_delegate_counter: crate::wasm_runtime::SharedDelegateCounter,
    /// This node's child-delegate attestation map, shared by every executor so
    /// a child created via one executor is attributed the same origins when a
    /// message reaches it via another. Pool-owned so a replacement executor
    /// inherits the live map. See `SharedInheritedOrigins`.
    shared_inherited_origins: crate::wasm_runtime::SharedInheritedOrigins,
    /// Shared backend engine used by all contract pool executors.
    ///
    /// All contract executors MUST share the same backend engine and contract
    /// module cache because compiled modules store references to the compiling
    /// Engine's internal data structures.
    shared_backend_engine: BackendEngine,
    /// Dedicated backend engine for the node's single serialized delegate
    /// executor (`PooledDelegateRunner`, #6690). Uses a 4 GiB reservation +
    /// 32 MiB guard on 64-bit hosts with sufficient `RLIMIT_AS` (paired with a
    /// 1-instance Store refresh threshold) so Cranelift elides explicit bounds
    /// checks on delegates without raising contract VA. Never shares a
    /// `ModuleCache` with `shared_backend_engine`.
    delegate_backend_engine: BackendEngine,
    /// Shared recovery guard for corrupted-state self-healing across all pool executors.
    shared_recovery_guard: super::CorruptedStateRecoveryGuard,
    /// Shared record of stored states already verified (see `StoredStateVerified`).
    shared_stored_state_verified: super::SharedStoredStateVerified,
    /// The ONE summary fast-path cache every executor reads and writes (#5795),
    /// sized to `pool_size × per-executor budget` — the product the node already
    /// declared. Before this, each executor had its own, and because the
    /// serialized loop's `pop_executor` always takes the first free slot only
    /// executor 0's ever filled. Pool-owned so a replacement executor inherits
    /// the warm cache instead of starting cold.
    shared_summary_cache: super::SharedSummaryCache,
    /// Delta twin of `shared_summary_cache`, whose size stops growing with the
    /// pool at a fixed cap (`pool_delta_budget_for`).
    shared_delta_cache: super::SharedDeltaCache,
    /// Sender for delegate notifications (cloned into each executor and replacements).
    delegate_notification_tx: super::DelegateNotificationSender,
    /// Actual pool size this factory builds executors for, so replacement
    /// executors divide the Store arena envelope by the same divisor as the
    /// initial pool workers.
    pool_size: NonZeroUsize,
}

/// Empty unshared module cache given to the inactive side of an executor
/// (delegate cache on contract pool executors; contract cache on the delegate
/// executor) so modules compiled by the contract `Engine` and the delegate
/// `Engine` can never cross into each other's `Store` (#6690).
fn unused_module_cache() -> SharedModuleCache<CodeHash> {
    Arc::new(Mutex::new(ModuleCache::new(1)))
}

impl ExecutorFactory {
    /// The delegate executor: a pool-shaped executor with its own small,
    /// fixed Store arena budget (`DELEGATE_STORE_ARENA_BYTES`), so it does not
    /// take a share of the contract executors' RAM-scaled arena envelope, and
    /// its own delegate backend engine (`delegate_backend_engine`, #6690).
    ///
    /// Its store is the only one that deletes temporary `.reg` records and
    /// delegate `.wasm` blobs: it is built at start-up before the lane exists,
    /// or as a replacement while the delegate executor's lock is held, so no
    /// registration or repair is in flight.
    async fn create_delegate_executor(&self) -> anyhow::Result<Executor<Runtime>> {
        let stores = SharedStores {
            clean_delegate_tmp_records: true,
            ..self.shared_stores.clone()
        };
        let mut executor = self
            .create_with(
                stores,
                unused_module_cache(),
                self.shared_delegate_modules.clone(),
                self.delegate_backend_engine.clone(),
            )
            .await?;
        executor
            .runtime
            .set_store_arena_budget_bytes(crate::wasm_runtime::DELEGATE_STORE_ARENA_BYTES as u64);
        Ok(executor)
    }

    async fn create(&self) -> anyhow::Result<Executor<Runtime>> {
        self.create_with(
            self.shared_stores.clone(),
            self.shared_contract_modules.clone(),
            unused_module_cache(),
            self.shared_backend_engine.clone(),
        )
        .await
    }

    async fn create_with(
        &self,
        stores: SharedStores,
        contract_modules: SharedModuleCache<CodeHash>,
        delegate_modules: SharedModuleCache<CodeHash>,
        backend_engine: BackendEngine,
    ) -> anyhow::Result<Executor<Runtime>> {
        let mut executor = Executor::from_config_with_shared_modules(
            self.config.clone(),
            self.shared_state_store.clone(),
            Some(self.op_manager.clone()),
            contract_modules,
            delegate_modules,
            self.shared_delegate_contexts.clone(),
            self.shared_delegate_counter.clone(),
            self.shared_inherited_origins.clone(),
            Some(backend_engine),
            stores,
            self.pool_size,
        )
        .await?;
        executor.set_shared_notifications(
            self.shared_notifications.clone(),
            self.shared_summaries.clone(),
            self.shared_client_counts.clone(),
        );
        executor.set_recovery_guard(self.shared_recovery_guard.clone());
        executor.set_stored_state_verified(self.shared_stored_state_verified.clone());
        executor.set_shared_fast_path_caches(
            self.shared_summary_cache.clone(),
            self.shared_delta_cache.clone(),
        );
        executor.set_delegate_notification_tx(self.delegate_notification_tx.clone());
        Ok(executor)
    }
}

/// The node's delegate executor: one `Executor<Runtime>`, outside the
/// contract pool, behind one async lock.
///
/// EVERY delegate `process()` on the node runs here: the contract loop's
/// runs (through `RuntimePool::execute_delegate_request` /
/// `execute_delegate_hop`) and the delegate lane's
/// (`contract::delegate_lane`). So:
///
/// * at most one delegate `process()` executes node-wide at any instant, now
///   by this lock rather than by every caller being the one loop task;
/// * every delegate secret write goes through ONE `SecretsStore`, whose
///   in-memory index and per-user quota counter assume a single serialized
///   writer (`secrets_store::quota`). The live secret import takes the same
///   lock for the same reason.
///
/// The lock is held only around the synchronous `delegate_request` call, the
/// live secret import (a full bundle decrypt and write), and a replacement
/// after a WASM panic; nothing that waits on the contract loop runs under it,
/// so the loop awaiting it cannot deadlock.
///
/// Separate from the pool rather than one of its slots, so a delegate run
/// never takes an executor contract work needs, and a 1-executor node still
/// has both.
pub(crate) struct PooledDelegateRunner {
    executor: tokio::sync::Mutex<Executor<Runtime>>,
    factory: ExecutorFactory,
    /// Times the delegate executor was replaced (unhealthy after a run, or
    /// a call into it panicked). Reported in the pool's health status as
    /// `delegate_replacements`, so a delegate executor that keeps breaking is
    /// visible next to the contract executors.
    replacements: AtomicUsize,
    /// Set while a call into the executor is in progress; still set after
    /// the call only if it PANICKED (the delegate lane catches the panic and
    /// carries on). See [`SuspectFlag`].
    suspect: SuspectFlag,
}

/// Marks an executor whose last call did not return. A panic inside
/// `f(&mut executor)` unwinds past the post-call health check, and the tokio
/// mutex is not poisoned, so without this the next caller would run on an
/// executor left mid-call. [`Self::begin`] arms it; [`SuspectCall::done`]
/// disarms it after a normal return; [`Self::recover`] clears it only once a
/// replacement has actually succeeded.
#[derive(Default)]
pub(crate) struct SuspectFlag(std::sync::atomic::AtomicBool);

/// One call in progress; see [`SuspectFlag`].
pub(crate) struct SuspectCall<'a>(&'a SuspectFlag);

impl SuspectFlag {
    pub(crate) fn begin(&self) -> SuspectCall<'_> {
        self.0.store(true, Ordering::SeqCst);
        SuspectCall(self)
    }

    /// Whether the last call panicked (or a replacement is still owed).
    pub(crate) fn is_set(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    /// Run `replace` with the mark SET, and clear it only if `replace`
    /// reports success. A replacement that fails, or whose future is dropped
    /// before it finishes (the lane aborted mid-await), leaves the mark set,
    /// so the next call tries again instead of running on the executor
    /// unchecked.
    pub(crate) async fn recover(&self, replace: impl std::future::Future<Output = bool>) {
        self.0.store(true, Ordering::SeqCst);
        if replace.await {
            self.0.store(false, Ordering::SeqCst);
        }
    }

    #[cfg(test)]
    pub(crate) fn take(&self) -> bool {
        self.0.swap(false, Ordering::SeqCst)
    }
}

impl SuspectCall<'_> {
    pub(crate) fn done(self) {
        (self.0).0.store(false, Ordering::SeqCst);
    }
}

/// The call protocol around the delegate executor, generic so it can be
/// tested without building a real executor:
///
/// 1. If the previous call panicked out of `f` (the mark is set), replace the
///    executor first. If that replacement FAILS (or the future is dropped
///    mid-replacement), do NOT run `f` on the executor left mid-call: return
///    `None`, with the mark still set, so the next call retries.
/// 2. Run `f` with the mark armed; a normal return disarms it.
/// 3. If the executor is unhealthy afterwards, replace it; a failure leaves
///    the mark set, so the next call retries before running.
pub(crate) async fn run_guarded<E, R, Fut>(
    suspect: &SuspectFlag,
    executor: &mut E,
    replace: impl Fn(&'static str) -> Fut,
    healthy: impl Fn(&E) -> bool,
    f: impl FnOnce(&mut E) -> R,
) -> Option<R>
where
    Fut: std::future::Future<Output = Option<E>>,
{
    if suspect.is_set() {
        suspect
            .recover(async {
                match replace("a call into it panicked").await {
                    Some(new) => {
                        *executor = new;
                        true
                    }
                    None => false,
                }
            })
            .await;
        if suspect.is_set() {
            return None;
        }
    }
    let call = suspect.begin();
    let result = f(executor);
    call.done();
    if !healthy(executor) {
        suspect
            .recover(async {
                match replace("it became unhealthy").await {
                    Some(new) => {
                        *executor = new;
                        true
                    }
                    None => false,
                }
            })
            .await;
    }
    Some(result)
}

impl PooledDelegateRunner {
    /// Run `f` on the delegate executor under its lock (see [`run_guarded`]).
    /// `Err` only when the executor must be replaced and could not be: the
    /// caller is refused rather than run on a broken executor.
    async fn with_executor<R>(
        &self,
        operation: &'static str,
        f: impl FnOnce(&mut Executor<Runtime>) -> R,
    ) -> Result<R, ExecutorError> {
        let mut executor = self.executor.lock().await;
        run_guarded(
            &self.suspect,
            &mut *executor,
            |why| self.replacement(operation, why),
            |executor| executor.runtime.is_healthy(),
            f,
        )
        .await
        .ok_or_else(|| {
            ExecutorError::other(anyhow::anyhow!(
                "the delegate executor needs replacing after a failed call and \
                 the replacement could not be built; retry"
            ))
        })
    }

    /// A fresh delegate executor, or `None` if one could not be built.
    /// Counted only on success.
    async fn replacement(&self, operation: &str, why: &str) -> Option<Executor<Runtime>> {
        tracing::warn!(operation, why, "Replacing the delegate executor");
        match self.factory.create_delegate_executor().await {
            Ok(replacement) => {
                let replacement_number = self.replacements.fetch_add(1, Ordering::SeqCst) + 1;
                tracing::warn!(replacement_number, "Replaced the delegate executor");
                Some(replacement)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "Failed to replace the delegate executor; it stays marked for \
                     replacement, and calls are refused until a replacement succeeds"
                );
                None
            }
        }
    }
}

impl crate::contract::delegate_lane::DelegateRunner for PooledDelegateRunner {
    fn run<'a>(
        &'a self,
        req: DelegateRequest<'a>,
        origin_contract: Option<&'a ContractInstanceId>,
        caller_delegate: Option<&'a DelegateKey>,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&'a UserSecretContext>,
    ) -> futures::future::BoxFuture<'a, Response> {
        Box::pin(async move {
            self.with_executor("delegate_request", move |executor| {
                executor.delegate_request(
                    req,
                    origin_contract,
                    caller_delegate,
                    connection_scope,
                    user_context,
                )
            })
            .await
            .and_then(|response| response)
        })
    }
}

/// Max hosted-mode secret exports allowed to run off-loop at once (#4381 P5),
/// BEFORE the pool-size clamp in [`effective_export_permits`].
///
/// Small and fixed: exports are an occasional self-host-migration action, not a
/// hot path, and each one holds a pool executor for its duration. The real cap
/// is `min(this, pool_size - 1)`, and `try_begin_export` never takes the last
/// available executor, so >=1 is ALWAYS free for normal ops.
/// A request that arrives while that many exports are in flight (or that can't
/// immediately reserve an executor) is rejected with a typed busy error (HTTP
/// 503), never queued on the contract loop.
pub(crate) const MAX_CONCURRENT_EXPORTS: usize = 2;

/// Effective off-loop export concurrency for a pool of `pool_size` executors.
///
/// `min(MAX_CONCURRENT_EXPORTS, pool_size - 1)` — one half of the load-bearing
/// anti-deadlock invariant, ENFORCED in code (not prose): an admitted export
/// holds one pool executor off-loop, and the only executor-return path
/// (`finish_export`) runs ON the contract loop. If exports could hold EVERY
/// executor, a normal contract op would park the loop waiting for an executor
/// that only the (now-parked) loop can return — a permanent self-deadlock.
/// Reserving at least one executor for normal ops makes that impossible.
///
/// The other half is in `try_begin_export`, which refuses to take the last
/// available executor. This number is fixed at start-up, so on its own it does
/// not follow the number of executors the pool holds at a given moment.
///
/// `pool_size == 1` → 0: exports are DISABLED on a single-executor node (they
/// return the typed Busy → 503). That is correct, not a regression — a tiny
/// 1-executor node has no spare executor to lend a deferred export anyway, and
/// the alternative (running it on the sole executor) is exactly the inline
/// blocking this whole change removes.
pub(crate) fn effective_export_permits(pool_size: usize) -> usize {
    MAX_CONCURRENT_EXPORTS.min(pool_size.saturating_sub(1))
}

/// Result of [`RuntimePool::try_begin_export`]: an admitted off-loop export job,
/// or a rejection because too many exports are already in flight, or because
/// this executor kind does not support export (mock executors).
pub(crate) enum ExportAdmission {
    /// Admitted. The contract-handling loop moves this `ExportJob` into a
    /// background task and calls [`ExportJob::run`] there; the resulting
    /// [`ExportDone`] comes back to the loop, which calls
    /// [`RuntimePool::finish_export`] to return/replace the executor. Boxed: an
    /// `ExportJob` owns a whole `Executor<Runtime>`, so keeping it inline would
    /// make every `ExportAdmission` (incl. the zero-size `Busy`/`Unsupported`)
    /// that large.
    Admitted(Box<ExportJob>),
    /// `MAX_CONCURRENT_EXPORTS` exports are already running, or the export would
    /// take the last available executor. The caller answers the client with a
    /// typed busy error (HTTP 503); the export is NOT queued.
    Busy,
    /// This executor kind keeps no on-disk secrets and cannot export (mock /
    /// test executors). The caller answers with the not-supported error.
    Unsupported,
}

/// An admitted hosted-mode export, owning everything it needs to run OFF the
/// contract loop: an exclusively-checked-out pool executor, the export-
/// concurrency permit (released when the job is consumed by `run`), and the
/// owned inputs. Opaque to the loop, which just moves it into a background task.
pub(crate) struct ExportJob {
    executor: Executor<Runtime>,
    /// Held for the lifetime of the job so the export-concurrency slot is
    /// occupied until the work finishes; dropped at the end of `run`.
    _permit: tokio::sync::OwnedSemaphorePermit,
    user_context: UserSecretContext,
    /// Zeroized when the job drops, so the high-value token isn't left in memory.
    token: zeroize::Zeroizing<Vec<u8>>,
}

impl ExportJob {
    /// Run the export off the contract loop and produce an [`ExportDone`] to hand
    /// back to the loop. The CPU/IO work (enumerate + decrypt + AEAD-seal) runs
    /// via [`run_blocking_offloaded`], so on the production multi-thread runtime
    /// it lands on a blocking thread; a panic there is caught and surfaced as a
    /// lost executor (`ExportDone { executor: None, .. }`) rather than crashing.
    ///
    /// This is intended to be called from a spawned background task, NOT on the
    /// contract loop — that is the whole point of the deferral (#4531/#4381 P5).
    pub(crate) async fn run(self) -> ExportDone {
        let ExportJob {
            executor,
            _permit,
            user_context,
            token,
        } = self;
        match super::run_blocking_offloaded(executor, move |executor| {
            let result = executor.export_user_secrets(&user_context, token.as_slice());
            (executor, result)
        })
        .await
        {
            super::OffloadOutcome::Completed(executor, result) => ExportDone {
                executor: Some(executor),
                result,
            },
            super::OffloadOutcome::Panicked => ExportDone {
                executor: None,
                result: Err(ExecutorError::other(anyhow::anyhow!(
                    "secret export task panicked"
                ))),
            },
        }
        // `_permit` drops here, freeing the export-concurrency slot for the next
        // request. The executor (when `Some`) is returned to the pool by the loop
        // via `finish_export`.
    }
}

/// The completed export, handed back to the contract loop. Carries the result
/// for the client and the executor to return to the pool (`None` if the export
/// task panicked, in which case the loop replaces the lost executor).
pub(crate) struct ExportDone {
    executor: Option<Executor<Runtime>>,
    pub(crate) result: Result<Vec<u8>, ExecutorError>,
}

impl ExportDone {
    /// An `ExportDone` for the case where the off-loop export task was dropped /
    /// cancelled before producing a result (e.g. runtime teardown). Carries no
    /// executor — the job owned it and is gone — so the loop's `finish_export`
    /// treats it like the panic path (replace the lost slot) and answers the
    /// client with an error. Delivered by `ExportGuard::drop`.
    pub(crate) fn lost_to_drop() -> Self {
        Self {
            executor: None,
            result: Err(ExecutorError::other(anyhow::anyhow!(
                "secret export task was dropped before completion"
            ))),
        }
    }

    /// Consume the `ExportDone`, dropping any carried executor and returning just
    /// the result. Used by the trait default `finish_export` (no pool to return
    /// the executor to); the real `RuntimePool::finish_export` returns the
    /// executor to the pool instead of dropping it.
    pub(crate) fn into_result(self) -> Result<Vec<u8>, ExecutorError> {
        self.result
    }
}

impl RuntimePool {
    /// Create a new pool with the specified number of executors.
    ///
    /// # Arguments
    /// * `config` - Configuration for executors
    /// * `op_manager` - Reference to the operation manager
    /// * `pool_size` - Number of executors to create (typically CPU count)
    pub async fn new(
        config: Arc<Config>,
        op_manager: Arc<OpManager>,
        pool_size: NonZeroUsize,
    ) -> anyhow::Result<Self> {
        let pool_size_usize: usize = pool_size.into();
        let mut runtimes = Vec::with_capacity(pool_size_usize);

        let (_, _, _, shared_state_store) = Executor::<Runtime>::get_stores(&config).await?;

        // Create shared notification storage BEFORE creating executors
        // so we can pass references to each executor
        let shared_notifications: SharedNotifications = Arc::new(crate::util::compact_dashmap());
        let shared_summaries: SharedSummaries = Arc::new(crate::util::compact_dashmap());
        let shared_client_counts: SharedClientCounts = Arc::new(crate::util::compact_dashmap());

        // Create delegate notification channel for subscription delivery
        let (delegate_notification_tx, delegate_notification_rx) =
            tokio::sync::mpsc::channel(super::DELEGATE_NOTIFICATION_CHANNEL_SIZE);

        // Create shared module caches so all pool executors share one set of compiled WASM modules.
        // Without this, each of the N executors would maintain its own cache, causing
        // the same contracts to be compiled and stored N times (e.g., 16 executors × 92 contracts
        // × ~500KB-1MB = ~1.2 GB of duplicate compiled modules on the nova gateway).
        //
        // The caches are bounded by total compiled BYTES, not entry count, so a
        // gateway hosting thousands of contracts no longer thrashes the old
        // 1024-entry count cap (issue #4441). The contract budget is
        // operator-tunable via `Config::module_cache_budget_bytes`
        // (FREENET_MODULE_CACHE_BUDGET_BYTES / `module-cache-budget-bytes`);
        // when unset it scales with system RAM (see
        // `wasm_runtime::default_module_cache_budget_bytes`). The DELEGATE cache
        // gets only a fraction of the contract budget
        // (`DELEGATE_MODULE_CACHE_BUDGET_DIVISOR`) — delegates are far fewer and
        // smaller, and this keeps the COMBINED ceiling safe on a small VPS so
        // the #4441 OOM fix doesn't itself OOM a small box.
        let contract_cache_budget = config.module_cache_budget_bytes;
        let delegate_cache_budget = (contract_cache_budget
            / crate::wasm_runtime::DELEGATE_MODULE_CACHE_BUDGET_DIVISOR)
            .max(1);
        // Per-node telemetry sink shared with the `Ring` snapshot task (#4440 /
        // #4488). The caches publish occupancy/eviction into it; the snapshot
        // task reads the same `Arc` via `Ring`. Threading it (rather than a
        // process-global) keeps the gauges per-node. Both caches share one sink;
        // they're routed apart by their `"contract"` / `"delegate"` label.
        let module_cache_metrics = op_manager.ring.module_cache_metrics();
        // Pool-owned contract instance index shared by every executor's
        // `ContractStore` (#4218). The first executor loads it from ReDb; the
        // rest inherit the same live `Arc`. Created here (before the caches)
        // because the contract cache's interest predicate resolves instances
        // through it — see `InUseCodeHashes`.
        let shared_stores = SharedStores::with_contract_code(
            super::SOURCE_CODE_CACHE_MAX_BYTES,
            op_manager.contract_code_cache.clone(),
        );
        op_manager.set_contract_code_dir(config.contracts_dir());
        // Interest predicate for the CONTRACT cache only: code is "of interest"
        // while some contract running it satisfies `Ring::contract_in_use` (a
        // live local client subscription OR a downstream peer subscriber —
        // deliberately NOT an upstream-only subscription, which would be
        // unbounded). This drives the interest-weighted (two-tier) eviction
        // policy AND the always-on shadow metrics. The delegate cache has no
        // interest concept, so it gets none and stays pure byte-LRU. Capturing a
        // clone of the `Arc<Ring>` keeps `wasm_runtime` free of any `ring`
        // dependency. See #4441 / #4534 / #5268.
        let in_use_codes = Arc::new(InUseCodeHashes::new(
            op_manager.ring.clone(),
            shared_stores.contract_index.clone(),
        ));
        let contract_interest: crate::wasm_runtime::InterestPredicate<CodeHash> =
            Arc::new(move |code: &CodeHash| in_use_codes.contains(code));
        let shared_contract_modules: SharedModuleCache<CodeHash> = Arc::new(Mutex::new(
            ModuleCache::with_label_and_interest(
                contract_cache_budget,
                "contract",
                Some(module_cache_metrics.clone()),
                Some(contract_interest),
            )
            .with_clock(op_manager.interest_manager.time_source()),
        ));
        let shared_delegate_modules: SharedModuleCache<CodeHash> =
            Arc::new(Mutex::new(ModuleCache::with_label(
                delegate_cache_budget,
                "delegate",
                Some(module_cache_metrics.clone()),
            )));
        // Install the on-demand interest-shadow refresher so the `router_snapshot`
        // emitter can recompute the contract cache's interest split right before
        // it reads, keeping every emitted snapshot fresh even on an idle cache
        // (the throttled get/insert/remove refresh is unbounded on a quiet node).
        // The closure forces an un-throttled recompute on the SAME shared contract
        // cache the executors use. Cheap O(entries) scan, once per 5-min snapshot.
        //
        // It captures a WEAK handle (and upgrades at call time), NOT a strong
        // Arc: `ModuleCacheMetrics` is owned by `Ring`, each `ModuleCache` holds a
        // strong `Arc<ModuleCacheMetrics>`, and the cache's interest predicate
        // holds an `Arc<Ring>` — a strong clone here would close a reference cycle
        // (metrics → refresher → cache → metrics → … → ring) and leak the whole
        // runtime/ring on pool/node drop (simulations, tests, restarts). The Weak
        // breaks the cycle; when the cache is gone the refresh is a no-op.
        // (Codex review.)
        let refresher_cache = Arc::downgrade(&shared_contract_modules);
        module_cache_metrics.set_interest_shadow_refresher(Arc::new(move || {
            if let Some(cache) = refresher_cache.upgrade() {
                if let Ok(mut cache) = cache.lock() {
                    cache.force_refresh_interest_shadow();
                }
            }
        }));
        // Let the ring's periodic cleanup drop idle modules. Weak for the same
        // reason as above.
        let idle_cache = Arc::downgrade(&shared_contract_modules);
        module_cache_metrics.set_idle_evictor(Arc::new(move || {
            if let Some(cache) = idle_cache.upgrade() {
                crate::wasm_runtime::evict_idle(&cache);
            }
        }));
        // Shared delegate-context cache so a prompt round-trip routed to a
        // different pool executor still finds its `ctx.write()` blob.
        let shared_delegate_contexts =
            crate::wasm_runtime::new_delegate_context_cache_with_memory_limit(
                config.effective_memory_limit_bytes(
                    crate::wasm_runtime::DELEGATE_CONTEXT_FALLBACK_TOTAL_RAM_BYTES,
                ),
            );
        // One created-delegate count for this node, shared by every executor:
        // the limit it enforces is per node, so a delegate created via one
        // executor must draw down the same budget every other executor checks.
        let shared_delegate_counter = crate::wasm_runtime::new_delegate_counter();
        // One attestation map for this node, shared by every executor: a child
        // delegate created via one executor must resolve to the same inherited
        // origins when a later message reaches it via a different one.
        let shared_inherited_origins = crate::wasm_runtime::new_inherited_origins();

        // Create shared recovery guard for corrupted-state self-healing.
        // All pool executors share this so recovery tracking is consistent.
        let shared_recovery_guard: super::CorruptedStateRecoveryGuard =
            Arc::new(std::sync::Mutex::new(HashSet::new()));
        let shared_stored_state_verified: super::SharedStoredStateVerified =
            Arc::new(std::sync::Mutex::new(super::StoredStateVerified::default()));

        // One summary cache and one delta cache for the whole pool (#5795),
        // each sized to the aggregate the node already declares for them
        // (`pool_size × per-executor budget`, for deltas up to a fixed cap; see
        // `declared_cache_ceiling`). Resident memory can approach that budget
        // (with per-executor caches only executor 0's slice ever filled). A
        // single entry is still capped at ONE executor's budget, so a large
        // contract-controlled summary/delta cannot be admitted just because the
        // aggregate could hold it. Occupancy is published into the node's
        // contract-exec metrics (`router_snapshot`).
        let exec_metrics = op_manager.ring.contract_exec_metrics();
        let effective_ram =
            config.effective_memory_limit_bytes(super::SUMMARY_CACHE_FALLBACK_TOTAL_RAM_BYTES);
        let shared_summary_cache = super::new_summary_cache(
            super::pool_summary_budget_for(effective_ram, pool_size_usize),
            super::summary_budget_for(effective_ram, pool_size_usize),
            Some(exec_metrics.summary_cache_gauges().clone()),
        );
        op_manager.set_summary_cache(
            shared_summary_cache.clone(),
            shared_state_store.stored_state_hashes(),
        );
        let shared_delta_cache = super::new_delta_cache(
            super::pool_delta_budget_for(effective_ram, pool_size_usize),
            super::delta_budget_for(effective_ram, pool_size_usize),
            Some(exec_metrics.delta_cache_gauges().clone()),
        );

        // Create the first contract executor to obtain the contract backend
        // engine, then share it with all subsequent contract executors. Contract
        // executors never execute delegates (pinned by
        // `every_delegate_process_runs_on_the_one_delegate_executor`), so each
        // gets an empty unshared delegate cache while `PooledDelegateRunner`
        // owns `shared_delegate_modules` with its dedicated delegate engine
        // (#6690).
        let mut first_executor = Executor::from_config_with_shared_modules(
            config.clone(),
            shared_state_store.clone(),
            Some(op_manager.clone()),
            shared_contract_modules.clone(),
            unused_module_cache(),
            shared_delegate_contexts.clone(),
            shared_delegate_counter.clone(),
            shared_inherited_origins.clone(),
            None, // No shared backend yet — this executor creates the engine
            shared_stores.clone(),
            pool_size,
        )
        .await?;
        let shared_backend_engine = first_executor.runtime.clone_backend_engine();
        let delegate_backend_engine =
            shared_backend_engine.for_delegates(op_manager.interest_manager.time_source())?;
        first_executor.set_shared_notifications(
            shared_notifications.clone(),
            shared_summaries.clone(),
            shared_client_counts.clone(),
        );
        first_executor.set_recovery_guard(shared_recovery_guard.clone());
        first_executor.set_stored_state_verified(shared_stored_state_verified.clone());
        first_executor
            .set_shared_fast_path_caches(shared_summary_cache.clone(), shared_delta_cache.clone());
        first_executor.set_delegate_notification_tx(delegate_notification_tx.clone());
        runtimes.push(Some(first_executor));

        for i in 1..pool_size_usize {
            let mut executor = Executor::from_config_with_shared_modules(
                config.clone(),
                shared_state_store.clone(),
                Some(op_manager.clone()),
                shared_contract_modules.clone(),
                unused_module_cache(),
                shared_delegate_contexts.clone(),
                shared_delegate_counter.clone(),
                shared_inherited_origins.clone(),
                Some(shared_backend_engine.clone()),
                shared_stores.clone(),
                pool_size,
            )
            .await?;

            // Set shared notification storage so this executor uses pool-level storage
            executor.set_shared_notifications(
                shared_notifications.clone(),
                shared_summaries.clone(),
                shared_client_counts.clone(),
            );
            executor.set_recovery_guard(shared_recovery_guard.clone());
            executor.set_stored_state_verified(shared_stored_state_verified.clone());
            executor.set_shared_fast_path_caches(
                shared_summary_cache.clone(),
                shared_delta_cache.clone(),
            );
            executor.set_delegate_notification_tx(delegate_notification_tx.clone());

            runtimes.push(Some(executor));

            // Yield to prevent async starvation during CPU-intensive WASM engine creation
            if i < pool_size_usize - 1 {
                tokio::task::yield_now().await;
            }
        }

        tracing::info!(pool_size = pool_size_usize, "RuntimePool created");

        // Inactive-user reclaim sweep (#4561, P5 of #4381). Spawned ONLY in
        // hosted mode with a non-zero TTL — a Local single-user node spawns
        // nothing, never enumerates the `users/` tree, and so can never reclaim
        // its own (Local-scope) data. The sweep holds a clone of the SAME shared
        // ReDb `Storage` the executors use (single-writer per process), so we
        // pass `shared_state_store.storage()` rather than opening a second
        // database. Its abort guard is owned by the pool so node shutdown tears
        // it down (#4401 discipline).
        let inactive_user_sweep = if crate::wasm_runtime::should_spawn_inactive_user_sweep(
            config.ws_api.hosted_mode,
            config.per_user_inactive_ttl_secs,
        ) {
            crate::wasm_runtime::spawn_inactive_user_sweep(
                config.secrets_dir(),
                shared_state_store.storage(),
                config.per_user_inactive_ttl_secs,
                config.inactive_user_sweep_interval_secs,
                config.inactive_user_sweep_permission_file.clone(),
            )
            .map(|handle| {
                let mut guard = crate::util::AbortOnDrop::new();
                guard.push(handle.abort_handle());
                guard
            })
        } else {
            None
        };

        // Background Local-scope secret snapshot maintenance sweep: enforces
        // per-secret retention on dormant/superseded delegates and caps total
        // snapshot bytes across the node. Skipped under `simulation_tests` so
        // deterministic sims do not run blocking filesystem walks on temp dirs.
        let secret_snapshot_sweep = if !cfg!(feature = "simulation_tests") {
            crate::wasm_runtime::secret_snapshots::spawn_secret_snapshot_sweep(
                config.secrets_dir(),
                shared_state_store.storage(),
                std::time::Duration::from_secs(
                    crate::wasm_runtime::secret_snapshots::DEFAULT_SNAPSHOT_SWEEP_INITIAL_DELAY_SECS,
                ),
                std::time::Duration::from_secs(
                    crate::wasm_runtime::secret_snapshots::DEFAULT_SNAPSHOT_SWEEP_INTERVAL_SECS,
                ),
            )
            .map(|handle| {
                let mut guard = crate::util::AbortOnDrop::new();
                guard.push(handle.abort_handle());
                guard
            })
        } else {
            None
        };

        #[cfg(feature = "redb")]
        let capability_storage: Arc<
            dyn crate::contract::delegate_capabilities::CapabilityStorage,
        > = Arc::new(shared_state_store.inner().clone());
        #[cfg(not(feature = "redb"))]
        let capability_storage: Arc<
            dyn crate::contract::delegate_capabilities::CapabilityStorage,
        > = Arc::new(crate::contract::delegate_capabilities::MemoryCapabilityStorage::default());
        let delegate_capabilities = if config.ws_api.hosted_mode {
            tracing::info!("Hosted mode: delegate capabilities (background runs) are disabled");
            None
        } else {
            let caps = crate::contract::delegate_capabilities::DelegateCapabilities::new(
                capability_storage,
            );
            op_manager.set_delegate_capabilities(&caps);
            Some(caps)
        };

        let factory = ExecutorFactory {
            config: config.clone(),
            op_manager: op_manager.clone(),
            shared_state_store: shared_state_store.clone(),
            shared_notifications: shared_notifications.clone(),
            shared_summaries: shared_summaries.clone(),
            shared_client_counts: shared_client_counts.clone(),
            shared_contract_modules: shared_contract_modules.clone(),
            shared_stores: shared_stores.clone(),
            shared_delegate_modules: shared_delegate_modules.clone(),
            shared_delegate_contexts: shared_delegate_contexts.clone(),
            shared_delegate_counter: shared_delegate_counter.clone(),
            shared_inherited_origins: shared_inherited_origins.clone(),
            shared_backend_engine: shared_backend_engine.clone(),
            delegate_backend_engine: delegate_backend_engine.clone(),
            shared_recovery_guard: shared_recovery_guard.clone(),
            shared_stored_state_verified: shared_stored_state_verified.clone(),
            shared_summary_cache: shared_summary_cache.clone(),
            shared_delta_cache: shared_delta_cache.clone(),
            delegate_notification_tx: delegate_notification_tx.clone(),
            pool_size,
        };
        let delegate_runner = Arc::new(PooledDelegateRunner {
            executor: tokio::sync::Mutex::new(factory.create_delegate_executor().await?),
            factory,
            replacements: AtomicUsize::new(0),
            suspect: SuspectFlag::default(),
        });

        Ok(Self {
            delegate_runner,
            delegate_capabilities,
            runtimes,
            available: Semaphore::new(pool_size_usize),
            config,
            op_manager,
            pool_size: pool_size_usize,
            checked_out: AtomicUsize::new(0),
            replacements_count: AtomicUsize::new(0),
            shared_state_store,
            shared_notifications,
            shared_summaries,
            shared_client_counts,
            shared_stores,
            shared_delegate_contexts,
            delegate_notification_rx: Some(delegate_notification_rx),
            in_flight_contracts: HashMap::new(),
            export_semaphore: Arc::new(Semaphore::new(effective_export_permits(pool_size_usize))),
            _inactive_user_sweep: inactive_user_sweep,
            _secret_snapshot_sweep: secret_snapshot_sweep,
        })
    }

    /// Get the current health status of the pool.
    ///
    /// Returns a tuple of:
    /// - `available`: Number of executors currently available
    /// - `checked_out`: Number of executors currently in use
    /// - `total`: Total pool size
    /// - `replacements`: Number of executors that were replaced due to failures
    pub fn health_status(&self) -> PoolHealthStatus {
        let available = self.runtimes.iter().filter(|s| s.is_some()).count();
        let checked_out = self.checked_out.load(Ordering::SeqCst);
        let delegate_replacements = self.delegate_runner.replacements.load(Ordering::SeqCst);
        let replacements = self.replacements_count.load(Ordering::SeqCst);

        // Check for pool degradation
        let expected_total = available + checked_out;
        if expected_total != self.pool_size {
            tracing::warn!(
                available = available,
                checked_out = checked_out,
                expected = self.pool_size,
                actual = expected_total,
                "Pool capacity mismatch detected - possible semaphore drift"
            );
        }

        PoolHealthStatus {
            available,
            checked_out,
            total: self.pool_size,
            replacements,
            delegate_replacements,
            contracts_in_flight: self.in_flight_contracts.len(),
        }
    }

    /// Log the pool health status at debug level.
    /// Called periodically when there have been replacements to help diagnose issues.
    fn log_health_if_degraded(&self) {
        let status = self.health_status();
        if status.replacements > 0 || status.delegate_replacements > 0 {
            tracing::info!(
                available = status.available,
                checked_out = status.checked_out,
                total = status.total,
                replacements = status.replacements,
                delegate_replacements = status.delegate_replacements,
                "RuntimePool health status (degraded - {} contract and {} delegate replacements)",
                status.replacements,
                status.delegate_replacements
            );
        }
    }

    /// Record that an executor has been checked out for the given contract.
    /// Observability-only — the sequential event loop means at most one contract
    /// is ever in flight at a time.
    ///
    /// Panic safety: WASM traps are caught at the wasmtime boundary and
    /// converted to errors (not Rust panics), so `track_contract_return` is
    /// guaranteed to run after `track_contract_checkout` in the methods below.
    /// There are no `?` operators between the checkout/return calls.
    fn track_contract_checkout(&mut self, key: &ContractKey) {
        *self.in_flight_contracts.entry(*key).or_insert(0) += 1;
    }

    /// Record that an executor has been returned after processing the given contract.
    fn track_contract_return(&mut self, key: &ContractKey) {
        if let std::collections::hash_map::Entry::Occupied(mut e) =
            self.in_flight_contracts.entry(*key)
        {
            *e.get_mut() = e.get().saturating_sub(1);
            if *e.get() == 0 {
                e.remove();
            }
        }
    }

    /// Pop an executor from the pool, blocking until one is available.
    ///
    /// The caller MUST return the executor via `return_executor` after use.
    async fn pop_executor(&mut self) -> Executor<Runtime> {
        // Wait for an available permit
        let permit = self
            .available
            .acquire()
            .await
            .expect("Semaphore should not be closed");

        // Consume the permit without returning it to the semaphore.
        // The permit will be restored in `return_executor` via `add_permits(1)`.
        permit.forget();

        // Track that we're checking out an executor
        self.checked_out.fetch_add(1, Ordering::SeqCst);

        // Find the first available executor
        for slot in &mut self.runtimes {
            if let Some(executor) = slot.take() {
                return executor;
            }
        }

        // This should never happen because of the semaphore
        // But if it does, we need to restore the checked_out count
        self.checked_out.fetch_sub(1, Ordering::SeqCst);
        unreachable!("No executors available despite semaphore permit")
    }

    /// Non-blocking executor checkout: returns `Some(executor)` only if one is
    /// immediately available, `None` otherwise (NEVER awaits/parks the caller).
    ///
    /// Used by the off-loop export admission path (`try_begin_export`), which
    /// runs ON the contract loop and therefore must not block: if no executor is
    /// free right now, the export is rejected (Busy → 503) rather than parking
    /// the loop. Mirrors `pop_executor`'s permit/slot accounting exactly, just
    /// with a non-blocking `try_acquire`.
    fn try_pop_executor(&mut self) -> Option<Executor<Runtime>> {
        let permit = self.available.try_acquire().ok()?;
        // Take the slot BEFORE forgetting the permit: if (impossibly, given the
        // permit==Some-slot-count invariant) no slot is found, dropping `permit`
        // here restores it, so we never leak a permit on the unreachable path.
        let executor = self
            .runtimes
            .iter_mut()
            .find_map(|slot| slot.take())
            .or_else(|| {
                tracing::error!(
                    "try_pop_executor acquired a permit but found no executor slot \
                     (pool invariant violated)"
                );
                None
            })?;
        // Found a slot: now consume the permit (restored in `return_executor`).
        permit.forget();
        self.checked_out.fetch_add(1, Ordering::SeqCst);
        Some(executor)
    }

    /// Return an executor to the pool after use.
    fn return_executor(&mut self, executor: Executor<Runtime>) {
        // Track that we're returning an executor
        self.checked_out.fetch_sub(1, Ordering::SeqCst);

        // Find an empty slot
        if let Some(empty_slot) = self.runtimes.iter_mut().find(|slot| slot.is_none()) {
            *empty_slot = Some(executor);
            self.available.add_permits(1);
        } else {
            // This should never happen, but log it if it does
            tracing::error!(
                pool_size = self.pool_size,
                checked_out = self.checked_out.load(Ordering::SeqCst),
                "No empty slot found when returning executor - pool may be corrupted"
            );
            // Still add the permit back to avoid deadlock
            self.available.add_permits(1);
        }
    }

    /// Check if an executor is healthy and can be reused.
    /// An executor is unhealthy if the WASM engine is in a broken state (e.g., store lost due to panic).
    fn is_executor_healthy(executor: &Executor<Runtime>) -> bool {
        executor.runtime.is_healthy()
    }

    /// Create a new executor to replace a broken one.
    /// Uses the shared StateStore to avoid opening a new database connection.
    async fn create_replacement_executor(&self) -> anyhow::Result<Executor<Runtime>> {
        tracing::warn!("Creating replacement executor due to previous failure");
        self.delegate_runner.factory.create().await
    }

    /// Return an executor to the pool, replacing it if unhealthy.
    ///
    /// This is the single point for post-operation health checking. After any
    /// pool operation (contract or delegate), the executor's WASM store is
    /// checked. If the store was lost (e.g., due to a panic during WASM
    /// execution), a fresh executor is created and returned to the pool instead.
    async fn return_checked(&mut self, executor: Executor<Runtime>, operation: &str) {
        if Self::is_executor_healthy(&executor) {
            self.return_executor(executor);
            return;
        }

        let replacement_num = self.replacements_count.fetch_add(1, Ordering::SeqCst) + 1;
        tracing::warn!(
            operation,
            replacement_number = replacement_num,
            "Executor became unhealthy, creating replacement"
        );
        match self.create_replacement_executor().await {
            Ok(new_executor) => {
                self.return_executor(new_executor);
            }
            Err(e) => {
                tracing::error!(error = %e, "Failed to create replacement executor");
                // Return the broken executor anyway — next operation will fail
                // but at least the pool isn't depleted
                self.return_executor(executor);
            }
        }
        self.log_health_if_degraded();
    }

    /// Replace the pool's capability state, so a test can drive the real
    /// handler with a clock it controls (wake-up intervals are minutes).
    #[cfg(test)]
    pub(crate) fn set_delegate_capabilities_for_test(
        &mut self,
        caps: Arc<crate::contract::delegate_capabilities::DelegateCapabilities>,
    ) {
        self.delegate_capabilities = Some(caps);
    }

    /// Get a reference to the shared state store.
    /// Used for hosting metadata persistence operations during startup.
    pub fn state_store(&self) -> &StateStore<Storage> {
        &self.shared_state_store
    }

    /// Look up a code hash from an instance ID.
    /// Used for legacy contract migration during startup.
    pub fn code_hash_from_id(&self, instance_id: &ContractInstanceId) -> Option<CodeHash> {
        // Try to find the code hash in any available executor
        self.runtimes.iter().flatten().find_map(|executor| {
            executor
                .runtime
                .contract_store
                .code_hash_from_id(instance_id)
        })
    }
}

impl ContractExecutor for RuntimePool {
    fn memory_profile(&self) -> crate::config::MemoryProfile {
        self.config.memory_profile()
    }

    /// Forward the pending-reclamation registration to the ring's retry
    /// queue. See `Ring::pending_reclamation_add` and the
    /// `pending_reclamation` field docs on `HostingManager`. Called by
    /// the `contract_handling` event loop when a fair-queue rejection
    /// drops an `EvictContract` event before it can complete.
    fn track_pending_reclamation(&self, key: ContractKey, expected_generation: u64) {
        self.op_manager
            .ring
            .pending_reclamation_add(key, expected_generation);
    }

    fn lookup_key(&self, instance_id: &ContractInstanceId) -> Option<ContractKey> {
        // Try to find the key in any available executor
        self.runtimes.iter().flatten().find_map(|executor| {
            executor
                .runtime
                .contract_store
                .code_hash_from_id(instance_id)
                .map(|key| ContractKey::from_id_and_code(*instance_id, key))
        })
    }

    fn op_manager_handle(&self) -> Option<Arc<crate::node::OpManager>> {
        Some(self.op_manager.clone())
    }

    fn delegate_capabilities(
        &self,
    ) -> Option<Arc<crate::contract::delegate_capabilities::DelegateCapabilities>> {
        self.delegate_capabilities.clone()
    }

    fn inherited_origins_of(&self, key: &DelegateKey) -> Vec<ContractInstanceId> {
        // Shared by every executor in the pool.
        self.delegate_runner
            .factory
            .shared_inherited_origins
            .get(key)
            .map(|entry| entry.origins.clone())
            .unwrap_or_default()
    }

    fn delegate_code(&self, key: &DelegateKey) -> Option<Vec<u8>> {
        // The delegate index and code cache are shared by every executor in
        // the pool, so any one that is not checked out can answer.
        self.runtimes
            .iter()
            .flatten()
            .find_map(|executor| executor.runtime.delegate_code(key))
    }

    fn registered_delegate_params(
        &self,
        key: &DelegateKey,
    ) -> Result<Parameters<'static>, crate::wasm_runtime::ParamsUnavailable> {
        // Read from the pool's own handles rather than through an executor,
        // as `delegate_code` does: every executor's store shares this index
        // and directory, and a checked-out executor cannot answer, so going
        // through one would turn "every executor busy" into "no parameters"
        // and skip a run that should have happened.
        crate::wasm_runtime::registered_params(
            &self.config.delegates_dir(),
            &self.shared_stores.delegate_index,
            key,
        )
    }

    fn delegate_subscription_store(&self) -> Option<Storage> {
        Some(self.shared_state_store.inner().clone())
    }

    fn fetch_code_by_hash(
        &self,
        code_hash: &CodeHash,
    ) -> Option<std::sync::Arc<ContractCode<'static>>> {
        // Read directly from the shared code cache and contracts directory
        // without checking out a pooled executor (mirrors
        // `registered_delegate_params` above).
        crate::wasm_runtime::ContractStore::fetch_code_by_hash_from(
            &self.shared_stores.contract_code,
            &self.config.contracts_dir(),
            code_hash,
        )
    }

    async fn fetch_contract(
        &mut self,
        key: ContractKey,
        return_contract_code: bool,
    ) -> Result<(Option<WrappedState>, Option<ContractContainer>), ExecutorError> {
        self.track_contract_checkout(&key);
        let mut executor = self.pop_executor().await;
        let result = executor.fetch_contract(key, return_contract_code).await;
        self.return_checked(executor, "fetch_contract").await;
        self.track_contract_return(&key);
        result
    }

    async fn remove_contract(
        &mut self,
        key: &ContractKey,
        expected_generation: u64,
    ) -> Result<(), ExecutorError> {
        // Re-check at deletion time. `EvictContract` is fire-and-forget and
        // fair-queued, so an arbitrary amount of time can pass between the
        // hosting cache evicting the contract and this event being processed.
        // In that window a GET/PUT can re-store the contract (re-hosting it) or
        // a subscription can re-register interest. Reclaiming the on-disk
        // storage then would either leave the contract in-cache-but-not-on-disk
        // or delete the state of a contract that is once again wanted. Bailing
        // out here closes that re-host / re-subscribe TOCTOU window — the
        // hosting cache will issue a fresh `EvictContract` if the contract is
        // genuinely evicted again later.
        //
        // Three guards, in order:
        // 1. `is_hosting_contract` — the hosting cache itself re-added the
        //    contract (a GET refreshed it).
        // 2. `contract_in_use` — client / downstream / network subscription
        //    re-registered interest in this contract. Likewise a delegate's PUT
        //    of it that is still being published.
        // 3. `state_generation != expected_generation` — a state write
        //    occurred between eviction and now. This is the load-bearing
        //    check: `EvictContract{X}` and `PutQuery{X}` are serialized in
        //    the per-key fair queue, but the driver-side `host_contract(X)`
        //    that re-marks X as hosted runs on the driver task AFTER
        //    `PutQuery{X}.await` returns — so the `is_hosting_contract`
        //    re-check above can still see a freshly-PUT contract as "not
        //    hosting" and delete its state. The state-write generation
        //    is bumped under the executor in the contract-handler call
        //    path (i.e. before the PUT response returns), so a write that
        //    raced ahead of this handler will have already advanced it
        //    past `expected_generation`.
        if self.op_manager.ring.is_hosting_contract(key) {
            // The hosting cache itself re-added the contract — a later
            // genuine eviction will emit a fresh `EvictContract`, so we
            // do NOT need a pending-reclamation entry. Adding one here
            // would race the cache and risk a spurious retry against a
            // contract that is still hosted.
            //
            // If a pending entry already exists (e.g. an earlier
            // `contract_in_use` skip queued the key, then a later write
            // re-hosted it via the cache), clear it: the cache is now
            // responsible for emitting a fresh `EvictContract` if and
            // when the contract is evicted again. Leaving the stale
            // pending entry behind would let the sweep keep emitting
            // `EvictContract` events that hit `is_hosting_contract` and
            // bail without progress.
            self.op_manager.ring.pending_reclamation_remove(key);
            tracing::debug!(
                contract = %key,
                "Skipping eviction reclamation — contract was re-hosted \
                 (hosting cache contains it) since it was evicted"
            );
            return Ok(());
        }
        if self.op_manager.ring.contract_in_use(key)
            || self.op_manager.delegate_puts.is_pending(key.id())
        {
            // Either a delegate's PUT of the contract is still being published,
            // which reads the state from the store (#6409).
            //
            // Or a subscriber (client or downstream peer) appeared in the
            // window between eviction and this handler running. The
            // hosting-cache entry is already gone, so when that
            // subscriber later expires/disconnects no cache entry will
            // remain to emit another `EvictContract`. Stash the key in
            // the pending-reclamation queue so the periodic sweep
            // retries once `contract_in_use` becomes false.
            //
            // Disk-leak edge case #2 in PR #4212 review round 7 — see
            // `HostingManager::pending_reclamation` docs.
            self.op_manager
                .ring
                .pending_reclamation_add(*key, expected_generation);
            tracing::debug!(
                contract = %key,
                "Skipping eviction reclamation — contract is in use \
                 (client subscription, downstream subscriber or a delegate's \
                 PUT being published); queued for retry by the periodic sweep"
            );
            return Ok(());
        }
        let current_generation = self.op_manager.ring.state_generation(key);
        if current_generation != expected_generation {
            // A state write (PUT/UPDATE) occurred between eviction and
            // now. Two sub-cases matter for whether we keep the
            // pending-reclamation entry:
            //
            // (a) The contract IS in the hosting cache: PUT's write
            //     path re-hosts via `host_contract`, so the cache
            //     itself now owns subsequent eviction. A later genuine
            //     eviction will emit a fresh `EvictContract` with the
            //     up-to-date generation. Clear the pending entry —
            //     leaving it would let the sweep keep emitting
            //     `EvictContract` events that all bail at the
            //     `is_hosting_contract` check above.
            //
            // (b) The contract is NOT in the hosting cache: UPDATE
            //     bumps `state_generation` without calling
            //     `host_contract`, so a subscriber-only contract that
            //     was evicted and then UPDATEd reaches this branch
            //     with an advanced generation but no cache entry.
            //     Clearing pending here would permanently leak the
            //     on-disk storage once the subscriber later expires
            //     (there is no cache entry left to emit another
            //     `EvictContract`). Upsert the pending entry with the
            //     current generation so the periodic sweep retries
            //     with a fresh `EvictContract{key, current_generation}`;
            //     if no further writes happen the next pass will reach
            //     the reclaim step, and if more writes happen this
            //     upsert repeats until the generation stabilises.
            //     See PR #4212 review round 8.
            if self.op_manager.ring.is_hosting_contract(key) {
                self.op_manager.ring.pending_reclamation_remove(key);
            } else {
                self.op_manager
                    .ring
                    .pending_reclamation_add(*key, current_generation);
            }
            tracing::debug!(
                contract = %key,
                expected_generation,
                current_generation,
                "Skipping eviction reclamation — contract was written since eviction"
            );
            return Ok(());
        }

        // Mirror the pop-an-executor pattern from `fetch_contract`: the
        // checked-out executor owns the `ContractStore` whose on-disk `.wasm`
        // blob must be removed, while the `StateStore` is shared across the
        // pool. Delegating to `Executor::reclaim_contract_storage` keeps the
        // best-effort, idempotent reclaim logic in one place.
        self.track_contract_checkout(key);
        let mut executor = self.pop_executor().await;
        let result = executor.reclaim_contract_storage(key).await;
        self.return_checked(executor, "remove_contract").await;
        self.track_contract_return(key);

        // Translate the `ReclaimOutcome` into pending-reclamation management:
        //   - Full   → forget state_generation + clear pending (existing behavior).
        //   - Partial → keep pending and keep state_generation; the next sweep
        //               retries the half that failed. Avoids leaking the
        //               unreclaimed half forever when a transient DB/FS error
        //               struck only one of the two delete steps. See PR #4212
        //               review round 8.
        //   - Err    → both halves failed; log and keep pending for retry.
        match &result {
            Ok(ReclaimOutcome::Full) => {
                self.op_manager.ring.forget_state_generation(key);
                // A successful retry from the pending-reclamation queue
                // must clear the queue entry too. No-op when the key was
                // not previously pending (the common case — most evictions
                // succeed on the first attempt).
                self.op_manager.ring.pending_reclamation_remove(key);
            }
            Ok(ReclaimOutcome::Partial) => {
                // Upsert pending-reclamation so the periodic sweep retries
                // the unreclaimed half. On the first EvictContract attempt
                // there is NO prior pending entry, so "retaining" alone
                // would leave the failed half permanently leaked — we must
                // affirmatively insert. The current state_generation is
                // captured so the deletion-time guard matches on retry
                // unless new writes have happened in the meantime.
                let current_gen = self.op_manager.ring.state_generation(key);
                self.op_manager
                    .ring
                    .pending_reclamation_add(*key, current_gen);
                tracing::debug!(
                    contract = %key,
                    "partial reclaim — queued for retry via pending_reclamation"
                );
            }
            Err(_) => {
                // Both halves failed. Same logic as Partial: on a first
                // attempt there is no prior pending entry, so we must
                // affirmatively insert one so the periodic sweep retries
                // both halves. (The error itself is logged inside
                // `reclaim_contract_storage`.)
                let current_gen = self.op_manager.ring.state_generation(key);
                self.op_manager
                    .ring
                    .pending_reclamation_add(*key, current_gen);
            }
        }

        // Retract our hosting advertisement once ANY required on-disk half (state
        // or WASM code) is gone — i.e. on `Full` (both gone) OR `Partial` (one gone,
        // the other queued for retry): in either case we can no longer reliably
        // serve `key`, so we must stop advertising it (Fix 1, #4642 spec step 1;
        // invariant 1: advertise iff a fresh in-mesh host). `Err` (BOTH deletes
        // failed → nothing removed → still fully present) keeps the advertisement
        // and retries. This is the RECLAMATION-side backstop: the primary
        // retraction fires at the eviction decision
        // (`operations::retract_advertisement_for_evicted_contract`), because
        // gating the advertisement on this delete succeeding let an evicted
        // contract keep receiving and applying updates forever (#5059 — the
        // newer-generation guard above is a guard on deleting BYTES, and a still-
        // advertised contract keeps tripping it). The three guards above still
        // skip THIS call, and that remains right: a contract kept alive by the
        // re-host race was re-advertised by its own `announce_contract_hosted`.
        // Best-effort (`try_notify_node_event`), healed by the periodic re-request
        // on drop; idempotent, so a later Full retry after a Partial (or any repeat)
        // re-retracts harmlessly.
        if matches!(&result, Ok(ReclaimOutcome::Full | ReclaimOutcome::Partial)) {
            crate::operations::announce_contract_unhosted(self.op_manager.as_ref(), key);
        }
        // Drop the outcome detail at the trait boundary: callers expect
        // `Result<(), ExecutorError>` and cannot act on Full vs Partial.
        result.map(|_| ())
    }

    async fn upsert_contract_state(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
    ) -> Result<UpsertResult, ExecutorError> {
        self.upsert_contract_state_with_policy(
            key,
            update,
            related_contracts,
            code,
            super::UpsertBroadcastPolicy::Always,
        )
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
        self.track_contract_checkout(&key);
        let mut executor = self.pop_executor().await;
        let result = executor
            .upsert_contract_state_with_policy(
                key,
                update,
                related_contracts,
                code,
                broadcast_policy,
            )
            .await;
        self.return_checked(executor, "upsert_contract_state").await;
        self.track_contract_return(&key);
        result
    }

    async fn upsert_contract_state_deferrable(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
    ) -> Result<UpsertOutcome, ExecutorError> {
        self.upsert_contract_state_deferrable_with_policy(
            key,
            update,
            related_contracts,
            code,
            super::UpsertBroadcastPolicy::Always,
        )
        .await
    }

    async fn upsert_contract_state_deferrable_with_policy(
        &mut self,
        key: ContractKey,
        update: Either<WrappedState, StateDelta<'static>>,
        related_contracts: RelatedContracts<'static>,
        code: Option<ContractContainer>,
        broadcast_policy: super::UpsertBroadcastPolicy,
    ) -> Result<UpsertOutcome, ExecutorError> {
        self.track_contract_checkout(&key);
        let mut executor = self.pop_executor().await;
        let result = bridged_upsert_outcome(
            executor
                .bridged_upsert_contract_state_inner(
                    key,
                    update,
                    related_contracts,
                    code,
                    true,
                    broadcast_policy,
                )
                .await,
        );
        self.return_checked(executor, "upsert_contract_state_deferrable")
            .await;
        self.track_contract_return(&key);
        result
    }

    fn register_contract_notifier(
        &mut self,
        instance_id: ContractInstanceId,
        cli_id: ClientId,
        notification_ch: tokio::sync::mpsc::Sender<crate::client_events::HostNotification>,
        summary: Option<StateSummary<'_>>,
        user: Option<crate::wasm_runtime::UserId>,
    ) -> Result<(), Box<RequestError>> {
        // Register in shared storage at pool level.
        // This ensures notifications work regardless of which executor is checked out
        // when the subscription is registered or when updates arrive.
        let owned_summary = summary.map(StateSummary::into_owned);

        // Check if this client is already registered for this contract, and if
        // so refresh its channel — all under ONE write guard.
        //
        // This used to compute the index under a read guard, release it, then
        // re-acquire `get_mut` and write `channels[idx]`. That is a TOCTOU: the
        // entry can change between the two acquisitions. It was masked by the
        // serial `contract_handling` loop, but the maps are typed
        // `Arc<DashMap>` and the failure modes are bad in both directions —
        // before #5040 a shrunk vec meant `channels[idx]` panicked on an
        // out-of-bounds index; once #5040 made the executor DROP an emptied
        // entry, the re-acquired `get_mut` would instead return `None`, the
        // update would be silently skipped, and the client would get a
        // successful subscribe that never delivers. Doing the search and the
        // write under a single guard removes the window entirely rather than
        // trading one failure mode for a quieter one.
        let already_registered =
            self.shared_notifications
                .get_mut(&instance_id)
                .and_then(|mut channels| {
                    let idx = channels
                        .binary_search_by_key(&cli_id, |entry| entry.client_id)
                        .ok()?;
                    let same_channel = channels[idx].sender.same_channel(&notification_ch);
                    if !same_channel {
                        // Preserve original `user` ownership so channel refresh cannot
                        // move an existing subscription to another user or evade the
                        // per-user cap.
                        channels[idx].sender = notification_ch.clone();
                    }
                    Some(same_channel)
                });

        if let Some(same_channel) = already_registered {
            if !same_channel {
                tracing::debug!(
                    client = %cli_id,
                    contract = %instance_id,
                    "Updated notification channel for existing subscription"
                );
            }
        } else {
            // New subscriber: enforce per-contract limit
            let contract_limit = if user.is_some() {
                super::MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT
            } else {
                super::MAX_SUBSCRIBERS_PER_CONTRACT
            };
            let (contract_sub_count, user_sub_count) = self
                .shared_notifications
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
                    .lookup_key(&instance_id)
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
                    .lookup_key(&instance_id)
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
            let client_sub_count = self.shared_client_counts.get(&cli_id).map_or(0, |c| *c);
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
                    .lookup_key(&instance_id)
                    .unwrap_or_else(|| synthetic_key(instance_id));
                return Err(subscriber_limit_error(
                    key,
                    &format!(
                        "per-client subscription limit ({}) reached",
                        super::MAX_SUBSCRIPTIONS_PER_CLIENT
                    ),
                ));
            }

            // Insert in sorted order for efficient lookup
            let mut channels = self.shared_notifications.entry(instance_id).or_default();
            let insert_pos = channels.partition_point(|entry| entry.client_id < cli_id);
            channels.insert(
                insert_pos,
                super::SubscriberEntry::new(cli_id, notification_ch, user),
            );
            let total = channels.len();
            drop(channels); // Release DashMap ref before accessing another entry

            *self.shared_client_counts.entry(cli_id).or_insert(0) += 1;
            tracing::debug!(
                client = %cli_id,
                contract = %instance_id,
                total_subscribers = total,
                "Registered new subscription in shared pool storage"
            );
        }

        // Also register the summary
        self.shared_summaries
            .entry(instance_id)
            .or_default()
            .insert(cli_id, owned_summary);

        Ok(())
    }

    async fn execute_delegate_request(
        &mut self,
        req: DelegateRequest<'_>,
        origin_contract: Option<&ContractInstanceId>,
        caller_delegate: Option<&DelegateKey>,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&UserSecretContext>,
    ) -> Response {
        // The delegate executor, never a pooled one: see `PooledDelegateRunner`.
        use crate::contract::delegate_lane::DelegateRunner;
        self.delegate_runner
            .run(
                req,
                origin_contract,
                caller_delegate,
                connection_scope,
                user_context,
            )
            .await
    }

    async fn execute_delegate_hop(
        &mut self,
        req: DelegateRequest<'_>,
        caller_delegate: &DelegateKey,
        connection_scope: crate::client_events::ConnectionScope,
        user_context: Option<&UserSecretContext>,
    ) -> Response {
        use crate::contract::delegate_lane::DelegateRunner;
        // The hop's target runs under the originating user: that user's
        // secrets and context (`None` on a node that is not hosted).
        self.delegate_runner
            .run(
                req,
                None,
                Some(caller_delegate),
                connection_scope,
                user_context,
            )
            .await
    }

    fn delegate_runner(&self) -> Option<Arc<dyn crate::contract::delegate_lane::DelegateRunner>> {
        Some(self.delegate_runner.clone())
    }

    fn hosted_mode(&self) -> bool {
        self.config.ws_api.hosted_mode
    }

    fn take_delegate_context(
        &mut self,
        delegate: &DelegateKey,
        user: Option<&crate::wasm_runtime::UserId>,
    ) -> Option<Vec<u8>> {
        // The pool's one cache, shared by every executor (and by any executor
        // checked out right now), so no executor needs to be popped.
        self.shared_delegate_contexts.take(delegate, user)
    }

    fn restore_delegate_context(
        &mut self,
        delegate: &DelegateKey,
        user: Option<&crate::wasm_runtime::UserId>,
        context: Vec<u8>,
    ) {
        // Logs if an entry is already there; see `DelegateContextStore::restore`.
        self.shared_delegate_contexts
            .restore(delegate, user, context);
    }

    fn try_begin_export(
        &mut self,
        user_context: &UserSecretContext,
        token: &[u8],
    ) -> ExportAdmission {
        // FULLY NON-BLOCKING admission — this runs ON the contract loop, so it
        // must never await/park. Three non-blocking steps, in order:
        //
        // 1. Export-concurrency permit, `min(MAX_CONCURRENT_EXPORTS,
        //    pool_size-1)`. On a 1-executor pool this is 0, so exports are
        //    disabled here. Over the cap → Busy (HTTP 503), never queued.
        let Ok(permit) = self.export_semaphore.clone().try_acquire_owned() else {
            return ExportAdmission::Busy;
        };
        // 2. Leave one executor for the loop, counting what the pool holds NOW
        //    rather than its start-up size. Only the loop returns executors, so
        //    it must never have to wait for one that an export holds. `&mut
        //    self` means nothing else can take an executor between this check
        //    and step 3.
        if self.available.available_permits() < 2 {
            return ExportAdmission::Busy;
        }
        // 3. A pool executor, taken NON-BLOCKING: awaiting one here would park
        //    the loop (the #4531 deadlock). Step 2 means one is there; if not,
        //    Busy, and the permit drops here (restoring the export slot).
        let Some(executor) = self.try_pop_executor() else {
            return ExportAdmission::Busy;
        };

        // Own the inputs so the spawned task's closure is `'static`. The token is
        // copied into a Zeroizing buffer wiped when the job drops it, so the
        // high-value credential is not left in an un-zeroized Vec.
        ExportAdmission::Admitted(Box::new(ExportJob {
            executor,
            _permit: permit,
            user_context: user_context.clone(),
            token: zeroize::Zeroizing::new(token.to_vec()),
        }))
    }

    async fn finish_export(&mut self, done: ExportDone) -> Result<Vec<u8>, ExecutorError> {
        let ExportDone { executor, result } = done;
        match executor {
            // Normal path: the export ran (success or a clean export error) and
            // handed the executor back. Return it through the health-checked path
            // (it stays healthy — a read-only walk runs no WASM — but this keeps
            // the accounting identical to every other op).
            Some(executor) => {
                self.return_checked(executor, "export_user_secrets").await;
            }
            // The offloaded export task PANICKED: the executor was owned by the
            // unwinding blocking thread and is gone. Build a replacement and
            // return THAT so the pool's permit is restored and capacity is not
            // permanently leaked — exactly the "health check replaces a broken
            // executor" semantic, here for a lost-to-panic executor.
            None => {
                tracing::error!("export offload task panicked; replacing the lost pool executor");
                match self.create_replacement_executor().await {
                    // `return_executor` fills the slot the lost executor vacated
                    // and restores the pool permit (sub checked_out, add_permits).
                    Ok(replacement) => self.return_executor(replacement),
                    Err(e) => {
                        // Could not build a replacement (a serious node problem on
                        // its own). Do NOT restore the permit: leaving the slot
                        // empty WITHOUT a matching permit keeps the pool invariant
                        // `available permits == count of Some(executor) slots`, so
                        // `pop_executor` can never acquire a permit and then find
                        // no executor (its `unreachable!`). The pool is one
                        // executor smaller until restart; that's the safe choice
                        // versus a latent slot/permit mismatch.
                        tracing::error!(
                            error = %e,
                            "failed to replace export-panicked executor; pool capacity reduced by one"
                        );
                        self.checked_out.fetch_sub(1, Ordering::SeqCst);
                    }
                }
            }
        }
        result
    }

    /// Run a live secret import (#4592), awaited ON the contract loop, on the
    /// DELEGATE executor under its lock. The import WRITES to the
    /// `SecretsStore`, whose write path (fixed sibling `.tmp` + check-then-write)
    /// assumes node-wide write serialization. Every delegate `set_secret` runs on
    /// the same executor under the same lock (`PooledDelegateRunner`), so an
    /// import can never race another writer on the same secret file (Codex P1),
    /// including one from a delegate run on the delegate lane. The heavy work is
    /// acceptable on the loop because the endpoint is loopback +
    /// dashboard-gated (operator's one-shot migration), not the
    /// authenticated-remote DoS surface that justified off-loop export.
    async fn import_secrets(
        &mut self,
        target_scope: crate::contract::handler::ImportTargetScope,
        bundle: &[u8],
        key: &[u8],
        key_kind: crate::contract::handler::BundleKeyKind,
        overwrite: bool,
    ) -> Result<crate::wasm_runtime::secret_export::ImportReport, ExecutorError> {
        use crate::contract::handler::{BundleKeyKind, ImportTargetScope};
        use crate::wasm_runtime::secret_export::{BundleKeyMaterial, TargetScope};
        let scope = match target_scope {
            ImportTargetScope::Local => TargetScope::Local,
        };
        let material = match key_kind {
            BundleKeyKind::Token => BundleKeyMaterial::Token(key),
            BundleKeyKind::Passphrase => BundleKeyMaterial::Passphrase(key),
        };
        // On the DELEGATE executor, under its lock: delegate `set_secret`
        // writes go through that executor's `SecretsStore`, so this keeps
        // every secret write in one serialization domain now that delegates
        // run off the loop too (see `PooledDelegateRunner`).
        self.delegate_runner
            .with_executor("import_secrets", |executor| {
                executor.import_secrets(&scope, bundle, &material, overwrite)
            })
            .await
            .and_then(|result| result)
    }

    fn get_subscription_info(&self) -> Vec<crate::message::SubscriptionInfo> {
        // Read subscription info from shared storage at pool level
        self.shared_notifications
            .iter()
            .flat_map(|entry| {
                let instance_id = *entry.key();
                entry
                    .value()
                    .iter()
                    .map(move |sub| crate::message::SubscriptionInfo {
                        instance_id,
                        client_id: sub.client_id,
                        last_update: None, // Pool doesn't track last update time
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Remove all subscriptions for a disconnected client.
    ///
    /// Cleans up both notification channels and stored summaries across all contracts.
    /// Without this, disconnected clients leak entries in shared_summaries and
    /// shared_notifications indefinitely.
    fn remove_client(&mut self, client_id: ClientId) {
        remove_shared_client(
            &self.shared_notifications,
            &self.shared_summaries,
            &self.shared_client_counts,
            client_id,
        );
    }

    /// Remove one client's subscription to one contract.
    ///
    /// The single-pair form of [`Self::remove_client`]. Dropping the sender
    /// closes the client's notification stream for this contract, and the
    /// per-client counter is decremented so the slot can be reused.
    fn remove_client_subscription(
        &mut self,
        instance_id: ContractInstanceId,
        client_id: ClientId,
    ) -> bool {
        remove_shared_subscription(
            &self.shared_notifications,
            &self.shared_summaries,
            &self.shared_client_counts,
            instance_id,
            client_id,
        )
    }

    async fn summarize_contract_state(
        &mut self,
        key: ContractKey,
    ) -> Result<StateSummary<'static>, ExecutorError> {
        self.track_contract_checkout(&key);
        let mut executor = self.pop_executor().await;
        let result = executor.summarize_contract_state(key).await;
        self.return_checked(executor, "summarize_contract_state")
            .await;
        self.track_contract_return(&key);
        result
    }

    async fn get_contract_state_delta(
        &mut self,
        key: ContractKey,
        their_summary: StateSummary<'static>,
    ) -> Result<StateDelta<'static>, ExecutorError> {
        self.track_contract_checkout(&key);
        let mut executor = self.pop_executor().await;
        let result = executor.get_contract_state_delta(key, their_summary).await;
        self.return_checked(executor, "get_contract_state_delta")
            .await;
        self.track_contract_return(&key);
        result
    }

    fn take_delegate_notification_rx(&mut self) -> Option<super::DelegateNotificationReceiver> {
        self.delegate_notification_rx.take()
    }
}

/// Takes one disconnected client out of every contract's subscriber entries.
///
/// The pool's shared maps and a standalone executor's own maps differ only in
/// type (`DashMap`, `HashMap`), so both pass the two `retain_*` methods to
/// their map's `retain` and then call [`Self::finish`].
pub(super) struct ClientRemoval {
    client_id: ClientId,
    notifications: usize,
    summaries: usize,
}

impl ClientRemoval {
    pub(super) fn new(client_id: ClientId) -> Self {
        Self {
            client_id,
            notifications: 0,
            summaries: 0,
        }
    }

    /// Remove the client's channel from one contract's sorted list, which
    /// closes its notification stream. False if that leaves the list empty.
    pub(super) fn retain_channels(&mut self, channels: &mut Vec<super::SubscriberEntry>) -> bool {
        if let Ok(i) = channels.binary_search_by_key(&self.client_id, |entry| entry.client_id) {
            channels.remove(i);
            self.notifications += 1;
        }
        !channels.is_empty()
    }

    /// Remove the client's summary for one contract. False if that leaves the
    /// contract with none.
    pub(super) fn retain_summaries(
        &mut self,
        summaries: &mut HashMap<ClientId, Option<StateSummary<'static>>>,
    ) -> bool {
        if summaries.remove(&self.client_id).is_some() {
            self.summaries += 1;
        }
        !summaries.is_empty()
    }

    /// Log the removal. Returns whether the client was subscribed to anything,
    /// in which case the caller must drop its subscription count.
    pub(super) fn finish(self) -> bool {
        if self.notifications > 0 || self.summaries > 0 {
            tracing::info!(
                client = %self.client_id,
                removed_notifications = self.notifications,
                removed_summaries = self.summaries,
                "Cleaned up subscriptions for disconnected client"
            );
        }
        self.notifications > 0
    }
}

/// The pool's removal of everything a disconnected client holds, over the
/// three maps the pool shares between its executors. A free function so it can
/// be tested without constructing a `RuntimePool`.
pub(in crate::contract::executor) fn remove_shared_client(
    notifications: &SharedNotifications,
    summaries: &SharedSummaries,
    client_counts: &SharedClientCounts,
    client_id: ClientId,
) {
    let mut removal = ClientRemoval::new(client_id);
    notifications.retain(|_contract, channels| removal.retain_channels(channels));
    summaries.retain(|_contract, summaries| removal.retain_summaries(summaries));
    if removal.finish() {
        client_counts.remove(&client_id);
    }
}

/// The pool's single-pair subscription removal, over the three maps the pool
/// shares between its executors. A free function so it can be tested without
/// constructing a `RuntimePool`.
///
/// Drops `client_id`'s notification sender for `instance_id` (closing the
/// client's notification stream for that contract) and its stored summary, and
/// decrements its per-client count. Returns whether a sender was registered.
fn remove_shared_subscription(
    notifications: &SharedNotifications,
    summaries: &SharedSummaries,
    client_counts: &SharedClientCounts,
    instance_id: ContractInstanceId,
    client_id: ClientId,
) -> bool {
    // `remove_if_mut` keeps the find-remove-and-drop-if-empty step under one
    // shard lock, so a concurrent registration for the same contract cannot be
    // deleted along with an entry that only looked empty.
    let mut removed = false;
    notifications.remove_if_mut(&instance_id, |_, channels| {
        if let Ok(i) = channels.binary_search_by_key(&client_id, |entry| entry.client_id) {
            channels.remove(i);
            removed = true;
        }
        channels.is_empty()
    });

    summaries.remove_if_mut(&instance_id, |_, client_summaries| {
        client_summaries.remove(&client_id);
        client_summaries.is_empty()
    });

    if removed {
        let now_zero = client_counts
            .get_mut(&client_id)
            .map(|mut count| {
                *count = count.saturating_sub(1);
                *count == 0
            })
            .unwrap_or(false);
        if now_zero {
            // Conditional: a registration between the decrement and here has
            // already raised the count again, and must keep its entry.
            client_counts.remove_if(&client_id, |_, count| *count == 0);
        }
        tracing::debug!(
            contract = %instance_id,
            client = %client_id,
            "Removed client subscription"
        );
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ConfigArgs, GlobalTestMetrics};

    /// The pool's per-pair removal touches only the one (contract, client)
    /// pair, closes that client's stream, and frees exactly one slot.
    #[test]
    fn remove_shared_subscription_removes_only_the_pair() {
        let notifications: SharedNotifications = Arc::new(crate::util::compact_dashmap());
        let summaries: SharedSummaries = Arc::new(crate::util::compact_dashmap());
        let counts: SharedClientCounts = Arc::new(crate::util::compact_dashmap());

        let a = ContractInstanceId::new([1; 32]);
        let b = ContractInstanceId::new([2; 32]);
        let me = ClientId::next();
        let other = ClientId::next();

        let (me_a_tx, mut me_a_rx) = tokio::sync::mpsc::channel(1);
        let (me_b_tx, _me_b_rx) = tokio::sync::mpsc::channel(1);
        let (other_a_tx, _other_a_rx) = tokio::sync::mpsc::channel(1);
        let mut a_channels = vec![
            super::SubscriberEntry::new(me, me_a_tx, None),
            super::SubscriberEntry::new(other, other_a_tx, None),
        ];
        a_channels.sort_by_key(|entry| entry.client_id);
        notifications.insert(a, a_channels);
        notifications.insert(b, vec![super::SubscriberEntry::new(me, me_b_tx, None)]);
        summaries.insert(a, [(me, None), (other, None)].into_iter().collect());
        summaries.insert(b, [(me, None)].into_iter().collect());
        counts.insert(me, 2);
        counts.insert(other, 1);

        assert!(remove_shared_subscription(
            &notifications,
            &summaries,
            &counts,
            a,
            me
        ));

        // The client's sender for A is gone, so its stream ends.
        assert!(
            me_a_rx.try_recv().is_err() && me_a_rx.is_closed(),
            "the unsubscribed client's notification channel must be closed"
        );
        let a_now = notifications.get(&a).expect("other client still on A");
        assert_eq!(a_now.len(), 1);
        assert_eq!(a_now[0].client_id, other);
        drop(a_now);
        assert!(!summaries.get(&a).unwrap().contains_key(&me));
        assert!(summaries.get(&a).unwrap().contains_key(&other));
        // B untouched, one slot freed.
        assert_eq!(notifications.get(&b).unwrap().len(), 1);
        assert_eq!(*counts.get(&me).unwrap(), 1);
        assert_eq!(*counts.get(&other).unwrap(), 1);

        // Not subscribed any more: a no-op that must not decrement again.
        assert!(!remove_shared_subscription(
            &notifications,
            &summaries,
            &counts,
            a,
            me
        ));
        assert_eq!(*counts.get(&me).unwrap(), 1);

        // Last subscription: the counter entry and the empty contract entries go.
        assert!(remove_shared_subscription(
            &notifications,
            &summaries,
            &counts,
            b,
            me
        ));
        assert!(counts.get(&me).is_none());
        assert!(notifications.get(&b).is_none());
        assert!(summaries.get(&b).is_none());
    }
    use freenet_stdlib::prelude::{
        ContractCode, ContractContainer, ContractKey, ContractWasmAPIVersion, Parameters,
        WrappedContract, WrappedState,
    };
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    /// Through the call protocol: after a call PANICKED, a failed replacement
    /// refuses the next call (it does not run on the executor left mid-call)
    /// and keeps the mark, so the call after that retries; a successful
    /// replacement runs the call on the NEW executor and clears the mark.
    ///
    /// FALSIFY: in `run_guarded`, drop the `if suspect.is_set() { return
    /// None; }` after the pre-call recover; the refused call runs on the
    /// panicked executor (and its `done()` clears the mark).
    #[tokio::test]
    async fn a_failed_replacement_refuses_the_call_and_retries_next_time() {
        #[derive(Debug, PartialEq)]
        struct Fake(u32);
        let flag = SuspectFlag::default();
        let mut executor = Fake(1);
        // A call panicked: armed, never disarmed.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _call = flag.begin();
            panic!("host bug");
        }));
        assert!(panicked.is_err());
        let mut ran = 0;
        let out = run_guarded(
            &flag,
            &mut executor,
            |_| async { None::<Fake> },
            |_| true,
            |_| {
                ran += 1;
            },
        )
        .await;
        assert!(out.is_none(), "the call is refused");
        assert_eq!(ran, 0, "nothing ran on the executor left mid-call");
        assert!(flag.is_set(), "still marked, so the next call retries");
        assert_eq!(executor, Fake(1));

        let out = run_guarded(
            &flag,
            &mut executor,
            |_| async { Some(Fake(2)) },
            |_| true,
            |e: &mut Fake| e.0,
        )
        .await;
        assert_eq!(out, Some(2), "the call ran on the replacement");
        assert!(!flag.is_set());
    }

    /// The mark is cleared only by a SUCCESSFUL replacement: a failed one, or
    /// one whose future is dropped mid-await, leaves it set for a retry.
    ///
    /// FALSIFY: clear the mark before awaiting `replace` in
    /// `SuspectFlag::recover` (or clear it unconditionally after).
    #[tokio::test]
    async fn a_failed_or_cancelled_replacement_keeps_the_executor_suspect() {
        let flag = SuspectFlag::default();
        flag.recover(async { false }).await;
        assert!(flag.is_set(), "a failed replacement leaves the mark set");
        flag.recover(async { true }).await;
        assert!(!flag.is_set(), "a successful replacement clears it");
        let pending = flag.recover(std::future::pending::<bool>());
        assert!(
            futures::FutureExt::now_or_never(pending).is_none(),
            "the replacement is still in progress"
        );
        assert!(flag.is_set(), "a cancelled replacement leaves the mark set");
    }

    /// A call that PANICS out of `with_executor`'s closure leaves the
    /// delegate executor marked suspect, so the next call replaces it before
    /// running; a call that returns does not.
    ///
    /// FALSIFY: give `SuspectCall` a `Drop` that clears the flag (a panic then
    /// clears it too), or have `begin` not set it.
    #[test]
    fn a_call_that_panics_leaves_the_executor_suspect() {
        let flag = SuspectFlag::default();
        flag.begin().done();
        assert!(!flag.take(), "a call that returned is not suspect");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _call = flag.begin();
            panic!("delegate call panicked");
        }));
        assert!(panicked.is_err());
        assert!(
            flag.take(),
            "a call that panicked leaves the executor suspect"
        );
        assert!(!flag.take(), "taking the mark clears it");
    }

    /// The contract module cache is keyed by code hash, so its interest
    /// predicate must answer "is ANY in-use instance running this code?" — a
    /// many-to-one question `Ring::contract_in_use` cannot answer per key
    /// (#5268). These pin that translation, the index gating, and the
    /// memoization window.
    mod in_use_code_hashes {
        use super::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        fn index_of(entries: &[(ContractKey, u8)]) -> crate::wasm_runtime::SharedContractIndex {
            let index = crate::wasm_runtime::SharedContractIndex::default();
            for (key, code_seed) in entries {
                index.insert(*key.id(), CodeHash::from_code(&[*code_seed; 64]));
            }
            index
        }

        /// Many instances, one code: ONE in-use instance is enough to make the
        /// whole code hash interested, and a code hash no in-use instance runs
        /// is not.
        #[test]
        fn any_in_use_instance_makes_its_code_interested() {
            // Three parameterizations of code A, one of code B.
            let (_, a0) = make_contract(1, 10);
            let (_, a1) = make_contract(1, 11);
            let (_, a2) = make_contract(1, 12);
            let (_, b0) = make_contract(2, 10);
            let index = index_of(&[(a0, 1), (a1, 1), (a2, 1), (b0, 2)]);
            let code_a = CodeHash::from_code(&[1u8; 64]);
            let code_b = CodeHash::from_code(&[2u8; 64]);

            // Only the MIDDLE instance of code A is in use, and nothing of B.
            let in_use = vec![*a1.id()];
            let resolver = InUseCodeHashes::with_source(
                Box::new(move || in_use.clone()),
                index,
                Duration::from_secs(10),
            );

            assert!(
                resolver.contains(&code_a),
                "one in-use instance must make its code interested — keeping the \
                 module its siblings share resident"
            );
            assert!(
                !resolver.contains(&code_b),
                "code no in-use instance runs must not be interested"
            );
        }

        /// Nothing in use, and an in-use instance the index has never heard of,
        /// both resolve to "not interested" rather than panicking or admitting.
        #[test]
        fn unindexed_or_absent_demand_is_not_interested() {
            let (_, indexed) = make_contract(1, 10);
            let (_, unindexed) = make_contract(3, 10);
            let code = CodeHash::from_code(&[1u8; 64]);

            let empty = InUseCodeHashes::with_source(
                Box::new(Vec::new),
                index_of(&[(indexed, 1)]),
                Duration::from_secs(10),
            );
            assert!(
                !empty.contains(&code),
                "no demand means nothing is interested"
            );

            // In use, but this node never indexed it, so it cannot be resolved to
            // any code — the same gate `fetch_contract` applies.
            let in_use = vec![*unindexed.id()];
            let unresolvable = InUseCodeHashes::with_source(
                Box::new(move || in_use.clone()),
                index_of(&[(indexed, 1)]),
                Duration::from_secs(10),
            );
            assert!(
                !unresolvable.contains(&code),
                "an in-use instance absent from the index resolves to no code"
            );
        }

        /// The snapshot is reused within its window and recomputed after it, so
        /// an eviction sweep over thousands of entries pays for one scan.
        #[test]
        fn snapshot_is_memoized_within_its_window() {
            let (_, key) = make_contract(1, 10);
            let code = CodeHash::from_code(&[1u8; 64]);
            let index = index_of(&[(key, 1)]);
            let calls = Arc::new(AtomicUsize::new(0));

            let counted = {
                let calls = calls.clone();
                let id = *key.id();
                move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    vec![id]
                }
            };
            let resolver = InUseCodeHashes::with_source(
                Box::new(counted.clone()),
                index.clone(),
                Duration::from_secs(3600),
            );
            for _ in 0..50 {
                assert!(resolver.contains(&code));
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "50 lookups inside the window must cost ONE scan of the in-use set"
            );

            // A zero-length window recomputes every time — the same code path,
            // proving the memoization is the interval and not a one-shot latch.
            calls.store(0, Ordering::SeqCst);
            let unthrottled =
                InUseCodeHashes::with_source(Box::new(counted), index, Duration::ZERO);
            for _ in 0..5 {
                assert!(unthrottled.contains(&code));
            }
            assert_eq!(
                calls.load(Ordering::SeqCst),
                5,
                "an expired window must recompute rather than latch the first answer"
            );
        }

        /// Demand that appears after a snapshot is picked up once the window
        /// elapses — the staleness bound this design accepts, stated as a test.
        #[test]
        fn new_demand_is_visible_after_the_window() {
            let (_, key) = make_contract(1, 10);
            let code = CodeHash::from_code(&[1u8; 64]);
            let live: Arc<Mutex<Vec<ContractInstanceId>>> = Arc::new(Mutex::new(Vec::new()));

            let source = {
                let live = live.clone();
                move || live.lock().unwrap().clone()
            };
            let resolver = InUseCodeHashes::with_source(
                Box::new(source),
                index_of(&[(key, 1)]),
                Duration::ZERO,
            );
            assert!(!resolver.contains(&code));

            live.lock().unwrap().push(*key.id());
            assert!(
                resolver.contains(&code),
                "demand appearing after a snapshot must be picked up on the next \
                 refresh"
            );
        }
    }

    /// Synthetic contract container. The bytes are never executed
    /// (`remove_contract` only deletes files / DB rows), so a fake blob is
    /// sufficient — mirrors `runtime.rs`'s `make_contract` helper.
    fn make_contract(code_seed: u8, param_seed: u8) -> (ContractContainer, ContractKey) {
        let code = ContractCode::from(vec![code_seed; 64]);
        let params = Parameters::from(vec![param_seed; 8]);
        let key = ContractKey::from_params_and_code(&params, &code);
        let wrapped = WrappedContract::new(Arc::new(code), params);
        let container = ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped));
        (container, key)
    }

    /// The start-up manifest refresh (`refresh_capability_manifests`) reads a
    /// delegate's code through `RuntimePool::delegate_code`. Through the real
    /// pool and store: a registered delegate's exact module comes back, and an
    /// unknown key gives `None`.
    #[cfg(feature = "wasmtime-backend")]
    #[tokio::test]
    async fn delegate_code_returns_the_stored_module() {
        use crate::wasm_runtime::DelegateRuntimeInterface;
        use chacha20poly1305::{KeyInit, XChaCha20Poly1305};

        let config_args = ConfigArgs {
            id: Some("pool-delegate-code".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        let mut pool = RuntimePool::new(
            config,
            op_manager,
            NonZeroUsize::new(2).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        let code = crate::wasm_runtime::tests::get_test_module("test_delegate_lifecycle")
            .expect("build the fixture delegate");
        let delegate = DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &code.clone().into(),
            &b"params".to_vec().into(),
        ))));
        let key = delegate.key().clone();
        pool.runtimes[0]
            .as_mut()
            .expect("pool executor present")
            .runtime
            .register_delegate(
                delegate,
                XChaCha20Poly1305::new(&[0u8; 32].into()),
                [0u8; 24].into(),
            )
            .expect("register the delegate");

        assert_eq!(pool.delegate_code(&key), Some(code));
        assert_eq!(
            pool.delegate_code(&DelegateKey::new([1; 32], CodeHash::new([1; 32]))),
            None
        );
    }

    /// Every pooled executor records stored states it has verified in the one
    /// map the pool owns, so a stored state is verified once per process and
    /// not once per executor.
    ///
    /// FALSIFY by giving an executor a map of its own in `RuntimePool::new`
    /// (drop its `set_stored_state_verified` call): the matching assertion
    /// fails.
    #[cfg(feature = "wasmtime-backend")]
    #[tokio::test]
    async fn pooled_executors_share_one_verified_record() {
        let config_args = ConfigArgs {
            id: Some("pool-shared-stored-state-verified".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        let pool = RuntimePool::new(
            config,
            op_manager,
            NonZeroUsize::new(3).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        for (i, executor) in pool.runtimes.iter().enumerate() {
            let executor = executor.as_ref().expect("pool executor present");
            assert!(
                Arc::ptr_eq(
                    &executor.stored_state_verified,
                    &pool.delegate_runner.factory.shared_stored_state_verified
                ),
                "executor {i} has its own verified record instead of the pool's"
            );
        }

        // A replacement executor built later shares it too.
        let replacement = pool
            .delegate_runner
            .factory
            .create()
            .await
            .expect("build a replacement executor");
        assert!(
            Arc::ptr_eq(
                &replacement.stored_state_verified,
                &pool.delegate_runner.factory.shared_stored_state_verified
            ),
            "a replacement executor has its own verified record"
        );
    }

    /// The pool's `take_delegate_context` and `restore_delegate_context` act on
    /// the one context cache every pooled executor's runs use, so a context
    /// put back through the pool is what a run on any executor reads, and a
    /// context a run wrote on any executor is what the pool takes.
    ///
    /// FALSIFY by giving either method a cache of its own (for example
    /// `crate::wasm_runtime::new_delegate_context_cache()` in place of
    /// `self.shared_delegate_contexts`): the matching assertion fails.
    #[cfg(feature = "wasmtime-backend")]
    #[tokio::test]
    async fn pool_take_and_restore_use_the_cache_pooled_runs_use() {
        let config_args = ConfigArgs {
            id: Some("pool-shared-delegate-contexts".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        let mut pool = RuntimePool::new(
            config,
            op_manager,
            NonZeroUsize::new(2).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        let key = DelegateKey::new([0x6f; 32], CodeHash::new([0x6f; 32]));
        let user = crate::wasm_runtime::UserId::new([0x6f; 32]);

        pool.restore_delegate_context(&key, Some(&user), b"restored".to_vec());
        for (n, slot) in pool.runtimes.iter().enumerate() {
            let executor = slot.as_ref().expect("pool executor present");
            assert_eq!(
                executor.runtime.delegate_contexts().get(&key, Some(&user)),
                Some(b"restored".to_vec()),
                "pooled executor {n} must read the context restored through the pool"
            );
        }

        pool.runtimes[1]
            .as_ref()
            .expect("pool executor present")
            .runtime
            .delegate_contexts()
            .store(&key, Some(&user), b"written-by-a-run".to_vec());
        assert_eq!(
            pool.take_delegate_context(&key, Some(&user)),
            Some(b"written-by-a-run".to_vec()),
            "the pool must take the context a pooled run wrote"
        );
        assert_eq!(
            pool.runtimes[0]
                .as_ref()
                .expect("pool executor present")
                .runtime
                .delegate_contexts()
                .get(&key, Some(&user)),
            None,
            "taking through the pool removes it from the cache every run uses"
        );
    }

    /// #5616: a node-started delegate run gets its parameters from
    /// `RuntimePool::registered_delegate_params`, and the pool answers from its
    /// own shared index and delegate directory rather than through an
    /// executor. So the answer must not depend on an executor being free: with
    /// EVERY executor checked out, a registered delegate still gets its
    /// parameters. Going through an executor, as `delegate_code` does, would
    /// turn "all busy" into "no parameters" and silently drop the run.
    #[cfg(feature = "wasmtime-backend")]
    #[tokio::test]
    async fn registered_delegate_params_answers_with_every_executor_checked_out() {
        use crate::wasm_runtime::{DelegateRuntimeInterface, ParamsUnavailable};
        use chacha20poly1305::{KeyInit, XChaCha20Poly1305};

        let config_args = ConfigArgs {
            id: Some("pool-registered-params".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        let mut pool = RuntimePool::new(
            config,
            op_manager,
            NonZeroUsize::new(2).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        // Any bytes do: registration stores the module without running it.
        let code = vec![0x5A; 64];
        let delegate = DelegateContainer::Wasm(DelegateWasmAPIVersion::V1(Delegate::from((
            &code.into(),
            &b"room-5616".to_vec().into(),
        ))));
        let key = delegate.key().clone();
        pool.runtimes[0]
            .as_mut()
            .expect("pool executor present")
            .runtime
            .register_delegate(
                delegate,
                XChaCha20Poly1305::new(&[0u8; 32].into()),
                [0u8; 24].into(),
            )
            .expect("register the delegate");

        let checked_out = [pool.pop_executor().await, pool.pop_executor().await];
        assert!(
            pool.runtimes.iter().all(Option::is_none),
            "every executor must be checked out, or this measures nothing"
        );
        assert_eq!(
            pool.registered_delegate_params(&key)
                .map(|p| p.as_ref().to_vec()),
            Ok(b"room-5616".to_vec())
        );
        assert_eq!(
            pool.registered_delegate_params(&DelegateKey::new([1; 32], CodeHash::new([1; 32])))
                .map(|p| p.as_ref().to_vec()),
            Err(ParamsUnavailable::NotRegistered)
        );
        drop(checked_out);
    }

    /// Every executor of a real `RuntimePool` — including a replacement — uses
    /// the SAME summary and delta cache (#5795), sized to `pool_size ×` the
    /// per-executor budget, and the exported budget gauge equals that aggregate
    /// (the executors' discarded private caches withdrew their contribution).
    ///
    /// Every executor also holds the pool's delegate notification sender
    /// (#5488). An executor without it returns from the post-commit fan-out
    /// silently, and the E2E test
    /// `test_delegate_is_notified_when_a_subscribed_contract_updates` only ever
    /// runs on the first slot, so the loop-built and replacement wiring sites
    /// are pinned here.
    #[tokio::test]
    async fn pool_executors_share_fast_path_caches_and_notification_sender() {
        let config_args = ConfigArgs {
            id: Some("pool-shared-fast-path-caches".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        const POOL: usize = 3;
        let pool = RuntimePool::new(
            config,
            op_manager.clone(),
            NonZeroUsize::new(POOL).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        // The production pool ENABLES the delegate lane: `contract_handling`
        // starts a lane only for an executor whose `delegate_runner()` is
        // `Some`, and every test with the mock runtime opts in by hand, so a
        // pool returning `None` would turn the whole lane off with every other
        // test still green. It must also be the pool's own runner, the one its
        // `execute_delegate_request` uses, so the loop and the lane share one
        // lock.
        {
            use crate::contract::executor::ContractExecutor;
            let runner = pool
                .delegate_runner()
                .expect("the production RuntimePool must provide a delegate runner");
            assert_eq!(
                Arc::as_ptr(&runner) as *const (),
                Arc::as_ptr(&pool.delegate_runner) as *const (),
                "the lane must run on the pool's own delegate runner"
            );
        }
        let op_cache = op_manager
            .summary_cache_handle()
            .expect("RuntimePool::new must install shared_summary_cache on OpManager");
        assert!(
            Arc::ptr_eq(op_cache, &pool.delegate_runner.factory.shared_summary_cache),
            "OpManager must share the pool's exact SharedSummaryCache Arc"
        );
        for slot in &pool.runtimes {
            let executor = slot.as_ref().expect("executor present");
            assert!(Arc::ptr_eq(
                executor.summary_cache_handle(),
                &pool.delegate_runner.factory.shared_summary_cache
            ));
            assert!(Arc::ptr_eq(
                executor.delta_cache_handle(),
                &pool.delegate_runner.factory.shared_delta_cache
            ));
            assert!(
                executor
                    .delegate_notification_tx_handle()
                    .is_some_and(|tx| tx
                        .same_channel(&pool.delegate_runner.factory.delegate_notification_tx)),
                "pool executor lacks the pool's delegate notification sender"
            );
        }
        let replacement = pool
            .create_replacement_executor()
            .await
            .expect("replacement executor");
        assert!(Arc::ptr_eq(
            replacement.summary_cache_handle(),
            &pool.delegate_runner.factory.shared_summary_cache
        ));
        assert!(Arc::ptr_eq(
            replacement.delta_cache_handle(),
            &pool.delegate_runner.factory.shared_delta_cache
        ));
        assert!(
            replacement.delegate_notification_tx_handle().is_some_and(
                |tx| tx.same_channel(&pool.delegate_runner.factory.delegate_notification_tx)
            ),
            "replacement executor lacks the pool's delegate notification sender"
        );

        // `OpManager` must read the stored-state hashes of the store these
        // executors use. With any other store's hashes the pre-queue broadcast
        // filter would never find a match, and nothing else would fail.
        for (i, executor) in pool
            .runtimes
            .iter()
            .flatten()
            .chain(std::iter::once(&replacement))
            .enumerate()
        {
            let key = ContractKey::from_id_and_code(
                ContractInstanceId::new([i as u8 + 1; 32]),
                CodeHash::new([0x99; 32]),
            );
            let state = WrappedState::new(vec![i as u8; 8]);
            let hash = crate::wasm_runtime::state_hash(&state);
            let summary = StateSummary::from(vec![i as u8; 4]);
            super::super::lock_fast_path_cache(executor.summary_cache_handle())
                .put(key, (hash, summary.clone()));
            assert_eq!(
                op_manager.cached_summary_for_state(&key, &state),
                None,
                "the executor has not recorded a stored state yet"
            );
            executor.state_store.cache_state_hash(key, hash);
            assert_eq!(
                op_manager.cached_summary_for_state(&key, &state),
                Some(summary),
                "OpManager does not read executor {i}'s stored-state hashes"
            );
        }
        drop(replacement);

        let summary_budget =
            super::super::lock_fast_path_cache(&pool.delegate_runner.factory.shared_summary_cache)
                .byte_budget();
        let delta_budget =
            super::super::lock_fast_path_cache(&pool.delegate_runner.factory.shared_delta_cache)
                .byte_budget();
        let effective_ram = pool
            .config
            .effective_memory_limit_bytes(super::super::SUMMARY_CACHE_FALLBACK_TOTAL_RAM_BYTES);
        assert_eq!(
            summary_budget,
            super::super::pool_summary_budget_for(effective_ram, POOL)
        );
        assert_eq!(
            delta_budget,
            super::super::pool_delta_budget_for(effective_ram, POOL)
        );
        // The aggregate is exactly POOL per-executor budgets (this POOL is too
        // small for the delta cap to bind), and a single entry is capped at ONE
        // of them.
        let per_exec_summary = super::super::summary_budget_for(effective_ram, POOL);
        let per_exec_delta = super::super::delta_budget_for(effective_ram, POOL);
        assert_eq!(summary_budget, POOL * per_exec_summary);
        assert_eq!(delta_budget, POOL * per_exec_delta);
        assert_eq!(
            super::super::lock_fast_path_cache(&pool.delegate_runner.factory.shared_summary_cache)
                .max_entry_bytes(),
            per_exec_summary
        );
        assert_eq!(
            super::super::lock_fast_path_cache(&pool.delegate_runner.factory.shared_delta_cache)
                .max_entry_bytes(),
            per_exec_delta
        );
        let snap = op_manager
            .ring
            .contract_exec_metrics()
            .fast_path_cache_snapshot();
        assert_eq!(snap.summary.budget_bytes, summary_budget as u64);
        assert_eq!(snap.delta.budget_bytes, delta_budget as u64);
        drop(task_monitor);
    }

    /// End-to-end proof that evicting an advertised contract through the real
    /// `RuntimePool::remove_contract` path retracts the hosting advertisement
    /// and records `GlobalTestMetrics::neighbor_hosting_retractions()` — giving
    /// that (otherwise unread) counter a real reader.
    ///
    /// The path exercised: `RuntimePool::remove_contract` → reclaim on-disk
    /// storage (`ReclaimOutcome::Full`) → `announce_contract_unhosted` →
    /// `NeighborHostingManager::on_contract_unhosted` →
    /// `record_neighbor_hosting_retraction()`.
    ///
    /// Must run on a `current_thread` runtime (the `#[tokio::test]` default):
    /// the retraction counter is a `thread_local!`, and `remove_contract` (with
    /// its synchronous `announce_contract_unhosted` call) is polled on the same
    /// thread the assertion reads from. A `multi_thread` runtime could poll the
    /// future on a worker thread whose thread-local the assertion would not see.
    ///
    /// This CANNOT be exercised via `SimNetwork`: the simulation contract
    /// handlers use the direct inner `Executor` (no `op_manager`, no
    /// retraction); only the real `RuntimePool` used by `NetworkContractHandler`
    /// wires the retraction. So the test builds a real `OpManager` + `RuntimePool`
    /// directly.
    #[tokio::test]
    async fn test_eviction_emits_hosting_retraction() {
        // Reset thread-local counters at the start of the (current_thread) test.
        GlobalTestMetrics::reset();

        // --- Build a real OpManager backed by a temp-dir Config -----------
        // Mirrors the wiring in `node::testing_impl::in_memory::Builder`, minus
        // the node event loop. `id: Some(..)` isolates the on-disk state in a
        // fresh temp dir (cleaned on each run — see `ConfigPathsArgs::default_dirs`).
        let config_args = ConfigArgs {
            id: Some("evict-retraction-step1".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();

        // Keep the receivers / task monitor alive for the whole test (the
        // `_`-prefixed bindings live to end of scope) so the OpManager's
        // channels and background sweeps aren't torn down mid-run.
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();

        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                // Empty no-op event register — the eviction path emits no
                // NetEventLog we need to capture here.
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);

        // --- Build a real RuntimePool over that OpManager -----------------
        let mut pool = RuntimePool::new(
            config.clone(),
            op_manager.clone(),
            NonZeroUsize::new(1).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        // --- Store a contract (state + wasm) on disk through the pool -----
        let (container, key) = make_contract(0x11, 0x22);
        let params = container.params();
        let state = WrappedState::new(b"hosted state payload".to_vec());

        // WASM blob: stored via a pool executor's ContractStore. All executors
        // share the pool's single ReDb handle and on-disk contracts dir, so the
        // executor reclaimed by `remove_contract` sees it.
        pool.runtimes[0]
            .as_mut()
            .expect("pool executor present")
            .runtime
            .contract_store
            .store_contract(container)
            .expect("store contract code");
        // State: stored via the pool's shared StateStore — the very store the
        // checked-out executor reclaims from (clones share the ReDb + caches).
        pool.shared_state_store
            .store(key, state.clone(), params)
            .await
            .expect("store contract state");

        assert_eq!(
            pool.shared_state_store
                .get(&key)
                .await
                .expect("state present before eviction"),
            state,
            "stored state must round-trip before eviction",
        );

        // Register the contract as an advertised host — the retraction (and its
        // counter) only fire when the contract is in `neighbor_hosting.my_contracts`.
        op_manager.neighbor_hosting.on_contract_hosted(&key);
        assert!(
            op_manager.neighbor_hosting.is_hosted_locally(&key),
            "contract advertised as hosted before eviction",
        );

        // The three `remove_contract` guards must NOT bail:
        //   1. is_hosting_contract(key) — false; we never touched the ring hosting cache.
        //   2. contract_in_use(key)     — false; no subscription/downstream interest.
        //   3. state_generation(key)    — pass it as expected_generation so it matches.
        assert!(
            !op_manager.ring.is_hosting_contract(&key),
            "guard precondition: contract must not be in the ring hosting cache",
        );
        assert!(
            !op_manager.ring.contract_in_use(&key),
            "guard precondition: contract must not be in use",
        );
        let expected_generation = op_manager.ring.state_generation(&key);

        // A delegate's PUT that is still being published reads the state from the
        // store, so an earlier eviction must not delete it (#6409).
        let publishing = op_manager.delegate_puts.hold_for_test(
            *key.id(),
            &DelegateKey::new([1; 32], CodeHash::new([1; 32])),
        );
        pool.remove_contract(&key, expected_generation)
            .await
            .expect("skipped");
        assert_eq!(
            pool.shared_state_store.get(&key).await.expect("kept"),
            state,
            "state deleted while a delegate's PUT was being published",
        );
        drop(publishing);

        // --- Evict via the real RuntimePool::remove_contract path ---------
        let before = GlobalTestMetrics::neighbor_hosting_retractions();
        pool.remove_contract(&key, expected_generation)
            .await
            .expect("remove_contract reclaim must succeed");
        let after = GlobalTestMetrics::neighbor_hosting_retractions();

        // (i) On-disk state is gone.
        match pool.shared_state_store.get(&key).await {
            Err(StateStoreError::MissingContract(missing)) => assert_eq!(missing, key),
            other => panic!("expected MissingContract after eviction, got {other:?}"),
        }
        // ...and the advertisement was retracted from the local hosted set.
        assert!(
            !op_manager.neighbor_hosting.is_hosted_locally(&key),
            "eviction must retract the hosting advertisement",
        );

        // (ii) The retraction counter advanced by exactly one — the real reader
        // this test exists to provide.
        assert_eq!(
            after,
            before + 1,
            "eviction of an advertised contract must emit exactly one hosting retraction",
        );

        // Explicitly hold the guards to end of scope.
        drop(task_monitor);
    }

    /// The node's periodic cleanup reaches the pool's contract module cache: a
    /// compiled module unused for `MODULE_MAX_IDLE` is dropped through the hook
    /// `RuntimePool::new` installs in the ring's metrics.
    #[tokio::test(flavor = "multi_thread")]
    async fn periodic_cleanup_drops_idle_modules_from_the_pools_cache() {
        use crate::wasm_runtime::{ContractRuntimeInterface, ContractStoreBridge, MODULE_MAX_IDLE};

        let config_args = ConfigArgs {
            id: Some("pool-idle-module-eviction".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let mut node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        // The pool takes the node's clock, here one the test can advance.
        let clock = crate::util::time_source::SharedMockTimeSource::new();
        node_config.hosting_time_source_override = Some(Arc::new(clock.clone()));
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        let mut pool = RuntimePool::new(
            config,
            op_manager.clone(),
            NonZeroUsize::new(1).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");
        let runtime = &mut pool.runtimes[0].as_mut().expect("executor").runtime;

        // The smallest valid module: it compiles, so it is cached, and then
        // fails for want of exports.
        let wrapped = WrappedContract::new(
            Arc::new(ContractCode::from(b"\0asm\x01\0\0\0".to_vec())),
            Parameters::from(vec![]),
        );
        let key = *wrapped.key();
        runtime
            .store_contract(ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped)))
            .expect("store");
        let run = |runtime: &mut Runtime| {
            drop(runtime.validate_state(
                &key,
                &Parameters::from(vec![]),
                &WrappedState::new(vec![]),
                &Default::default(),
            ));
            runtime.contract_modules_for_tests().lock().unwrap().len()
        };
        assert_eq!(run(runtime), 1, "fixture: the module is cached");

        let metrics = op_manager.ring.module_cache_metrics();
        metrics.evict_idle_modules();
        let len = runtime.contract_modules_for_tests().lock().unwrap().len();
        assert_eq!(len, 1, "a module in use recently stays");

        clock.advance_time(MODULE_MAX_IDLE);
        metrics.evict_idle_modules();
        let len = runtime.contract_modules_for_tests().lock().unwrap().len();
        assert_eq!(len, 0, "an idle module is dropped");
        assert!(runtime.code_blob_stored(key.code_hash()));
        assert_eq!(run(runtime), 1, "the next call loads it again");

        drop(task_monitor);
    }

    /// Pin that `RuntimePool` isolates the contract and delegate engines and
    /// their module caches (#6690):
    /// - contract pool executors use `shared_backend_engine` (`Bounded`),
    /// - `delegate_runner` uses `delegate_backend_engine` (`GuardElided` on
    ///   64-bit hosts with sufficient `RLIMIT_AS`),
    /// - contract pool executors do not share `shared_delegate_modules`, and
    ///   `delegate_runner` does not share `shared_contract_modules`.
    #[tokio::test]
    async fn delegate_runner_uses_separate_delegate_backend_and_isolated_module_caches() {
        let config_args = ConfigArgs {
            id: Some("pool-delegate-backend-isolation".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);
        let pool = RuntimePool::new(
            config,
            op_manager,
            NonZeroUsize::new(2).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        let contract_backend = &pool.delegate_runner.factory.shared_backend_engine;
        let delegate_backend = &pool.delegate_runner.factory.delegate_backend_engine;

        assert_eq!(
            contract_backend.memory_reservation_for_tests(),
            crate::wasm_runtime::engine::MemoryReservation::Bounded
        );
        assert_eq!(
            delegate_backend.memory_reservation_for_tests(),
            crate::wasm_runtime::engine::delegate_memory_reservation()
        );
        if delegate_backend.memory_reservation_for_tests()
            == crate::wasm_runtime::engine::MemoryReservation::GuardElided
        {
            assert!(
                !contract_backend.same_engine_for_tests(delegate_backend),
                "guard-elided delegate backend must be a distinct wasmtime::Engine instance"
            );
            assert_ne!(
                contract_backend.engine_compat_id_for_tests(),
                delegate_backend.engine_compat_id_for_tests(),
                "guard-elided delegate backend must have a distinct compat ID"
            );
        } else {
            assert!(
                contract_backend.same_engine_for_tests(delegate_backend),
                "Bounded fallback must reuse the contract wasmtime::Engine instance"
            );
        }

        for slot in &pool.runtimes {
            let contract_exec = slot.as_ref().expect("contract worker present");
            let exec_backend = contract_exec.runtime.clone_backend_engine();
            assert_eq!(
                exec_backend.memory_reservation_for_tests(),
                contract_backend.memory_reservation_for_tests(),
                "contract worker must run on the Bounded contract backend"
            );
            assert!(
                exec_backend.same_engine_for_tests(contract_backend),
                "contract worker must share the exact contract wasmtime::Engine"
            );
            assert!(
                Arc::ptr_eq(
                    contract_exec.runtime.contract_modules_for_tests(),
                    &pool.delegate_runner.factory.shared_contract_modules
                ),
                "contract worker must share shared_contract_modules"
            );
            assert!(
                !Arc::ptr_eq(
                    contract_exec.runtime.delegate_modules_for_tests(),
                    &pool.delegate_runner.factory.shared_delegate_modules
                ),
                "contract worker must not share shared_delegate_modules with delegate_runner"
            );
        }

        let delegate_exec = pool.delegate_runner.executor.lock().await;
        let del_exec_backend = delegate_exec.runtime.clone_backend_engine();
        assert_eq!(
            del_exec_backend.memory_reservation_for_tests(),
            delegate_backend.memory_reservation_for_tests(),
            "delegate_runner must run on the delegate backend"
        );
        assert!(
            del_exec_backend.same_engine_for_tests(delegate_backend),
            "delegate_runner must share the exact delegate wasmtime::Engine"
        );
        assert!(
            Arc::ptr_eq(
                delegate_exec.runtime.delegate_modules_for_tests(),
                &pool.delegate_runner.factory.shared_delegate_modules
            ),
            "delegate_runner must share shared_delegate_modules"
        );
        assert!(
            !Arc::ptr_eq(
                delegate_exec.runtime.contract_modules_for_tests(),
                &pool.delegate_runner.factory.shared_contract_modules
            ),
            "delegate_runner must not share shared_contract_modules with contract workers"
        );
        drop(delegate_exec);

        // Replacement executors built by the factory after a panic/timeout must
        // preserve the exact same backend-engine and module-cache isolation.
        let replacement_contract = pool
            .delegate_runner
            .factory
            .create()
            .await
            .expect("replacement contract executor");
        let rep_c_backend = replacement_contract.runtime.clone_backend_engine();
        assert_eq!(
            rep_c_backend.memory_reservation_for_tests(),
            contract_backend.memory_reservation_for_tests()
        );
        assert!(rep_c_backend.same_engine_for_tests(contract_backend));
        assert!(Arc::ptr_eq(
            replacement_contract.runtime.contract_modules_for_tests(),
            &pool.delegate_runner.factory.shared_contract_modules
        ));
        assert!(!Arc::ptr_eq(
            replacement_contract.runtime.delegate_modules_for_tests(),
            &pool.delegate_runner.factory.shared_delegate_modules
        ));

        let replacement_delegate = pool
            .delegate_runner
            .factory
            .create_delegate_executor()
            .await
            .expect("replacement delegate executor");
        let rep_d_backend = replacement_delegate.runtime.clone_backend_engine();
        assert_eq!(
            rep_d_backend.memory_reservation_for_tests(),
            delegate_backend.memory_reservation_for_tests()
        );
        assert!(rep_d_backend.same_engine_for_tests(delegate_backend));
        assert!(Arc::ptr_eq(
            replacement_delegate.runtime.delegate_modules_for_tests(),
            &pool.delegate_runner.factory.shared_delegate_modules
        ));
        assert!(!Arc::ptr_eq(
            replacement_delegate.runtime.contract_modules_for_tests(),
            &pool.delegate_runner.factory.shared_contract_modules
        ));
        drop(replacement_contract);
        drop(replacement_delegate);
        drop(task_monitor);
    }

    /// Production runs `RuntimePool::register_contract_notifier`, not the
    /// standalone `Executor::bridged_register_contract_notifier`. Verify the
    /// pool enforces the 4096 hosted per-contract cap, the 256 hosted per-user
    /// cap, the 256 non-hosted cap, returns the real `ContractKey` on every
    /// refusal, and preserves `user` on channel refresh.
    #[cfg(feature = "wasmtime-backend")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial(subscriber_logs)]
    async fn runtime_pool_enforces_hosted_and_per_user_subscriber_caps() {
        use crate::contract::executor::{
            ContractExecutor, MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT, MAX_SUBSCRIBERS_PER_CONTRACT,
            SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE,
        };
        use crate::wasm_runtime::UserSecretContext;
        use freenet_stdlib::client_api::{ContractError as StdContractError, RequestError};
        use freenet_stdlib::prelude::CodeHash;

        let assert_real_key = |err: &RequestError, expected: ContractKey, label: &str| {
            #[allow(clippy::wildcard_enum_match_arm)]
            match err {
                RequestError::ContractError(StdContractError::Subscribe {
                    key: err_key, ..
                }) => {
                    assert_eq!(*err_key, expected, "{label}: must carry real ContractKey");
                    assert_ne!(
                        err_key.code_hash(),
                        &CodeHash::new([0u8; 32]),
                        "{label}: must not carry synthetic zero code_hash"
                    );
                }
                other => panic!("{label}: expected Subscribe error, got: {other:?}"),
            }
        };

        let config_args = ConfigArgs {
            id: Some("pool-hosted-sub-caps".to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        let mut pool = RuntimePool::new(
            config,
            op_manager,
            NonZeroUsize::new(1).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");

        // Store a real contract in the pool's contract store so `lookup_key`
        // resolves the real ContractKey (non-zero code hash) on cap errors.
        let (container, key) = make_contract(0x5A, 0xA5);
        pool.runtimes[0]
            .as_mut()
            .expect("pool executor present")
            .runtime
            .contract_store
            .store_contract(container)
            .expect("store contract code");
        let instance_id = *key.id();

        let users_needed = MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT / MAX_SUBSCRIBERS_PER_CONTRACT;
        let user_id = |n: usize| {
            *UserSecretContext::from_token(format!("pool-hosted-user-{n}").as_bytes()).user_id()
        };

        let mut receivers = Vec::with_capacity(MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT);
        let mut first_user_client = None;

        // Fill user 0 to 256.
        let u0 = user_id(0);
        for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
            let cli = ClientId::next();
            if first_user_client.is_none() {
                first_user_client = Some(cli);
            }
            let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
            pool.register_contract_notifier(instance_id, cli, tx, None, Some(u0))
                .expect("pool registration within user cap");
            receivers.push(rx);
        }

        // 257th for user 0 fails at per-user cap with real ContractKey.
        let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        let err = pool
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, Some(u0))
            .expect_err("pool must reject 257th subscription for same hosted user");
        assert!(
            err.to_string().contains(&format!(
                "per-user subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
            )),
            "expected per-user cap message, got: {err}"
        );
        assert_real_key(&err, key, "per-user cap");

        // Non-vacuous ownership preservation check below the 4096 cap:
        // refresh u0's client while passing a different user; if ownership were
        // overwritten, u0 would drop to 255 and a new u0 registration would pass.
        let (tx_mid_refresh, rx_mid_refresh) =
            tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        pool.register_contract_notifier(
            instance_id,
            first_user_client.unwrap(),
            tx_mid_refresh,
            None,
            Some(user_id(users_needed + 99)),
        )
        .expect("pool channel refresh must succeed at per-user cap");
        receivers.push(rx_mid_refresh);
        let (tx_probe, _rx_probe) =
            tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        let err = pool
            .register_contract_notifier(instance_id, ClientId::next(), tx_probe, None, Some(u0))
            .expect_err("u0 must remain at per-user cap after channel refresh with other user");
        assert!(
            err.to_string().contains(&format!(
                "per-user subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
            )),
            "expected per-user cap after refresh, got: {err}"
        );

        // Tokenless (`None`) registration fails at 256 with real ContractKey.
        let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        let err = pool
            .register_contract_notifier(instance_id, ClientId::next(), tx, None, None)
            .expect_err("pool must reject tokenless registration at 256");
        assert!(
            err.to_string().contains(&format!(
                "subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
            )),
            "expected non-hosted 256 cap message, got: {err}"
        );
        assert_real_key(&err, key, "non-hosted 256 cap");

        // Fill remaining users 1..users_needed up to 4096 total.
        let mut u1_client = None;
        for u in 1..users_needed {
            let uid = user_id(u);
            for _ in 0..MAX_SUBSCRIBERS_PER_CONTRACT {
                let cli = ClientId::next();
                if u == 1 && u1_client.is_none() {
                    u1_client = Some(cli);
                }
                let (tx, rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
                pool.register_contract_notifier(instance_id, cli, tx, None, Some(uid))
                    .expect("pool registration within hosted 4096 cap");
                receivers.push(rx);
            }
        }

        // 4097th registration (new user) fails at 4096 with real ContractKey.
        let (tx, _rx) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        let err = pool
            .register_contract_notifier(
                instance_id,
                ClientId::next(),
                tx,
                None,
                Some(user_id(users_needed)),
            )
            .expect_err("pool must reject 4097th hosted subscription");
        assert!(
            err.to_string().contains(&format!(
                "subscriber limit ({MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT})"
            )),
            "expected hosted 4096 cap message, got: {err}"
        );
        assert_real_key(&err, key, "hosted 4096 cap");

        // Channel refresh for an existing client still succeeds at 4096 and
        // preserves original user ownership (verified by freeing a slot from u1
        // so total is 4095 < 4096, then confirming u0 is STILL capped at 256).
        let (tx_refresh, rx_refresh) =
            tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        pool.register_contract_notifier(
            instance_id,
            first_user_client.unwrap(),
            tx_refresh,
            None,
            Some(user_id(users_needed + 1)),
        )
        .expect("pool channel refresh must succeed at 4096");
        receivers.push(rx_refresh);

        assert!(pool.remove_client_subscription(instance_id, u1_client.unwrap()));
        let (tx_u0_still_capped, _rx) =
            tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        let err = pool
            .register_contract_notifier(
                instance_id,
                ClientId::next(),
                tx_u0_still_capped,
                None,
                Some(u0),
            )
            .expect_err("u0 must still be at 256 after refresh at 4096 and removing u1's slot");
        assert!(
            err.to_string().contains(&format!(
                "per-user subscriber limit ({MAX_SUBSCRIBERS_PER_CONTRACT})"
            )),
            "expected per-user cap for u0 after u1 removal, got: {err}"
        );

        // Removing u0's own refreshed client frees a slot for u0.
        assert!(pool.remove_client_subscription(instance_id, first_user_client.unwrap()));
        let (tx_readd, rx_readd) = tokio::sync::mpsc::channel(SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE);
        pool.register_contract_notifier(instance_id, ClientId::next(), tx_readd, None, Some(u0))
            .expect("u0 must be able to re-subscribe after removing its slot");
        receivers.push(rx_readd);

        drop(task_monitor);
    }

    /// A real two-executor pool whose node-event notifications the test reads.
    /// Hold the last field for the test's lifetime: dropping it closes channels
    /// the node writes to.
    async fn pool_with_notifications(
        id: &str,
    ) -> (
        RuntimePool,
        Arc<OpManager>,
        crate::node::EventLoopNotificationsReceiver,
        Box<dyn std::any::Any>,
    ) {
        let config_args = ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, ch_channel, wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        let pool = RuntimePool::new(
            config,
            op_manager.clone(),
            NonZeroUsize::new(2).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool");
        (
            pool,
            op_manager,
            notification_rx,
            Box::new((ch_channel, wait_for_event, result_router_rx, task_monitor)),
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runtime_pool_forwards_upsert_broadcast_policy() {
        use crate::contract::executor::{ContractExecutor, UpsertBroadcastPolicy};
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use either::Either;

        let (mut pool, op_manager, mut notification_rx, _keep_alive) =
            pool_with_notifications("pool-upsert-broadcast-policy").await;

        let load_with_param = |tag: u8| async move {
            tokio::task::spawn_blocking(move || {
                crate::test_utils::load_contract(
                    "test-contract-update-validates-off",
                    Parameters::from(vec![tag]),
                )
            })
            .await
            .expect("join contract load")
            .expect("load fixture contract")
        };

        let c_direct_suppress = load_with_param(1).await;
        let k_direct_suppress = c_direct_suppress.key();
        let c_direct_always = load_with_param(2).await;
        let k_direct_always = c_direct_always.key();
        let c_defer_suppress = load_with_param(3).await;
        let k_defer_suppress = c_defer_suppress.key();
        let c_defer_always = load_with_param(4).await;
        let k_defer_always = c_defer_always.key();

        let count_broadcasts = |rx: &mut crate::node::EventLoopNotificationsReceiver,
                                target: ContractKey| {
            let mut n = 0usize;
            while let Ok(ev) = rx.notifications_receiver.try_recv() {
                if let Either::Right(crate::message::NodeEvent::BroadcastStateChange {
                    key, ..
                }) = ev
                {
                    if key == target {
                        n += 1;
                    }
                }
            }
            n
        };

        // 1. Direct upsert_contract_state_with_policy(SuppressFreshInstall)
        pool.upsert_contract_state_with_policy(
            k_direct_suppress,
            Either::Left(WrappedState::new(vec![1u8; 4])),
            RelatedContracts::default(),
            Some(c_direct_suppress),
            UpsertBroadcastPolicy::SuppressFreshInstall,
        )
        .await
        .expect("direct suppress upsert");
        assert_eq!(count_broadcasts(&mut notification_rx, k_direct_suppress), 0);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(k_direct_suppress.id())
                .get(Ev::SuppressedFreshInstallBroadcast),
            1
        );

        // 2. Direct upsert_contract_state_with_policy(Always)
        pool.upsert_contract_state_with_policy(
            k_direct_always,
            Either::Left(WrappedState::new(vec![2u8; 4])),
            RelatedContracts::default(),
            Some(c_direct_always),
            UpsertBroadcastPolicy::Always,
        )
        .await
        .expect("direct always upsert");
        assert_eq!(count_broadcasts(&mut notification_rx, k_direct_always), 1);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(k_direct_always.id())
                .get(Ev::SuppressedFreshInstallBroadcast),
            0
        );

        // 3. Deferrable upsert_contract_state_deferrable_with_policy(SuppressFreshInstall)
        pool.upsert_contract_state_deferrable_with_policy(
            k_defer_suppress,
            Either::Left(WrappedState::new(vec![3u8; 4])),
            RelatedContracts::default(),
            Some(c_defer_suppress),
            UpsertBroadcastPolicy::SuppressFreshInstall,
        )
        .await
        .expect("deferrable suppress upsert");
        assert_eq!(count_broadcasts(&mut notification_rx, k_defer_suppress), 0);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(k_defer_suppress.id())
                .get(Ev::SuppressedFreshInstallBroadcast),
            1
        );

        // 4. Deferrable upsert_contract_state_deferrable_with_policy(Always)
        pool.upsert_contract_state_deferrable_with_policy(
            k_defer_always,
            Either::Left(WrappedState::new(vec![4u8; 4])),
            RelatedContracts::default(),
            Some(c_defer_always),
            UpsertBroadcastPolicy::Always,
        )
        .await
        .expect("deferrable always upsert");
        assert_eq!(count_broadcasts(&mut notification_rx, k_defer_always), 1);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(k_defer_always.id())
                .get(Ev::SuppressedFreshInstallBroadcast),
            0
        );
    }

    /// #1745: a commit that will be fanned out leaves the new state's summary in
    /// the shared cache, computed once, so no broadcast leg asks for it. With no
    /// neighbour hosting the contract, or when this node neither hosts nor uses
    /// it, no leg would send and there is no WASM call.
    ///
    /// FALSIFY: drop the `warm_summary_for_fan_out` call, or either condition of
    /// its early return.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_fanned_out_commit_caches_its_summary_once() {
        use crate::contract::executor::ContractExecutor;
        use either::Either;

        let (mut pool, op_manager, _notification_rx, _keep_alive) =
            pool_with_notifications("pool-1745-warm-summary").await;
        let load = |tag: u8| async move {
            tokio::task::spawn_blocking(move || {
                crate::test_utils::load_contract(
                    "test-contract-update-validates-off",
                    Parameters::from(vec![tag]),
                )
            })
            .await
            .expect("join contract load")
            .expect("load fixture contract")
        };
        let announce = |key: &ContractKey| {
            op_manager.neighbor_hosting.handle_message(
                &crate::transport::TransportPublicKey::from_bytes([7u8; 32]),
                crate::message::NeighborHostingMessage::HostingAnnounce {
                    added: vec![*key.id()],
                    removed: vec![],
                    is_response: true,
                },
            )
        };
        let wasm_calls = || {
            op_manager
                .ring
                .contract_exec_metrics()
                .snapshot()
                .summarize_wasm_calls
        };

        // A neighbour hosts it, but this node neither hosts nor uses it.
        let contract = load(46).await;
        announce(&contract.key());
        pool.upsert_contract_state(
            contract.key(),
            Either::Left(WrappedState::new(vec![1u8; 4])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("install");
        assert_eq!(wasm_calls(), 0);

        let contract = load(45).await;
        let key = contract.key();
        let _ = op_manager.ring.host_contract(
            key,
            4,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );

        // No neighbour hosts it.
        pool.upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![1u8; 4])),
            RelatedContracts::default(),
            Some(contract),
        )
        .await
        .expect("install");
        assert_eq!(wasm_calls(), 0);
        assert_eq!(op_manager.cached_stored_summary(&key), None);

        announce(&key);
        for (commits, tag) in [(1, 2u8), (2, 3u8)] {
            let state = WrappedState::new(vec![tag; 4]);
            pool.upsert_contract_state(
                key,
                Either::Left(state.clone()),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("update");
            let expected = StateSummary::from(blake3::hash(state.as_ref()).as_bytes().to_vec());
            assert_eq!(
                op_manager.cached_stored_summary(&key),
                Some((crate::wasm_runtime::state_hash(&state), expected.clone())),
                "the legs must find the summary of the state just committed"
            );
            assert_eq!(
                pool.summarize_contract_state(key).await.expect("summary"),
                expected
            );
            assert_eq!(wasm_calls(), commits, "one summary per committed state");
        }
    }

    /// A real pool of `size` executors for the export admission tests.
    #[cfg(feature = "wasmtime-backend")]
    async fn export_test_pool(id: &str, size: usize) -> RuntimePool {
        let config_args = ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let config = node_config.config.clone();
        let (_notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(100);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = Arc::new(
            OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        RuntimePool::new(
            config,
            op_manager,
            NonZeroUsize::new(size).expect("nonzero pool size"),
        )
        .await
        .expect("build RuntimePool")
    }

    /// Ask the pool to admit one export; `None` means `Busy`.
    #[cfg(feature = "wasmtime-backend")]
    fn admit_export(pool: &mut RuntimePool) -> Option<Box<ExportJob>> {
        let user = UserSecretContext::from_token(b"export-admission-token");
        match pool.try_begin_export(&user, b"export-admission-token") {
            ExportAdmission::Admitted(job) => Some(job),
            ExportAdmission::Busy => None,
            ExportAdmission::Unsupported => panic!("a RuntimePool supports export"),
        }
    }

    /// After an executor could not be replaced the pool is one smaller, and
    /// exports must still leave one for the contract loop.
    ///
    /// FALSIFY: drop the `available_permits() < 2` check in
    /// `try_begin_export`; the second export is admitted and none is left.
    #[cfg(feature = "wasmtime-backend")]
    #[tokio::test]
    async fn exports_leave_one_executor_after_the_pool_shrinks() {
        use futures::FutureExt;

        let mut pool = export_test_pool("pool-export-shrunk", 3).await;

        // At full size two exports run at once, and a third is refused.
        let first = admit_export(&mut pool).expect("first export");
        let second = admit_export(&mut pool).expect("second export");
        assert!(admit_export(&mut pool).is_none(), "the cap is two");
        for job in [first, second] {
            let done = job.run().await;
            let _result = pool.finish_export(done).await;
        }
        assert_eq!(pool.available.available_permits(), 3);

        // Lose one executor for good: a file where the secrets directory was
        // makes every replacement fail to build.
        let secrets_dir = pool.config.secrets_dir();
        if secrets_dir.exists() {
            std::fs::remove_dir_all(&secrets_dir).expect("remove the secrets dir");
        }
        std::fs::write(&secrets_dir, b"not a directory").expect("block the secrets dir");
        assert!(
            pool.create_replacement_executor().await.is_err(),
            "a replacement must fail to build, or this measures nothing"
        );
        drop(admit_export(&mut pool).expect("the export that is lost"));
        assert!(
            pool.finish_export(ExportDone::lost_to_drop())
                .await
                .is_err()
        );
        assert_eq!(pool.available.available_permits(), 2);

        let _running = admit_export(&mut pool).expect("one export still fits");
        assert!(
            admit_export(&mut pool).is_none(),
            "an export must not take the last executor"
        );
        assert!(
            pool.pop_executor().now_or_never().is_some(),
            "the contract loop must still get an executor"
        );
    }

    /// The same on the smallest pool that can export: one executor stays with
    /// the contract loop, and the next export is admitted after `finish_export`.
    ///
    /// FALSIFY: as for `exports_leave_one_executor_after_the_pool_shrinks`.
    #[cfg(feature = "wasmtime-backend")]
    #[tokio::test]
    async fn exports_leave_one_executor_on_a_two_executor_pool() {
        use futures::FutureExt;

        let mut pool = export_test_pool("pool-export-two", 2).await;

        let done = admit_export(&mut pool).expect("first export").run().await;
        assert!(done.executor.is_some(), "the export must have completed");
        assert_eq!(
            pool.export_semaphore.available_permits(),
            1,
            "the export cap must not be what refuses the next one"
        );
        assert!(
            admit_export(&mut pool).is_none(),
            "an export must not take the last executor"
        );
        let executor = pool
            .pop_executor()
            .now_or_never()
            .expect("the contract loop must still get an executor");
        pool.return_executor(executor);

        // The refusal was temporary: returned, the next export is admitted.
        let _result = pool.finish_export(done).await;
        assert!(admit_export(&mut pool).is_some());
    }
}
