//! Tests for the cheap state-change-detector that backs the read-only
//! `summarize_contract_state` / `get_contract_state_delta` caches.
//!
//! The optimization replaces the per-call full-state load + `DefaultHasher`
//! pass (used only to build the summary/delta cache key) with a cheap
//! per-contract change-detector kept in `StateStore`. The detector is
//! invalidated by every state write and repopulated from a freshly-loaded
//! state, so an unchanged contract summarizes/deltas without reloading or
//! rehashing the state, or re-running WASM — while a changed contract is always
//! recomputed.
//!
//! The stake is divergence: a stale summary OR delta served against changed
//! state would hand a peer the wrong bytes. The correctness tests below assert
//! freshness after an update and would FAIL if the detector missed a write.

use std::sync::Arc;

use either::Either;
use freenet_stdlib::prelude::*;

use crate::config::ConfigArgs;
use crate::contract::executor::mock_wasm_runtime::MockWasmRuntime;
use crate::contract::executor::{ContractExecutor, Executor, OperationMode};
use crate::node::OpManager;
use crate::ring::AccessType;
use crate::wasm_runtime::MockStateStorage;

use super::super::mock_runtime::test::create_test_contract as test_contract;

async fn cached_executor(storage: MockStateStorage) -> Executor<MockWasmRuntime, MockStateStorage> {
    Executor::new_mock_wasm("summarize_delta_cache", storage, None, None)
        .await
        .expect("create cached MockWasmRuntime executor")
}

// =========================================================================
// CORRECTNESS (the guard against divergence)
// =========================================================================

/// PUT a contract, summarize, UPDATE it, summarize again → the second summarize
/// MUST reflect the updated state, never the stale cached summary. This fails if
/// the detector misses the write (e.g. if a write path stopped invalidating it).
#[tokio::test(flavor = "current_thread")]
async fn summarize_is_fresh_after_update_not_stale_cache() {
    let storage = MockStateStorage::new();
    let mut exec = cached_executor(storage).await;

    let contract = test_contract(b"summarize_fresh_after_update");
    let key = contract.key();
    let state_a = WrappedState::new(vec![1, 2, 3]);
    let state_b = WrappedState::new(vec![9, 8, 7, 6]);

    // Initial PUT of state A.
    exec.upsert_contract_state(
        key,
        Either::Left(state_a.clone()),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT A");

    let summary_a = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize A");
    assert_eq!(
        summary_a.as_ref(),
        blake3::hash(state_a.as_ref()).as_bytes(),
        "summary of A must be blake3(A)"
    );

    // Repeat on unchanged state: still A (exercises the fast path).
    let summary_a2 = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize A again");
    assert_eq!(summary_a2.as_ref(), summary_a.as_ref());

    // UPDATE to state B.
    exec.upsert_contract_state(
        key,
        Either::Left(state_b.clone()),
        RelatedContracts::default(),
        None,
    )
    .await
    .expect("UPDATE B");

    // Summarize again: MUST be fresh (B), not the stale cached A.
    let summary_b = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize B");
    assert_eq!(
        summary_b.as_ref(),
        blake3::hash(state_b.as_ref()).as_bytes(),
        "summary must reflect updated state B, not stale cached A"
    );
    assert_ne!(
        summary_b.as_ref(),
        summary_a.as_ref(),
        "summary must change after the state changed"
    );
}

/// The delta sibling of the test above: a delta computed against a fixed peer
/// summary MUST be recomputed after the state changes, never served stale.
/// `MockWasmRuntime::get_state_delta` returns the full state as the delta, so a
/// fresh delta equals the new state bytes and a stale one would equal the old.
#[tokio::test(flavor = "current_thread")]
async fn delta_is_fresh_after_update_not_stale_cache() {
    let storage = MockStateStorage::new();
    let mut exec = cached_executor(storage).await;

    let contract = test_contract(b"delta_fresh_after_update");
    let key = contract.key();
    let state_a = WrappedState::new(vec![1, 2, 3]);
    let state_b = WrappedState::new(vec![9, 8, 7, 6]);
    // A fixed peer summary: the same value is used before and after the update so
    // ONLY the state component of the delta cache key changes.
    let peer_summary = StateSummary::from(vec![42u8; 4]);

    exec.upsert_contract_state(
        key,
        Either::Left(state_a.clone()),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT A");

    let delta_a = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta A");
    assert_eq!(
        delta_a.as_ref(),
        state_a.as_ref(),
        "mock delta is the full state A"
    );

    // Repeat on unchanged state + same peer summary: cached, identical delta.
    let delta_a2 = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta A again");
    assert_eq!(delta_a2.as_ref(), delta_a.as_ref());

    // UPDATE to state B.
    exec.upsert_contract_state(
        key,
        Either::Left(state_b.clone()),
        RelatedContracts::default(),
        None,
    )
    .await
    .expect("UPDATE B");

    // Delta against the SAME peer summary: MUST be fresh (B), not stale (A).
    let delta_b = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta B");
    assert_eq!(
        delta_b.as_ref(),
        state_b.as_ref(),
        "delta must reflect updated state B, not stale cached A"
    );
    assert_ne!(
        delta_b.as_ref(),
        delta_a.as_ref(),
        "delta must change after the state changed"
    );
}

// =========================================================================
// OPTIMIZATION (the fast path skips the state load + rehash + WASM)
// =========================================================================

/// On an UNCHANGED contract, repeated summarize must NOT reload the state from
/// storage (and therefore must not re-hash it or re-run WASM). Uses an uncached
/// `StateStore` so every load is observable via `MockStateStorage::get_count`.
#[tokio::test(flavor = "current_thread")]
async fn summarize_unchanged_skips_state_load() {
    let storage = MockStateStorage::new();
    let mut exec = Executor::new_mock_wasm_uncached("summarize_opt", storage.clone())
        .await
        .expect("create uncached executor");

    let contract = test_contract(b"summarize_opt");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3, 4, 5]);

    exec.upsert_contract_state(
        key,
        Either::Left(state.clone()),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");

    // First summarize: cold detector → slow path, loads the state.
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize 1");
    let gets_after_first = storage.get_count();
    assert!(
        gets_after_first >= 1,
        "the cold first summarize must load the state at least once"
    );

    // Second + third summarize on unchanged state: fast path, NO extra loads.
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize 2");
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize 3");
    assert_eq!(
        storage.get_count(),
        gets_after_first,
        "repeated unchanged summarize must not reload the state (fast path)"
    );

    // After an UPDATE the detector is invalidated → the next summarize reloads.
    let new_state = WrappedState::new(vec![6, 7, 8, 9, 10, 11]);
    exec.upsert_contract_state(
        key,
        Either::Left(new_state.clone()),
        RelatedContracts::default(),
        None,
    )
    .await
    .expect("UPDATE");
    let gets_before_post_update = storage.get_count();
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize after update");
    assert!(
        storage.get_count() > gets_before_post_update,
        "summarize after an update must reload the changed state"
    );
}

/// Delta sibling: repeated delta on an UNCHANGED contract against the same peer
/// summary must NOT reload the state.
#[tokio::test(flavor = "current_thread")]
async fn delta_unchanged_skips_state_load() {
    let storage = MockStateStorage::new();
    let mut exec = Executor::new_mock_wasm_uncached("delta_opt", storage.clone())
        .await
        .expect("create uncached executor");

    let contract = test_contract(b"delta_opt");
    let key = contract.key();
    let state = WrappedState::new(vec![5, 4, 3, 2, 1]);
    let peer_summary = StateSummary::from(vec![7u8; 3]);

    exec.upsert_contract_state(
        key,
        Either::Left(state.clone()),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");

    let _ = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta 1");
    let gets_after_first = storage.get_count();
    assert!(
        gets_after_first >= 1,
        "cold first delta must load the state"
    );

    let _ = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta 2");
    let _ = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta 3");
    assert_eq!(
        storage.get_count(),
        gets_after_first,
        "repeated unchanged delta must not reload the state (fast path)"
    );

    // After an UPDATE the detector is invalidated → the next delta against the
    // SAME peer summary must reload the changed state (symmetry with
    // `summarize_unchanged_skips_state_load`).
    let new_state = WrappedState::new(vec![9, 8, 7, 6, 5, 4]);
    exec.upsert_contract_state(
        key,
        Either::Left(new_state.clone()),
        RelatedContracts::default(),
        None,
    )
    .await
    .expect("UPDATE");
    let gets_before_post_update = storage.get_count();
    let _ = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta after update");
    assert!(
        storage.get_count() > gets_before_post_update,
        "delta after an update must reload the changed state"
    );
}

// =========================================================================
// EDGE CASES
// =========================================================================

/// State-absent: summarizing a contract with no stored state must error (the
/// #4610 state-presence behavior), never fast-path a phantom summary.
#[tokio::test(flavor = "current_thread")]
async fn summarize_absent_contract_errors() {
    let storage = MockStateStorage::new();
    let mut exec = cached_executor(storage).await;
    let contract = test_contract(b"summarize_absent");
    let key = contract.key();

    let result = exec.summarize_contract_state(key).await;
    assert!(
        result.is_err(),
        "summarize of an absent contract must error, not return a phantom summary"
    );
}

/// Cold caches (simulating a restart or a detector/LRU eviction): a second
/// executor that shares the backing storage but has cold detector + summary
/// caches must recompute the correct summary from the on-disk state, not error
/// or return a phantom.
#[tokio::test(flavor = "current_thread")]
async fn summarize_with_cold_caches_recomputes_correctly() {
    let storage = MockStateStorage::new();
    let contract = test_contract(b"summarize_restart");
    let key = contract.key();
    let state = WrappedState::new(vec![3, 1, 4, 1, 5]);

    // Executor 1 PUTs and summarizes (warming its caches and the backing store).
    let mut e1 = cached_executor(storage.clone()).await;
    e1.upsert_contract_state(
        key,
        Either::Left(state.clone()),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");
    let s1 = e1
        .summarize_contract_state(key)
        .await
        .expect("summarize e1");
    assert_eq!(s1.as_ref(), blake3::hash(state.as_ref()).as_bytes());

    // Executor 2 shares the backing storage but its detector + summary caches are
    // cold (the StateStore detector is per-StateStore-instance). It must still
    // recompute the correct summary from disk.
    let mut e2 = cached_executor(storage.clone()).await;
    let s2 = e2
        .summarize_contract_state(key)
        .await
        .expect("summarize e2");
    assert_eq!(
        s2.as_ref(),
        blake3::hash(state.as_ref()).as_bytes(),
        "cold-cache executor must recompute the correct summary from disk"
    );
}

// =========================================================================
// CACHE SIZING (coverage is driven by the live hosted COUNT, not a fixed cap)
// =========================================================================

/// Build a real `OpManager` backed by a temp-dir `Config` so
/// `Ring::hosting_contracts_count()` reflects contracts hosted via
/// `op_manager.ring.host_contract(..)`. Mirrors
/// `disk_budget_gate_tests::build_op_manager`; the returned guard bundle keeps the
/// channel receivers + task monitor alive for the whole test (dropping them
/// mid-run would tear down the OpManager's channels).
async fn build_op_manager(id: &str) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
    let config_args = ConfigArgs {
        id: Some(id.to_string()),
        mode: Some(OperationMode::Local),
        ..Default::default()
    };
    let node_config =
        crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
            .await
            .expect("build NodeConfig");

    let (notification_rx, notification_tx) = crate::node::event_loop_notification_channel();
    let (ops_ch_channel, ch_channel, wait_for_event) = crate::contract::contract_handler_channel();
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
    op_manager.ring.attach_op_manager(&op_manager);

    let guards: Box<dyn std::any::Any> = Box::new((
        notification_rx,
        ch_channel,
        wait_for_event,
        result_router_rx,
        task_monitor,
    ));
    (op_manager, guards)
}

/// The summary cache's COUNT target must cover the node's live hosted-contract
/// count, not sit at a fixed capacity. This proves it by count, not by a magic
/// threshold: for several hosted-set sizes (including well past the historical
/// 1024 cap), summarizing the whole hosted set twice must reload state ZERO times
/// on the second pass — which only holds if the cache grew to cover every hosted
/// contract. Under the old fixed 1024-entry cap the 3000/5000 cases would evict
/// the earliest keys and reload (and thus recompile a cold module) on pass 2:
/// exactly the interest-heartbeat thrash this fix removes. The small (5-byte)
/// states here keep total bytes far below the summary cache's byte budget, so the
/// COUNT target binds (coverage), not the byte backstop. Uses an uncached
/// `StateStore` so every reload is observable via `MockStateStorage::get_count`.
#[tokio::test(flavor = "current_thread")]
async fn summary_cache_covers_live_hosted_count_not_fixed_cap() {
    for n in [1024usize, 3000, 5000] {
        let storage = MockStateStorage::new();
        let (op_manager, _guards) = build_op_manager(&format!("cache_cover_{n}")).await;
        let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
            "cache_cover",
            storage.clone(),
            op_manager.clone(),
        )
        .await
        .expect("create uncached executor with op_manager");

        // Store N distinct contracts+states and host each one, driving
        // `hosting_contracts_count()` to exactly N.
        let mut keys = Vec::with_capacity(n);
        for i in 0..n {
            let contract = test_contract(format!("cache_cover_{n}_{i}").as_bytes());
            let key = contract.key();
            let state = WrappedState::new(vec![(i & 0xff) as u8, (i >> 8) as u8, 1, 2, 3]);
            exec.upsert_contract_state(
                key,
                Either::Left(state.clone()),
                RelatedContracts::default(),
                Some(contract.clone()),
            )
            .await
            .expect("PUT");
            op_manager.ring.host_contract(
                key,
                state.as_ref().len() as u64,
                AccessType::Get,
                crate::ring::HostingCause::Other,
            );
            keys.push(key);
        }
        assert_eq!(
            op_manager.ring.hosting_contracts_count(),
            n,
            "all {n} contracts must be hosted (this count is what drives cache sizing)"
        );

        // Pass 1: cold summarize of every hosted contract. The first call resizes
        // the cache to cover the live hosted count; all N summaries then fill it.
        for key in &keys {
            let _ = exec
                .summarize_contract_state(*key)
                .await
                .expect("summarize pass 1");
        }
        let gets_after_pass1 = storage.get_count();

        // Pass 2: summarize every hosted contract again, all unchanged. If the
        // cache covers the whole hosted set, every summary hits the fast path and
        // reloads NOTHING. A fixed cap < N would have evicted the earliest keys,
        // forcing reloads here (get_count would climb).
        for key in &keys {
            let _ = exec
                .summarize_contract_state(*key)
                .await
                .expect("summarize pass 2");
        }
        assert_eq!(
            storage.get_count(),
            gets_after_pass1,
            "pass 2 reloaded state for hosted_count={n}: the summary cache must be sized \
             to the live hosted count so no cold-module recompute happens on the interest \
             heartbeat (a fixed cap < N evicts and reloads)"
        );
    }
}

// =========================================================================
// PRODUCTION OBSERVABILITY (the cache-hit / WASM-miss split)
// =========================================================================
//
// The tests above prove the cache WORKS, using `MockStateStorage::get_count`
// as an indirect proxy: no state reload, therefore no WASM call. That proxy is
// unavailable in production and, more importantly, cannot separate the two
// no-WASM outcomes — a reload HIT does load the state and would score as a
// "miss" under it.
//
// `ContractExecMetrics` records each outcome at its own decision point, so the
// tests below assert what an operator actually reads. They are the oracle the
// suite lacked: a mutation that miscounts a cache hit as a WASM call (or the
// reverse) passes every `get_count` assertion above and fails here.

/// Snapshot the executor's per-node contract-exec counters.
fn exec_counts(
    op_manager: &Arc<OpManager>,
) -> crate::ring::contract_exec_metrics::ContractExecSnapshot {
    op_manager.ring.contract_exec_metrics().snapshot()
}

/// A repeated summarize of UNCHANGED state must be counted as a fast cache hit,
/// and must NOT be counted as a WASM invocation.
///
/// This is the distinction the production signal could not make: the
/// handler-entry span at `contract.rs`'s `info_span!("summarize_contract_state")`
/// fires once per call regardless of which arm runs, which is why every rate
/// quoted across the #4473 / #4610 / #5040 / #5238 storm investigations was
/// undifferentiated. Deltas are measured around each call so the PUT's own
/// uncached WASM work cannot mask a miscount.
#[tokio::test(flavor = "current_thread")]
async fn repeated_summarize_counts_a_fast_hit_and_no_wasm_call() {
    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("exec_counts_summarize").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "exec_counts_summarize",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create uncached executor with op_manager");

    let contract = test_contract(b"exec_counts_summarize");
    let key = contract.key();
    let state = WrappedState::new(vec![1, 2, 3, 4, 5]);
    exec.upsert_contract_state(
        key,
        Either::Left(state.clone()),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");

    // Cold: no cached summary for this contract, so the WASM must run.
    let before = exec_counts(&op_manager);
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize 1");
    let after_cold = exec_counts(&op_manager);
    assert_eq!(
        after_cold.summarize_wasm_calls - before.summarize_wasm_calls,
        1,
        "the cold summarize must be counted as one WASM invocation"
    );
    assert_eq!(
        after_cold.summarize_fast_hits, before.summarize_fast_hits,
        "a cold summarize is not a cache hit"
    );

    // Warm, unchanged state: fast path, no WASM.
    for _ in 0..3 {
        let _ = exec
            .summarize_contract_state(key)
            .await
            .expect("warm summarize");
    }
    let after_warm = exec_counts(&op_manager);
    assert_eq!(
        after_warm.summarize_fast_hits - after_cold.summarize_fast_hits,
        3,
        "each repeated summarize of unchanged state must be counted as a fast cache hit"
    );
    assert_eq!(
        after_warm.summarize_wasm_calls, after_cold.summarize_wasm_calls,
        "a warm summarize must NOT be counted as WASM work — conflating these is \
         precisely the blindness this counter exists to remove"
    );
    assert_eq!(
        after_warm.summarize_reload_hits, after_cold.summarize_reload_hits,
        "a fast hit must not also be counted as a reload hit"
    );
}

/// After a state WRITE the detector is invalidated and the cached summary is
/// stale, so the next summarize must be counted as a WASM invocation. Without
/// this, `repeated_summarize_counts_a_fast_hit_and_no_wasm_call` would still
/// pass under a mutation that counted EVERYTHING as a fast hit.
#[tokio::test(flavor = "current_thread")]
async fn summarize_after_a_write_counts_a_wasm_call_not_a_hit() {
    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("exec_counts_after_write").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "exec_counts_after_write",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create uncached executor with op_manager");

    let contract = test_contract(b"exec_counts_after_write");
    let key = contract.key();
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![1, 2, 3])),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("warm the cache");

    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![9, 8, 7, 6])),
        RelatedContracts::default(),
        None,
    )
    .await
    .expect("UPDATE");

    let before = exec_counts(&op_manager);
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize after write");
    let after = exec_counts(&op_manager);
    assert_eq!(
        after.summarize_wasm_calls - before.summarize_wasm_calls,
        1,
        "a summarize of CHANGED state must be counted as a WASM invocation"
    );
    assert_eq!(
        after.summarize_fast_hits, before.summarize_fast_hits,
        "a changed-state summarize is not a cache hit"
    );
    assert_eq!(
        after.summarize_reload_hits, before.summarize_reload_hits,
        "a changed-state summarize is not a reload hit either"
    );
}

/// A COLD DETECTOR over UNCHANGED state (the post-restart / post-eviction shape)
/// must be counted as a reload hit: the state is loaded and hashed, but the
/// cached summary still matches, so the WASM call is elided.
///
/// This arm is invisible to the `get_count` proxy the rest of the suite uses —
/// it looks exactly like a miss there — which is why it needs its own counter
/// and its own test. Telling "the cache is cold" apart from "the detector is
/// cold" is what says whether a storm is a cache-sizing problem or a
/// state-churn problem.
#[tokio::test(flavor = "current_thread")]
async fn cold_detector_over_unchanged_state_counts_a_reload_hit() {
    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("exec_counts_reload").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "exec_counts_reload",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create uncached executor with op_manager");

    let contract = test_contract(b"exec_counts_reload");
    let key = contract.key();
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![4, 5, 6, 7])),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("warm the summary cache");

    // Drop the change detector WITHOUT changing the state or the executor's
    // summary cache — the restart/eviction shape.
    exec.state_store.cache_invalidator().invalidate(&key);

    let before = exec_counts(&op_manager);
    let _ = exec
        .summarize_contract_state(key)
        .await
        .expect("summarize with cold detector");
    let after = exec_counts(&op_manager);
    assert_eq!(
        after.summarize_reload_hits - before.summarize_reload_hits,
        1,
        "a cold detector over unchanged state must be counted as a reload hit"
    );
    assert_eq!(
        after.summarize_wasm_calls, before.summarize_wasm_calls,
        "the cached summary still matched, so no WASM ran and none may be counted"
    );
    assert_eq!(
        after.summarize_fast_hits, before.summarize_fast_hits,
        "the detector was cold, so this is not a FAST hit"
    );
}

/// Delta sibling of `repeated_summarize_counts_a_fast_hit_and_no_wasm_call`.
/// This path runs per-SUBSCRIBER during broadcast fan-out, so it is the hotter
/// of the two and the one whose hit rate matters most.
#[tokio::test(flavor = "current_thread")]
async fn repeated_delta_counts_a_fast_hit_and_no_wasm_call() {
    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("exec_counts_delta").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "exec_counts_delta",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create uncached executor with op_manager");

    let contract = test_contract(b"exec_counts_delta");
    let key = contract.key();
    let peer_summary = StateSummary::from(vec![7u8; 3]);
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![5, 4, 3, 2, 1])),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");

    let before = exec_counts(&op_manager);
    let _ = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("delta 1");
    let after_cold = exec_counts(&op_manager);
    assert_eq!(
        after_cold.delta_wasm_calls - before.delta_wasm_calls,
        1,
        "the cold delta must be counted as one WASM invocation"
    );

    for _ in 0..3 {
        let _ = exec
            .get_contract_state_delta(key, peer_summary.clone())
            .await
            .expect("warm delta");
    }
    let after_warm = exec_counts(&op_manager);
    assert_eq!(
        after_warm.delta_fast_hits - after_cold.delta_fast_hits,
        3,
        "each repeated delta against the same peer summary and unchanged state \
         must be counted as a fast cache hit"
    );
    assert_eq!(
        after_warm.delta_wasm_calls, after_cold.delta_wasm_calls,
        "a warm delta must NOT be counted as WASM work"
    );

    // A DIFFERENT peer summary against the same state is a genuine miss: the
    // delta cache is keyed on (state, peer-summary). Pins that the fast-hit
    // count is not simply "the state didn't change".
    let other_summary = StateSummary::from(vec![1u8; 3]);
    let _ = exec
        .get_contract_state_delta(key, other_summary)
        .await
        .expect("delta for a new peer summary");
    let after_other = exec_counts(&op_manager);
    assert_eq!(
        after_other.delta_wasm_calls - after_warm.delta_wasm_calls,
        1,
        "an unseen peer summary must be counted as a WASM invocation even though \
         the state is unchanged"
    );
    assert_eq!(
        after_other.delta_fast_hits, after_warm.delta_fast_hits,
        "an unseen peer summary is not a fast hit"
    );
}

/// Delta twin of `cold_detector_over_unchanged_state_counts_a_reload_hit`.
/// The delta cache is keyed on (state-hash, peer-summary-hash), so a cold
/// detector re-derives the state hash and finds the SAME key — a reload hit,
/// not a WASM call.
#[tokio::test(flavor = "current_thread")]
async fn delta_cold_detector_over_unchanged_state_counts_a_reload_hit() {
    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("exec_counts_delta_reload").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "exec_counts_delta_reload",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create uncached executor with op_manager");

    let contract = test_contract(b"exec_counts_delta_reload");
    let key = contract.key();
    let peer_summary = StateSummary::from(vec![3u8; 4]);
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![8, 8, 8, 1])),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");
    let _ = exec
        .get_contract_state_delta(key, peer_summary.clone())
        .await
        .expect("warm the delta cache");

    exec.state_store.cache_invalidator().invalidate(&key);

    let before = exec_counts(&op_manager);
    let _ = exec
        .get_contract_state_delta(key, peer_summary)
        .await
        .expect("delta with cold detector");
    let after = exec_counts(&op_manager);
    assert_eq!(
        after.delta_reload_hits - before.delta_reload_hits,
        1,
        "a cold detector over unchanged state must be counted as a delta reload hit"
    );
    assert_eq!(
        after.delta_wasm_calls, before.delta_wasm_calls,
        "the cached delta still matched, so no WASM ran and none may be counted"
    );
    assert_eq!(
        after.delta_fast_hits, before.delta_fast_hits,
        "the detector was cold, so this is not a FAST hit"
    );
}

/// The client-notification fan-out computes a per-subscriber delta with NO
/// cache in front of it. That work must land on the `uncached` arm — not on
/// `delta_wasm_calls`, which would inflate the cached path's miss count and
/// make a healthy cache look like it was thrashing.
///
/// This arm is the one most likely to dominate `get_state_delta` volume on a
/// client-facing node, so it gets its own coverage rather than riding on the
/// cached-path tests.
#[tokio::test(flavor = "current_thread")]
async fn client_notification_fanout_delta_counts_as_uncached() {
    use crate::contract::executor::ClientId;

    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("exec_counts_fanout").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "exec_counts_fanout",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create uncached executor with op_manager");

    let contract = test_contract(b"exec_counts_fanout");
    let key = contract.key();
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![1, 1, 1, 1])),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");

    // A subscriber WITH a cached summary is what makes the fan-out take the
    // delta arm rather than shipping full state.
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    exec.register_contract_notifier(
        *key.id(),
        ClientId::FIRST,
        tx,
        Some(StateSummary::from(vec![2u8; 4])),
        None,
    )
    .expect("register subscriber");

    let before = exec_counts(&op_manager);
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![5, 5, 5, 5, 5])),
        RelatedContracts::default(),
        None,
    )
    .await
    .expect("UPDATE drives the fan-out");
    let after = exec_counts(&op_manager);

    assert_eq!(
        after.delta_wasm_uncached - before.delta_wasm_uncached,
        1,
        "the per-subscriber fan-out delta must be counted on the UNCACHED arm"
    );
    assert_eq!(
        after.delta_wasm_calls, before.delta_wasm_calls,
        "the fan-out delta has no cache in front of it, so it must NOT inflate \
         the cached path's miss count"
    );
    assert_eq!(
        after.delta_fast_hits, before.delta_fast_hits,
        "the fan-out delta is not a cache hit"
    );
}

/// The cached path's three arms must PARTITION its calls exactly: every call to
/// `summarize_contract_state` lands on exactly one of fast hit / reload hit /
/// WASM call, so no consumer ever has to subtract one counter from another to
/// get an answer (the "metric describing a filtering decision" rule).
///
/// A mutation that records two arms for one call, or none, fails here even
/// though each individual arm's test would still pass.
#[tokio::test(flavor = "current_thread")]
async fn summarize_arms_partition_every_call_exactly_once() {
    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("exec_counts_partition").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "exec_counts_partition",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create uncached executor with op_manager");

    let contract = test_contract(b"exec_counts_partition");
    let key = contract.key();
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![1, 1, 2, 3])),
        RelatedContracts::default(),
        Some(contract.clone()),
    )
    .await
    .expect("PUT");

    // Accumulate the measured window in SEGMENTS, so that nothing but a
    // `summarize_contract_state` call ever falls inside one. Putting the UPDATE
    // inside the window would make this test fail if a future change routed
    // upsert through the cached summarize path — pointing the next debugger at
    // the counter instead of at their own change.
    let mut recorded = 0u64;
    let mut calls = 0u64;
    let mut fast = 0u64;
    let mut reload = 0u64;
    let mut wasm = 0u64;

    // Segment 1: cold cache, then four warm repeats.
    let before = exec_counts(&op_manager);
    let _ = exec.summarize_contract_state(key).await.expect("cold");
    for _ in 0..4 {
        let _ = exec.summarize_contract_state(key).await.expect("warm");
    }
    let after = exec_counts(&op_manager);
    recorded += (after.summarize_fast_hits - before.summarize_fast_hits)
        + (after.summarize_reload_hits - before.summarize_reload_hits)
        + (after.summarize_wasm_calls - before.summarize_wasm_calls);
    calls += 5;
    fast += after.summarize_fast_hits - before.summarize_fast_hits;
    reload += after.summarize_reload_hits - before.summarize_reload_hits;
    wasm += after.summarize_wasm_calls - before.summarize_wasm_calls;

    // Segment 2: cold detector over unchanged state (the invalidate is outside
    // the measured window and records nothing by construction).
    exec.state_store.cache_invalidator().invalidate(&key);
    let before = exec_counts(&op_manager);
    let _ = exec.summarize_contract_state(key).await.expect("reload");
    let after = exec_counts(&op_manager);
    recorded += (after.summarize_fast_hits - before.summarize_fast_hits)
        + (after.summarize_reload_hits - before.summarize_reload_hits)
        + (after.summarize_wasm_calls - before.summarize_wasm_calls);
    calls += 1;
    fast += after.summarize_fast_hits - before.summarize_fast_hits;
    reload += after.summarize_reload_hits - before.summarize_reload_hits;
    wasm += after.summarize_wasm_calls - before.summarize_wasm_calls;

    // Segment 3: post-write recompute. The UPDATE is deliberately outside the
    // measured window.
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(vec![2, 2, 4, 6, 8])),
        RelatedContracts::default(),
        None,
    )
    .await
    .expect("UPDATE");
    let before = exec_counts(&op_manager);
    let _ = exec.summarize_contract_state(key).await.expect("recompute");
    let after = exec_counts(&op_manager);
    recorded += (after.summarize_fast_hits - before.summarize_fast_hits)
        + (after.summarize_reload_hits - before.summarize_reload_hits)
        + (after.summarize_wasm_calls - before.summarize_wasm_calls);
    calls += 1;
    fast += after.summarize_fast_hits - before.summarize_fast_hits;
    reload += after.summarize_reload_hits - before.summarize_reload_hits;
    wasm += after.summarize_wasm_calls - before.summarize_wasm_calls;

    assert_eq!(
        recorded, calls,
        "the three cached-path arms must partition every summarize call exactly \
         once (recorded {recorded} for {calls} calls)"
    );
    // Non-vacuity: all three arms must actually have fired, or the partition
    // would hold trivially for a counter that only ever records one of them.
    assert!(fast > 0, "no fast hit fired: the partition holds vacuously");
    assert!(
        reload > 0,
        "no reload hit fired: the partition holds vacuously"
    );
    assert!(
        wasm > 0,
        "no WASM call fired: the partition holds vacuously"
    );
}

// =========================================================================
// CACHE OCCUPANCY GAUGES (why a miss happened, not just that it did)
// =========================================================================

/// The summary and delta caches publish their occupancy into the node's
/// `ContractExecMetrics`, which `router_snapshot` exports. Entries and counted
/// bytes must track what is actually resident, so an operator can see the byte
/// budget binding (bytes pinned at budget, evictions climbing) instead of
/// inferring it from a rising WASM-call rate.
#[tokio::test(flavor = "current_thread")]
async fn cache_occupancy_reaches_contract_exec_metrics() {
    use crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES;

    let storage = MockStateStorage::new();
    let (op_manager, _guards) = build_op_manager("cache_occupancy_gauges").await;
    let mut exec = Executor::new_mock_wasm_uncached_with_op_manager(
        "cache_occupancy_gauges",
        storage.clone(),
        op_manager.clone(),
    )
    .await
    .expect("create executor with op_manager");

    let before = op_manager
        .ring
        .contract_exec_metrics()
        .fast_path_cache_snapshot();
    assert!(
        before.summary.budget_bytes > 0 && before.delta.budget_bytes > 0,
        "an attached cache must publish its byte budget: {before:?}"
    );
    assert_eq!((before.summary.entries, before.summary.bytes), (0, 0));

    let peer_summary = StateSummary::from(vec![7u8; 4]);
    for i in 0..3u8 {
        let contract = test_contract(format!("cache_occupancy_{i}").as_bytes());
        let key = contract.key();
        exec.upsert_contract_state(
            key,
            Either::Left(WrappedState::new(vec![i, 1, 2, 3, 4])),
            RelatedContracts::default(),
            Some(contract.clone()),
        )
        .await
        .expect("PUT");
        exec.summarize_contract_state(key).await.expect("summarize");
        exec.get_contract_state_delta(key, peer_summary.clone())
            .await
            .expect("delta");
    }

    let after = op_manager
        .ring
        .contract_exec_metrics()
        .fast_path_cache_snapshot();
    // MockWasmRuntime summaries are blake3 digests (32 B); its deltas are the
    // full 5-byte state.
    assert_eq!(after.summary.entries, 3);
    assert_eq!(
        after.summary.bytes,
        3 * (32 + CACHE_ENTRY_OVERHEAD_BYTES) as u64
    );
    assert_eq!(after.delta.entries, 3);
    assert_eq!(
        after.delta.bytes,
        3 * (5 + CACHE_ENTRY_OVERHEAD_BYTES) as u64
    );
    assert_eq!(after.summary.count_cap_evictions_total, 0);
    assert_eq!(after.summary.byte_budget_evictions_total, 0);
    assert_eq!(after.delta.count_cap_evictions_total, 0);
    assert_eq!(after.delta.byte_budget_evictions_total, 0);

    // Dropping the executor withdraws its caches' contribution entirely.
    drop(exec);
    let dropped = op_manager
        .ring
        .contract_exec_metrics()
        .fast_path_cache_snapshot();
    assert_eq!(
        (
            dropped.summary.entries,
            dropped.summary.bytes,
            dropped.summary.budget_bytes
        ),
        (0, 0, 0),
        "a dropped executor must not leave phantom cache occupancy"
    );
}

// =========================================================================
// POOL-SHARED CACHES (#5795)
// =========================================================================
//
// A `RuntimePool` gives every executor the SAME summary/delta cache pair and
// the SAME `StateStore` (whose change-detector is a shared moka cache). These
// tests model that with two mock executors wired the same way: `pool_pair`
// shares the state store and installs one cache pair on both. The (key,
// state_hash) validation is unchanged, so sharing must never serve a summary
// or delta computed against a different state.

use crate::contract::executor::{
    SharedDeltaCache, SharedSummaryCache, lock_fast_path_cache, new_delta_cache, new_summary_cache,
};
use crate::util::byte_bounded_lru::CACHE_ENTRY_OVERHEAD_BYTES;

/// Counted weight of one `MockWasmRuntime` summary (a 32-byte blake3 digest).
const MOCK_SUMMARY_WEIGHT: usize = 32 + CACHE_ENTRY_OVERHEAD_BYTES;

type MockExec = Executor<MockWasmRuntime, MockStateStorage>;

/// Two executors over one storage + one `StateStore`, both pointed at the given
/// cache pair — the shape `RuntimePool::new` builds.
async fn pool_pair(
    id: &str,
    op_manager: &Arc<OpManager>,
    summary: SharedSummaryCache,
    delta: SharedDeltaCache,
) -> (MockExec, MockExec, MockStateStorage) {
    let storage = MockStateStorage::new();
    let mut e0 =
        Executor::new_mock_wasm_uncached_with_op_manager(id, storage.clone(), op_manager.clone())
            .await
            .expect("executor 0");
    let mut e1 =
        Executor::new_mock_wasm_uncached_with_op_manager(id, storage.clone(), op_manager.clone())
            .await
            .expect("executor 1");
    e1.state_store = e0.state_store.clone();
    e0.set_shared_fast_path_caches(summary.clone(), delta.clone());
    e1.set_shared_fast_path_caches(summary, delta);
    (e0, e1, storage)
}

async fn put_state(exec: &mut MockExec, seed: &str, state: Vec<u8>) -> ContractKey {
    let contract = test_contract(seed.as_bytes());
    let key = contract.key();
    exec.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(state)),
        RelatedContracts::default(),
        Some(contract),
    )
    .await
    .expect("PUT");
    key
}

/// A summary computed via executor 0 is a FAST hit via executor 1 — no WASM
/// call. The control half runs the same sequence with per-executor caches (the
/// pre-#5795 shape) and asserts executor 1 then DOES run the WASM, so the first
/// half is decisive rather than passing for an unrelated reason.
#[tokio::test(flavor = "current_thread")]
async fn summary_cached_via_one_executor_is_a_hit_via_another() {
    let (op_manager, _guards) = build_op_manager("shared_summary_hit").await;
    let (mut e0, mut e1, _storage) = pool_pair(
        "shared_summary_hit",
        &op_manager,
        new_summary_cache(1 << 20, 1 << 20, None),
        new_delta_cache(1 << 20, 1 << 20, None),
    )
    .await;
    let key = put_state(&mut e0, "shared_summary_hit", vec![1, 2, 3]).await;

    let before = exec_counts(&op_manager);
    let s0 = e0
        .summarize_contract_state(key)
        .await
        .expect("summarize via e0");
    let s1 = e1
        .summarize_contract_state(key)
        .await
        .expect("summarize via e1");
    let after = exec_counts(&op_manager);
    assert_eq!(s0.as_ref(), s1.as_ref());
    assert_eq!(
        after.summarize_wasm_calls - before.summarize_wasm_calls,
        1,
        "only the first executor may run the WASM; the second must hit the shared cache"
    );
    assert_eq!(after.summarize_fast_hits - before.summarize_fast_hits, 1);

    // Control: same wiring but each executor keeps its OWN cache.
    let (op_manager, _guards2) = build_op_manager("unshared_summary_miss").await;
    let (mut e0, mut e1, _storage) = pool_pair(
        "unshared_summary_miss",
        &op_manager,
        new_summary_cache(1 << 20, 1 << 20, None),
        new_delta_cache(1 << 20, 1 << 20, None),
    )
    .await;
    e1.set_shared_fast_path_caches(
        new_summary_cache(1 << 20, 1 << 20, None),
        new_delta_cache(1 << 20, 1 << 20, None),
    );
    let key = put_state(&mut e0, "unshared_summary_miss", vec![1, 2, 3]).await;
    let before = exec_counts(&op_manager);
    e0.summarize_contract_state(key)
        .await
        .expect("summarize via e0");
    e1.summarize_contract_state(key)
        .await
        .expect("summarize via e1");
    let after = exec_counts(&op_manager);
    assert_eq!(
        after.summarize_wasm_calls - before.summarize_wasm_calls,
        2,
        "control: with per-executor caches the second executor re-runs the WASM"
    );
}

/// The delta twin: a delta computed via executor 0 for a given peer summary is
/// a fast hit via executor 1.
#[tokio::test(flavor = "current_thread")]
async fn delta_cached_via_one_executor_is_a_hit_via_another() {
    let (op_manager, _guards) = build_op_manager("shared_delta_hit").await;
    let (mut e0, mut e1, _storage) = pool_pair(
        "shared_delta_hit",
        &op_manager,
        new_summary_cache(1 << 20, 1 << 20, None),
        new_delta_cache(1 << 20, 1 << 20, None),
    )
    .await;
    let key = put_state(&mut e0, "shared_delta_hit", vec![4, 5, 6]).await;
    let peer = StateSummary::from(vec![9u8; 4]);

    let before = exec_counts(&op_manager);
    let d0 = e0
        .get_contract_state_delta(key, peer.clone())
        .await
        .expect("delta via e0");
    let d1 = e1
        .get_contract_state_delta(key, peer.clone())
        .await
        .expect("delta via e1");
    let after = exec_counts(&op_manager);
    assert_eq!(d0.as_ref(), d1.as_ref());
    assert_eq!(after.delta_wasm_calls - before.delta_wasm_calls, 1);
    assert_eq!(after.delta_fast_hits - before.delta_fast_hits, 1);
}

/// A state written via executor 1 invalidates what executor 0 cached: the next
/// summarize/delta via executor 0 sees a hash mismatch and recomputes against
/// the NEW state. This is the divergence guard for the shared cache.
#[tokio::test(flavor = "current_thread")]
async fn state_change_via_another_executor_invalidates_shared_entries() {
    let (op_manager, _guards) = build_op_manager("shared_invalidate").await;
    let (mut e0, mut e1, _storage) = pool_pair(
        "shared_invalidate",
        &op_manager,
        new_summary_cache(1 << 20, 1 << 20, None),
        new_delta_cache(1 << 20, 1 << 20, None),
    )
    .await;
    let state_a = vec![1u8, 1, 1];
    let state_b = vec![2u8, 2, 2, 2];
    let key = put_state(&mut e0, "shared_invalidate", state_a.clone()).await;
    let peer = StateSummary::from(vec![3u8; 4]);

    let sa = e0.summarize_contract_state(key).await.expect("summarize A");
    assert_eq!(sa.as_ref(), blake3::hash(&state_a).as_bytes());
    let da = e0
        .get_contract_state_delta(key, peer.clone())
        .await
        .expect("delta A");
    assert_eq!(da.as_ref(), state_a.as_slice());

    // UPDATE through the OTHER executor. The mock runtime's contract-code store
    // is per executor (the real pool's is shared), so hand e1 the code.
    e1.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(state_b.clone())),
        RelatedContracts::default(),
        Some(test_contract(b"shared_invalidate")),
    )
    .await
    .expect("UPDATE B via e1");

    let before = exec_counts(&op_manager);
    let sb = e0.summarize_contract_state(key).await.expect("summarize B");
    let db = e0
        .get_contract_state_delta(key, peer.clone())
        .await
        .expect("delta B");
    let after = exec_counts(&op_manager);
    assert_eq!(
        sb.as_ref(),
        blake3::hash(&state_b).as_bytes(),
        "summary must reflect B, never the shared cache's stale A"
    );
    assert_eq!(db.as_ref(), state_b.as_slice(), "delta must reflect B");
    assert_eq!(after.summarize_wasm_calls - before.summarize_wasm_calls, 1);
    assert_eq!(after.delta_wasm_calls - before.delta_wasm_calls, 1);
}

/// Scaled model of the production failure: a per-executor budget that holds
/// only `PER_EXEC` summaries (the 32 MiB / ~16.7 KB ≈ 1,900 River case) and a
/// working set larger than that but within the pool aggregate. The shared cache
/// at `POOL × PER_EXEC` holds the whole set: no eviction, and a second pass is
/// all fast hits with zero WASM. The control cache at the per-executor budget
/// evicts and re-runs the WASM on the second pass.
#[tokio::test(flavor = "current_thread")]
async fn no_eviction_when_working_set_fits_the_aggregate_budget() {
    const PER_EXEC: usize = 40;
    const POOL: usize = 4;
    const WORKING_SET: usize = 150; // > PER_EXEC, <= POOL * PER_EXEC

    async fn two_passes(budget: usize, id: &str) -> (u64, u64) {
        let (op_manager, _guards) = build_op_manager(id).await;
        let summary = new_summary_cache(
            budget,
            budget,
            Some(
                op_manager
                    .ring
                    .contract_exec_metrics()
                    .summary_cache_gauges()
                    .clone(),
            ),
        );
        let (mut e0, mut e1, _storage) = pool_pair(
            id,
            &op_manager,
            summary.clone(),
            new_delta_cache(1 << 20, 1 << 20, None),
        )
        .await;
        let mut keys = Vec::new();
        for i in 0..WORKING_SET {
            keys.push(
                put_state(&mut e0, &format!("{id}_{i}"), vec![i as u8, (i >> 8) as u8]).await,
            );
        }
        // Pass 1 alternates executors, as a pool with off-loop exports would.
        for (i, key) in keys.iter().enumerate() {
            let e = if i % 2 == 0 { &mut e0 } else { &mut e1 };
            e.summarize_contract_state(*key).await.expect("pass 1");
        }
        let before = exec_counts(&op_manager);
        for (i, key) in keys.iter().enumerate() {
            let e = if i % 2 == 0 { &mut e1 } else { &mut e0 };
            e.summarize_contract_state(*key).await.expect("pass 2");
        }
        let after = exec_counts(&op_manager);
        let evictions = op_manager
            .ring
            .contract_exec_metrics()
            .fast_path_cache_snapshot()
            .summary;
        let evictions = evictions.count_cap_evictions_total + evictions.byte_budget_evictions_total;
        (
            after.summarize_wasm_calls - before.summarize_wasm_calls,
            evictions,
        )
    }

    let (wasm, evictions) =
        two_passes(POOL * PER_EXEC * MOCK_SUMMARY_WEIGHT, "aggregate_fits").await;
    assert_eq!(
        evictions, 0,
        "the working set fits the aggregate: nothing may be evicted"
    );
    assert_eq!(
        wasm, 0,
        "pass 2 must be served entirely from the shared cache"
    );

    let (wasm, evictions) = two_passes(PER_EXEC * MOCK_SUMMARY_WEIGHT, "per_exec_thrash").await;
    assert!(
        evictions > 0 && wasm > 0,
        "control: a per-executor-sized cache must evict and re-run WASM \
         (evictions={evictions}, wasm={wasm})"
    );
}

/// The shared cache still enforces its byte budget: past capacity it evicts LRU
/// entries, total counted bytes never exceed the budget, and every eviction is
/// counted in the metrics `router_snapshot` exports.
#[tokio::test(flavor = "current_thread")]
async fn shared_cache_budget_is_enforced_and_evictions_are_counted() {
    const CAPACITY: usize = 10;
    const INSERTED: usize = 25;
    let budget = CAPACITY * MOCK_SUMMARY_WEIGHT;
    let (op_manager, _guards) = build_op_manager("shared_budget").await;
    let metrics = op_manager.ring.contract_exec_metrics();
    let summary = new_summary_cache(budget, budget, Some(metrics.summary_cache_gauges().clone()));
    let delta_budget = CAPACITY * (2 + CACHE_ENTRY_OVERHEAD_BYTES);
    let delta = new_delta_cache(
        delta_budget,
        delta_budget,
        Some(metrics.delta_cache_gauges().clone()),
    );
    let (mut e0, mut e1, _storage) =
        pool_pair("shared_budget", &op_manager, summary.clone(), delta.clone()).await;
    let peer = StateSummary::from(vec![1u8; 4]);
    for i in 0..INSERTED {
        let e = if i % 2 == 0 { &mut e0 } else { &mut e1 };
        let key = put_state(e, &format!("shared_budget_{i}"), vec![i as u8, 0]).await;
        e.summarize_contract_state(key).await.expect("summarize");
        e.get_contract_state_delta(key, peer.clone())
            .await
            .expect("delta");
        let cache = lock_fast_path_cache(&summary);
        assert!(
            cache.total_bytes() <= budget,
            "byte budget exceeded at insert {i}"
        );
    }

    assert_eq!(lock_fast_path_cache(&summary).len(), CAPACITY);
    assert_eq!(lock_fast_path_cache(&delta).len(), CAPACITY);
    let snap = metrics.fast_path_cache_snapshot();
    assert_eq!(snap.summary.entries, CAPACITY as u64);
    assert_eq!(snap.summary.bytes, budget as u64);
    assert_eq!(snap.summary.budget_bytes, budget as u64);
    assert_eq!(
        snap.summary.byte_budget_evictions_total,
        (INSERTED - CAPACITY) as u64,
        "the byte budget is what binds here, so every eviction is a byte eviction"
    );
    assert_eq!(snap.summary.count_cap_evictions_total, 0);
    assert_eq!(snap.delta.entries, CAPACITY as u64);
    assert_eq!(
        snap.delta.byte_budget_evictions_total,
        (INSERTED - CAPACITY) as u64
    );
}

/// The detector-WARM fast path across executors. Executor 0 caches the summary
/// of state A. Executor 1 then writes state B and warms the shared detector
/// with B's hash WITHOUT touching the summary cache (a delta call loads and
/// hashes the state). Executor 0's next summarize therefore finds a warm
/// detector (B) next to a cached entry for A: only the fast path's hash
/// comparison stands between it and serving A's summary for state B.
#[tokio::test(flavor = "current_thread")]
async fn warm_detector_fast_path_rejects_entry_cached_for_an_older_state() {
    let (op_manager, _guards) = build_op_manager("warm_detector_cross_exec").await;
    let (mut e0, mut e1, _storage) = pool_pair(
        "warm_detector_cross_exec",
        &op_manager,
        new_summary_cache(1 << 20, 1 << 20, None),
        new_delta_cache(1 << 20, 1 << 20, None),
    )
    .await;
    let state_a = vec![5u8, 5, 5];
    let state_b = vec![6u8, 6, 6, 6];
    let key = put_state(&mut e0, "warm_detector_cross_exec", state_a.clone()).await;
    let sa = e0.summarize_contract_state(key).await.expect("summarize A");
    assert_eq!(sa.as_ref(), blake3::hash(&state_a).as_bytes());

    e1.upsert_contract_state(
        key,
        Either::Left(WrappedState::new(state_b.clone())),
        RelatedContracts::default(),
        Some(test_contract(b"warm_detector_cross_exec")),
    )
    .await
    .expect("UPDATE B via e1");
    // Warm the shared detector with B via executor 1, leaving the summary cache
    // holding A's entry.
    e1.get_contract_state_delta(key, StateSummary::from(vec![0u8; 4]))
        .await
        .expect("delta B via e1 warms the detector");
    let b_hash = crate::wasm_runtime::state_hash(&WrappedState::new(state_b.clone()));
    assert_eq!(
        e0.state_store.cached_state_hash(&key),
        Some(b_hash),
        "precondition: executor 0 sees a WARM detector holding B's hash"
    );

    let before = exec_counts(&op_manager);
    let sb = e0.summarize_contract_state(key).await.expect("summarize B");
    let after = exec_counts(&op_manager);
    assert_eq!(
        sb.as_ref(),
        blake3::hash(&state_b).as_bytes(),
        "the warm-detector fast path must not serve A's cached summary for B"
    );
    assert_eq!(after.summarize_fast_hits, before.summarize_fast_hits);
    assert_eq!(after.summarize_wasm_calls - before.summarize_wasm_calls, 1);
}

/// The pool-shared cache refuses a single summary larger than its per-entry
/// cap (one executor's budget) even though the aggregate budget could hold it,
/// so it is recomputed rather than cached, and nothing resident is evicted.
#[tokio::test(flavor = "current_thread")]
async fn shared_cache_refuses_entry_above_the_per_entry_cap() {
    let (op_manager, _guards) = build_op_manager("per_entry_cap").await;
    let metrics = op_manager.ring.contract_exec_metrics();
    // Aggregate holds plenty of mock summaries; the per-entry cap is just
    // below one mock summary's counted weight, so every summary is "oversized".
    let summary = new_summary_cache(
        100 * MOCK_SUMMARY_WEIGHT,
        MOCK_SUMMARY_WEIGHT - 1,
        Some(metrics.summary_cache_gauges().clone()),
    );
    let (mut e0, mut e1, _storage) = pool_pair(
        "per_entry_cap",
        &op_manager,
        summary.clone(),
        new_delta_cache(1 << 20, 1 << 20, None),
    )
    .await;
    let key = put_state(&mut e0, "per_entry_cap", vec![1, 2, 3]).await;

    let before = exec_counts(&op_manager);
    e0.summarize_contract_state(key).await.expect("summarize 1");
    e1.summarize_contract_state(key).await.expect("summarize 2");
    let after = exec_counts(&op_manager);
    assert_eq!(
        after.summarize_wasm_calls - before.summarize_wasm_calls,
        2,
        "an over-cap summary must not be cached, so both calls run the WASM"
    );
    assert_eq!(lock_fast_path_cache(&summary).len(), 0);
    let snap = metrics.fast_path_cache_snapshot().summary;
    assert_eq!(snap.entries, 0);
    assert_eq!(
        snap.count_cap_evictions_total + snap.byte_budget_evictions_total,
        0
    );
}
