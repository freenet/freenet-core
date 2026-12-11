//! Re-establish the delegate subscriptions restored from disk at startup
//! (#5493).
//!
//! [`delegate_subscriptions::restore_from_storage`] puts each persisted
//! `(contract, delegate)` pair back into the in-memory registry, which is what
//! routes a contract's state changes to the delegate as `ContractNotification`s.
//! A restored pair must then take the demand a LIVE subscribe to the same
//! contract takes. Which that is depends on whether this node already hosts
//! the contract.
//!
//! **Hosted with state.** The live delegate SUBSCRIBE arm (`contract.rs`, its
//! `local_key` case) takes one `InterestManager::add_local_client` refcount
//! and records the hold through `contract::record_delegate_demand`, with no
//! network subscribe; the renewal sweep subscribes upstream later
//! (`contracts_needing_renewal`, branch 2). Restore does the same, in
//! [`establish_hosted_locally`], synchronously in [`spawn_reestablish`] before
//! the event loop runs, so from the first eviction decision the contract
//! ranks as local demand (#6733). Which pairs qualify, and where that test
//! differs from the live arm's, is on [`establish_hosted_locally`]. Durable
//! delegate subscriptions exist only on the redb backend, so nothing is
//! restored on a sqlite-only build.
//!
//! Before #6733 every pair went through `run_executor_subscribe`, which
//! completes locally only while the node has not joined; at the first attempt
//! (15 s in) it has usually joined, so a hosted pair waited for a network
//! subscribe a live one would not need, and its contract ranked as an
//! unsubscribed copy meanwhile.
//!
//! **Everything else** goes through `run_executor_subscribe`, the entry point
//! the live network path uses (`contract::run_contract_op_off_loop`), which
//! takes the refcount, and on success records the hold through the same
//! `record_delegate_demand`. Either way the ordinary removal paths
//! (`UnregisterDelegate`, contract removal) give the demand back, and the
//! contract counts as local demand (`contract_in_use`, the eviction ranking's
//! local tier, #4669) exactly as after a live subscribe.
//!
//! # Pacing, and why there is no thundering herd
//!
//! Hosted pairs take no network subscribe here, so they are all established at
//! once and the pacing below does not apply to them. Their upstream
//! subscriptions come from the renewal sweep at its own rate, the same budget
//! a live local subscribe draws on (#5564).
//!
//! The remaining pairs go to one background task per node, which
//! re-establishes them ONE AT A TIME, so a restart never has more than one
//! restore subscribe in flight. It waits [`FIRST_ATTEMPT_DELAY`] (jittered)
//! before the first attempt so the node has joined the ring, spaces attempts
//! by [`BETWEEN_ATTEMPTS`], and re-establishes at most
//! [`MAX_REESTABLISH_PER_STARTUP`] of them per boot, chosen round-robin across
//! delegates in a random order each boot (see [`select_for_reestablish`]), so
//! no one delegate can take the whole budget and no fixed tail is starved
//! boot after boot. Pairs that fail are retried in later rounds with jittered
//! exponential backoff, at most [`MAX_ROUNDS`] rounds, and then left alone
//! until the next boot. A failure never removes the subscription: the registry
//! entry and the persisted row stay, so local commits still notify the
//! delegate and the next boot tries again.
//!
//! [`delegate_subscriptions::restore_from_storage`]: crate::wasm_runtime::delegate_subscriptions::restore_from_storage

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey, DelegateKey};
use tokio_util::sync::CancellationToken;

use crate::config::{GlobalExecutor, GlobalRng};
use crate::node::OpManager;
use crate::util::backoff::ExponentialBackoff;
use crate::wasm_runtime::{delegate_interest, delegate_subscriptions};

/// Delay before the first attempt, so the node has had time to join the ring.
/// An attempt before joining fails with `PeerNotJoined` and just burns a round.
pub(crate) const FIRST_ATTEMPT_DELAY: Duration = Duration::from_secs(15);

/// Spacing between consecutive restore subscribes within a round.
pub(crate) const BETWEEN_ATTEMPTS: Duration = Duration::from_millis(250);

/// Backoff between retry rounds: doubles from `FIRST_ATTEMPT_DELAY` up to this.
pub(crate) const MAX_ROUND_DELAY: Duration = Duration::from_secs(300);

/// The delay before each round (`delay(round)`), before jitter.
const ROUND_BACKOFF: ExponentialBackoff =
    ExponentialBackoff::new(FIRST_ATTEMPT_DELAY, MAX_ROUND_DELAY);

/// Retry rounds per boot before giving up until the next boot. The delays
/// BETWEEN rounds sum to under an hour; each round additionally takes as long
/// as its attempts do, which is bounded by the subscribe driver's own retry
/// budget per pair, not by a timer here.
pub(crate) const MAX_ROUNDS: u32 = 10;

/// Most pairs re-established over the network per boot.
///
/// The persisted set is itself bounded
/// (`MAX_DURABLE_DELEGATE_SUBSCRIPTIONS`); this is the tighter bound on how
/// much network work one restart can cause. Pairs past it are still restored
/// into the registry (local commits notify the delegate) and still persisted,
/// so a later boot or the delegate's own re-subscribe covers them.
pub(crate) const MAX_REESTABLISH_PER_STARTUP: usize = 512;

/// What one attempt concluded.
#[derive(Debug, PartialEq, Eq)]
enum Attempt {
    /// Interest and network subscription are in place (or were already).
    Established,
    /// Nothing to do any more: the subscription was removed since boot, or the
    /// contract is banned.
    Moot,
    /// Failed; try again in a later round.
    Retry,
}

/// Establish the hosted pairs in `restored` locally, then spawn the background
/// task that re-establishes the rest. `code_hash_of` is the contract store's
/// code lookup (`RuntimePool::code_hash_from_id`). Spawns nothing when no pair
/// is left for the network, so a node with no delegate subscriptions spawns
/// nothing.
pub(crate) fn spawn_reestablish(
    op_manager: Arc<OpManager>,
    restored: Vec<(ContractInstanceId, DelegateKey)>,
    code_hash_of: impl Fn(&ContractInstanceId) -> Option<CodeHash>,
) {
    // Hosted pairs first, all of them: the per-boot cap below paces NETWORK
    // subscribes, and these take none.
    let mut restored = establish_hosted_locally(&op_manager, restored, &code_hash_of);
    if restored.is_empty() {
        return;
    }
    if restored.len() > MAX_REESTABLISH_PER_STARTUP {
        tracing::warn!(
            restored = restored.len(),
            cap = MAX_REESTABLISH_PER_STARTUP,
            "More restored delegate subscriptions than the per-boot re-establish cap; \
             the rest stay registered for local notifications but are not \
             re-subscribed on the network this boot"
        );
    }
    restored = select_for_reestablish(restored, MAX_REESTABLISH_PER_STARTUP);
    let shutdown = op_manager.ring.shutdown_token();
    // Fire-and-forget is deliberate: the task is bounded (MAX_ROUNDS), holds no
    // lock, and exits promptly on the node's shutdown token, so it cannot
    // outlive the node it serves.
    GlobalExecutor::spawn(async move {
        reestablish(op_manager, restored, shutdown).await;
    });
}

/// Choose at most `cap` pairs to re-establish: round-robin across delegates,
/// with both the delegate order and each delegate's pair order shuffled per
/// boot. Round-robin means one delegate at its full per-delegate cap cannot
/// take the whole budget from the others; shuffling means that when the budget
/// does bind, a different subset is chosen each boot instead of the same tail
/// (key order) being skipped forever.
fn select_for_reestablish(
    pairs: Vec<(ContractInstanceId, DelegateKey)>,
    cap: usize,
) -> Vec<(ContractInstanceId, DelegateKey)> {
    // A HashMap for lookup, but a Vec for order: HashMap iteration order is
    // per-process random, which would make simulation runs non-deterministic.
    let mut index: std::collections::HashMap<DelegateKey, usize> = std::collections::HashMap::new();
    let mut by_delegate: Vec<(DelegateKey, Vec<ContractInstanceId>)> = Vec::new();
    for (contract, delegate) in pairs {
        match index.get(&delegate) {
            Some(&i) => by_delegate[i].1.push(contract),
            None => {
                index.insert(delegate.clone(), by_delegate.len());
                by_delegate.push((delegate, vec![contract]));
            }
        }
    }
    shuffle(&mut by_delegate);
    for (_, contracts) in &mut by_delegate {
        shuffle(contracts);
    }
    let mut selected = Vec::new();
    let mut round = 0;
    while selected.len() < cap {
        let mut took_any = false;
        for (delegate, contracts) in &by_delegate {
            if let Some(contract) = contracts.get(round) {
                selected.push((*contract, delegate.clone()));
                took_any = true;
                if selected.len() == cap {
                    break;
                }
            }
        }
        if !took_any {
            break;
        }
        round += 1;
    }
    selected
}

/// Fisher-Yates over `GlobalRng`, so simulation runs stay deterministic.
fn shuffle<T>(items: &mut [T]) {
    for i in (1..items.len()).rev() {
        let j = GlobalRng::random_range(0..=i);
        items.swap(i, j);
    }
}

async fn reestablish(
    op_manager: Arc<OpManager>,
    mut pending: Vec<(ContractInstanceId, DelegateKey)>,
    shutdown: CancellationToken,
) {
    let total = pending.len();
    for round in 0..MAX_ROUNDS {
        if sleep_or_shutdown(&shutdown, jitter(ROUND_BACKOFF.delay(round))).await {
            return;
        }
        let mut failed = Vec::new();
        for (i, (contract, delegate)) in pending.into_iter().enumerate() {
            if i > 0 && sleep_or_shutdown(&shutdown, BETWEEN_ATTEMPTS).await {
                return;
            }
            // `biased;` justification (per `.claude/rules/code-style.md`):
            // shutdown is checked first so a node stopping mid-restore does not
            // start another subscribe. Neither arm can starve the other: each
            // select resolves once and is not in a loop over a stream.
            let outcome = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                outcome = reestablish_one(&op_manager, contract, &delegate) => outcome,
            };
            if outcome == Attempt::Retry {
                failed.push((contract, delegate));
            }
        }
        if failed.is_empty() {
            tracing::info!(
                total,
                rounds = round + 1,
                "Re-established restored delegate subscriptions"
            );
            return;
        }
        tracing::debug!(
            round,
            remaining = failed.len(),
            "Some restored delegate subscriptions could not be re-established yet"
        );
        pending = failed;
    }
    tracing::warn!(
        total,
        remaining = pending.len(),
        rounds = MAX_ROUNDS,
        "Gave up re-establishing some restored delegate subscriptions this boot; \
         they remain registered and persisted, and are retried at the next boot"
    );
}

/// Take the live local branch for every restored pair whose contract this
/// node holds, and return the pairs left for the network.
///
/// Takes what the delegate SUBSCRIBE arm's `local_key` case in `contract.rs`
/// takes: one `add_local_client` refcount, then `record_delegate_demand`, with
/// no network subscribe. "Holds" means all of:
/// - the contract is in the hosting cache, so eviction could rank it (a held
///   contract outside the cache has nothing to protect and keeps the network
///   path);
/// - its code is in the contract store under the key the cache holds, as the
///   live arm's `lookup_key` requires (a cache key restored from the #4978
///   fallback hash, with no code row, goes to the network, which fetches the
///   code);
/// - its state is present (`contract_state_present`, the test
///   `rehydrate_local_hosting_interest` applied just before);
/// - it is not banned; a banned pair is left to [`reestablish_one`], which
///   refuses it as a live subscribe would.
///
/// One known gap against the live arm's read of the state: on a redb read
/// error `contract_state_present` assumes present.
///
/// No `broadcast_change_interests` here, unlike the live branch. The node has
/// no connections yet, and the rehydrate already registered hosting interest
/// for these contracts on the same `contract_state_present` answer, so
/// `add_local_client` does not newly make the node interested; the interest
/// heartbeat advertises it once peers connect. That depends on
/// `NetworkContractHandler::build` calling the rehydrate before
/// [`spawn_reestablish`], which
/// `network_handler_build_restores_delegate_subscriptions` pins.
fn establish_hosted_locally(
    op_manager: &Arc<OpManager>,
    restored: Vec<(ContractInstanceId, DelegateKey)>,
    code_hash_of: &dyn Fn(&ContractInstanceId) -> Option<CodeHash>,
) -> Vec<(ContractInstanceId, DelegateKey)> {
    if restored.is_empty() {
        return restored;
    }
    let hosted: HashMap<ContractInstanceId, ContractKey> = op_manager
        .ring
        .hosting_contract_keys()
        .into_iter()
        .map(|key| (*key.id(), key))
        .collect();
    let mut remaining = Vec::new();
    let mut established = 0usize;
    for (contract, delegate) in restored {
        let local = hosted.get(&contract).filter(|key| {
            code_hash_of(&contract).as_ref() == Some(key.code_hash())
                && op_manager.ring.contract_state_present(key)
                && crate::operations::reject_if_contract_banned(op_manager, &contract).is_ok()
        });
        let Some(key) = local else {
            remaining.push((contract, delegate));
            continue;
        };
        op_manager.interest_manager.add_local_client(key);
        // `false` = this node already held the pair (cannot happen before the
        // event loop runs, but `record_delegate_demand` handles it the same way
        // the live path does: it gives back the extra refcount).
        if super::record_delegate_demand(op_manager, contract, &delegate, *key) {
            established += 1;
        }
    }
    if established > 0 {
        tracing::info!(
            established,
            left_for_network = remaining.len(),
            "Re-established restored delegate subscriptions for hosted contracts locally (#6733)"
        );
    }
    remaining
}

/// Re-establish one pair: run the same subscribe a live delegate subscribe
/// runs, then record its refcount exactly once.
async fn reestablish_one(
    op_manager: &Arc<OpManager>,
    contract: ContractInstanceId,
    delegate: &DelegateKey,
) -> Attempt {
    if !delegate_subscriptions::is_subscribed(&contract, delegate) {
        // Removed since boot (UnregisterDelegate, contract removal, or evicted
        // by the delegate's own later subscribes). Nothing to re-establish.
        return Attempt::Moot;
    }
    if delegate_interest::holds(&contract, delegate, op_manager.node_identity) {
        // The delegate re-subscribed on its own since boot and the live path
        // already took this node's refcount. Taking another would double it.
        return Attempt::Established;
    }
    if crate::operations::reject_if_contract_banned(op_manager, &contract).is_err() {
        // A live subscribe refuses a banned contract; so does restore. The
        // registry entry and persisted row stay, in case the ban lifts.
        tracing::info!(
            %contract,
            %delegate,
            "Not re-establishing a restored delegate subscription: contract is banned"
        );
        return Attempt::Moot;
    }

    // NO outer timeout, deliberately. `run_executor_subscribe` takes its
    // `add_local_client` refcount part-way through (before an `.await` on the
    // local-hit path), so a timer cancelling it at the wrong moment would leave
    // a refcount no hold records, and the retry would take another. The driver
    // bounds itself (its own retry loop); the only cancellation left is node
    // shutdown, after which the refcount's `InterestManager` is gone anyway.
    let tx = crate::message::Transaction::new::<crate::operations::subscribe::SubscribeMsg>();
    let result =
        crate::operations::subscribe::run_executor_subscribe(op_manager.clone(), contract, tx)
            .await;
    finish_attempt(op_manager, contract, delegate, result)
}

/// Account for one finished restore subscribe. Split from the network call so
/// the hold accounting, which is where a leak or double release would live, is
/// testable without a network.
fn finish_attempt<E: std::fmt::Display>(
    op_manager: &Arc<OpManager>,
    contract: ContractInstanceId,
    delegate: &DelegateKey,
    result: Result<(), E>,
) -> Attempt {
    match result {
        Ok(()) => {
            // `add_local_client` is keyed on the instance id alone
            // (`ContractKey`'s Hash/Eq are instance-only), so an instance-only
            // key releases exactly the entry the subscribe created. Same
            // device as the live network path's fallback key.
            let key = ContractKey::from_id_and_code(contract, CodeHash::new([0u8; 32]));
            // `false` = a live re-subscribe recorded this node's obligation
            // while we were subscribing; ours was the extra refcount, and
            // `record_delegate_demand` has given it back.
            super::record_delegate_demand(op_manager, contract, delegate, key);
            // Removed while we were subscribing? Its release ran before our
            // record, so discharge ours now. `release_pair` removes the entry
            // atomically, so if the removal's release ran after our record it
            // already took it and this is a no-op: never released twice.
            if !delegate_subscriptions::is_subscribed(&contract, delegate) {
                delegate_interest::release_pair(&contract, delegate);
                return Attempt::Moot;
            }
            Attempt::Established
        }
        Err(err) => {
            tracing::debug!(%contract, %delegate, error = %err,
                "Restored delegate subscription: subscribe failed, will retry");
            Attempt::Retry
        }
    }
}

/// `true` if the node is shutting down.
///
/// `biased;` justification (per `.claude/rules/code-style.md`): shutdown wins a
/// tie with the timer so a stopping node exits instead of starting one more
/// attempt. Both arms are single-shot futures, so there is nothing to starve.
async fn sleep_or_shutdown(shutdown: &CancellationToken, wait: Duration) -> bool {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => true,
        _ = tokio::time::sleep(wait) => false,
    }
}

/// ±20% jitter, per `.claude/rules/code-style.md`, so nodes restarted together
/// (a release rollout) do not re-subscribe in lockstep.
fn jitter(d: Duration) -> Duration {
    d.mul_f64(GlobalRng::random_range(0.8f64..1.2f64))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Body of the first `async fn build(` in handler.rs, which is
    /// `NetworkContractHandler::build`, with comment lines removed so a
    /// commented-out call cannot satisfy the pin.
    fn network_handler_build_body() -> String {
        let src = include_str!("handler.rs");
        let start = src.find("async fn build(").expect("build() not found");
        let open = start + src[start..].find('{').expect("build() has no body");
        let mut depth = 0i32;
        let mut end = None;
        for (i, b) in src.as_bytes()[open..].iter().enumerate() {
            match b {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(open + i);
                        break;
                    }
                }
                _ => {}
            }
        }
        src[open..end.expect("unbalanced braces in build()")]
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Wiring pin: the restore must actually run at startup, and in the right
    /// place. After `rehydrate_local_hosting_interest` (so the hosted pairs it
    /// establishes locally already have hosting interest registered, which is
    /// why `establish_hosted_locally` sends no interest broadcast) and inside
    /// `build`, which returns before the event loop exists (so no delegate runs
    /// while its subscriptions are missing). The behavioural restart test in
    /// `delegate_notification_wasm_tests` proves `restore_from_storage` works;
    /// this proves the node calls it, and with the contract store's code
    /// lookup: the tests inject that lookup, so a constant there (`|_| None`
    /// sends every hosted pair back to the network) would pass all of them.
    ///
    /// Mutation-checked: deleting or commenting out either call, moving the
    /// restore above the rehydrate, or passing a constant lookup fails this
    /// test.
    #[test]
    fn network_handler_build_restores_delegate_subscriptions() {
        let body = network_handler_build_body();
        let rehydrate = body
            .find("rehydrate_local_hosting_interest()")
            .expect("build() must rehydrate local hosting interest");
        let restore = body
            .find("delegate_subscriptions::restore_from_storage(")
            .expect("build() must restore persisted delegate subscriptions (#5493)");
        let spawn = body
            .find("delegate_restore::spawn_reestablish(")
            .expect("build() must re-establish restored delegate subscriptions (#5493)");
        assert!(
            rehydrate < restore,
            "restore must run after the hosting cache/interest are rehydrated"
        );
        assert!(
            restore < spawn,
            "re-establish what was restored, after restoring it"
        );
        let call = &body[spawn..];
        let call = &call[..call.find(';').expect("spawn_reestablish call ends")];
        assert!(
            call.contains("executor.code_hash_from_id("),
            "spawn_reestablish must get the contract store's code lookup: {call}"
        );
    }

    /// A real `OpManager` in local mode, no network. Mirrors the fixture in
    /// `executor::pool_tests::delegate_notification_wasm_tests`.
    async fn op_manager(id: &str) -> (Arc<OpManager>, Box<dyn std::any::Any>) {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::executor::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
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

    fn pair(seed: u8) -> (ContractInstanceId, DelegateKey, ContractKey) {
        let mut id = [seed; 32];
        id[31] = 0xE7; // namespace away from other tests' ids
        let contract = ContractInstanceId::new(id);
        let delegate = DelegateKey::new([seed; 32], CodeHash::new([0xE7; 32]));
        let key = ContractKey::from_id_and_code(contract, CodeHash::new([0u8; 32]));
        (contract, delegate, key)
    }

    /// How many `add_local_client` refcounts `key` holds, by draining them.
    fn drain_local_clients(op: &OpManager, key: &ContractKey) -> usize {
        let mut n = 0;
        while op.interest_manager.has_local_interest(key) && n < 16 {
            op.interest_manager.remove_local_client(key);
            n += 1;
        }
        n
    }

    fn cleanup(contract: &ContractInstanceId, delegate: &DelegateKey) {
        delegate_interest::release_pair(contract, delegate);
        delegate_subscriptions::remove_delegate(
            delegate,
            delegate_subscriptions::Durability::InMemoryOnly,
        );
    }

    #[tokio::test]
    async fn a_pair_removed_since_boot_is_moot_and_takes_nothing() {
        let (op, _g) = op_manager("restore-moot").await;
        let (contract, delegate, key) = pair(1);
        assert_eq!(
            reestablish_one(&op, contract, &delegate).await,
            Attempt::Moot
        );
        assert_eq!(drain_local_clients(&op, &key), 0);
        assert!(!delegate_interest::holds(
            &contract,
            &delegate,
            op.node_identity
        ));
    }

    #[tokio::test]
    async fn a_pair_the_delegate_already_resubscribed_takes_no_second_refcount() {
        let (op, _g) = op_manager("restore-already-held").await;
        let (contract, delegate, key) = pair(2);
        delegate_subscriptions::subscribe(
            contract,
            &delegate,
            delegate_subscriptions::Durability::InMemoryOnly,
        );
        // The live path took its refcount and recorded it.
        op.interest_manager.add_local_client(&key);
        assert!(crate::contract::record_delegate_demand(
            &op, contract, &delegate, key
        ));
        assert_eq!(
            reestablish_one(&op, contract, &delegate).await,
            Attempt::Established
        );
        assert_eq!(
            drain_local_clients(&op, &key),
            1,
            "exactly the live path's one"
        );
        cleanup(&contract, &delegate);
    }

    /// A successful restore subscribe (which took one refcount) records exactly
    /// one hold, and the ordinary removal path gives that refcount back.
    #[tokio::test]
    async fn a_successful_restore_records_one_hold_that_removal_releases() {
        let (op, _g) = op_manager("restore-success").await;
        let (contract, delegate, key) = pair(3);
        delegate_subscriptions::subscribe(
            contract,
            &delegate,
            delegate_subscriptions::Durability::InMemoryOnly,
        );
        op.interest_manager.add_local_client(&key); // what the subscribe took
        assert_eq!(
            finish_attempt::<String>(&op, contract, &delegate, Ok(())),
            Attempt::Established
        );
        assert!(delegate_interest::holds(
            &contract,
            &delegate,
            op.node_identity
        ));
        assert!(
            op.ring.contract_in_use(&key),
            "a restored subscription is local demand exactly like a live one (#4669)"
        );
        // UnregisterDelegate's release path.
        delegate_interest::release_delegate(&delegate);
        assert!(
            !op.interest_manager.has_local_interest(&key),
            "the restored refcount must be released by the ordinary removal path"
        );
        assert!(
            !op.ring.contract_in_use(&key),
            "the ordinary removal path must release the restored local demand too"
        );
        cleanup(&contract, &delegate);
    }

    /// A live re-subscribe recorded the hold while the restore subscribe was in
    /// flight: the restore's refcount is the extra one and is given back.
    #[tokio::test]
    async fn a_restore_that_loses_the_race_gives_back_its_refcount() {
        let (op, _g) = op_manager("restore-race").await;
        let (contract, delegate, key) = pair(4);
        delegate_subscriptions::subscribe(
            contract,
            &delegate,
            delegate_subscriptions::Durability::InMemoryOnly,
        );
        op.interest_manager.add_local_client(&key); // live path's
        assert!(crate::contract::record_delegate_demand(
            &op, contract, &delegate, key
        ));
        op.interest_manager.add_local_client(&key); // restore's
        assert_eq!(
            finish_attempt::<String>(&op, contract, &delegate, Ok(())),
            Attempt::Established
        );
        // One hold, so ONE release must clear the local demand too: a restore
        // that kept its own hosting increment would leave the contract in use
        // after the only hold is gone.
        delegate_interest::release_pair(&contract, &delegate);
        assert!(
            !op.ring.contract_in_use(&key),
            "the losing restore must give back its local demand, not only its \
             interest refcount (#4669)"
        );
        op.interest_manager.add_local_client(&key); // re-take for the drain below
        assert_eq!(
            drain_local_clients(&op, &key),
            1,
            "one subscriber, one refcount"
        );
        cleanup(&contract, &delegate);
    }

    /// Removed (e.g. UnregisterDelegate) while the restore subscribe was in
    /// flight, so the removal's release found nothing: the restore discharges
    /// its own refcount rather than leaving demand nothing can retire.
    #[tokio::test]
    async fn a_restore_for_a_pair_removed_mid_flight_releases_its_refcount() {
        let (op, _g) = op_manager("restore-removed-mid-flight").await;
        let (contract, delegate, key) = pair(5);
        op.interest_manager.add_local_client(&key); // restore's
        assert_eq!(
            finish_attempt::<String>(&op, contract, &delegate, Ok(())),
            Attempt::Moot
        );
        assert!(!op.interest_manager.has_local_interest(&key));
        assert!(!delegate_interest::holds(
            &contract,
            &delegate,
            op.node_identity
        ));
    }

    #[tokio::test]
    async fn a_failed_restore_records_nothing_and_retries() {
        let (op, _g) = op_manager("restore-failed").await;
        let (contract, delegate, key) = pair(6);
        delegate_subscriptions::subscribe(
            contract,
            &delegate,
            delegate_subscriptions::Durability::InMemoryOnly,
        );
        assert_eq!(
            finish_attempt(&op, contract, &delegate, Err("no peers")),
            Attempt::Retry
        );
        assert!(!delegate_interest::holds(
            &contract,
            &delegate,
            op.node_identity
        ));
        assert_eq!(drain_local_clients(&op, &key), 0);
        cleanup(&contract, &delegate);
    }

    /// One delegate at its full cap cannot take the whole per-boot budget.
    #[test]
    fn selection_is_round_robin_across_delegates() {
        let heavy_a = DelegateKey::new([0xA1; 32], CodeHash::new([0xA1; 32]));
        let heavy_b = DelegateKey::new([0xB2; 32], CodeHash::new([0xB2; 32]));
        let light = DelegateKey::new([0xC3; 32], CodeHash::new([0xC3; 32]));
        let mut pairs = Vec::new();
        for i in 0..300u16 {
            let mut id = [0u8; 32];
            id[..2].copy_from_slice(&i.to_le_bytes());
            pairs.push((ContractInstanceId::new(id), heavy_a.clone()));
            id[2] = 1;
            pairs.push((ContractInstanceId::new(id), heavy_b.clone()));
        }
        for i in 0..5u16 {
            let mut id = [0xFF; 32];
            id[..2].copy_from_slice(&i.to_le_bytes());
            pairs.push((ContractInstanceId::new(id), light.clone()));
        }
        let selected = select_for_reestablish(pairs, 512);
        assert_eq!(selected.len(), 512);
        let count = |d: &DelegateKey| selected.iter().filter(|(_, k)| k == d).count();
        assert_eq!(count(&light), 5, "the light delegate must not be starved");
        assert!(count(&heavy_a).abs_diff(count(&heavy_b)) <= 1);
        // Under the cap, everything is selected.
        let small = select_for_reestablish(selected[..10].to_vec(), 512);
        assert_eq!(small.len(), 10);
    }

    #[test]
    fn jitter_stays_within_twenty_percent() {
        for _ in 0..1000 {
            let j = jitter(Duration::from_secs(100));
            assert!(j >= Duration::from_secs(80) && j <= Duration::from_secs(120));
        }
    }

    /// The delay schedule between rounds is finite and capped, so a
    /// permanently failing pair costs at most `MAX_ROUNDS` attempts per boot
    /// (the attempts' own duration is bounded by the subscribe driver).
    #[test]
    fn inter_round_delay_schedule_is_bounded() {
        let mut total = Duration::ZERO;
        for round in 0..MAX_ROUNDS {
            let delay = ROUND_BACKOFF.delay(round);
            assert!(delay <= MAX_ROUND_DELAY);
            total += delay;
        }
        assert_eq!(ROUND_BACKOFF.delay(0), FIRST_ATTEMPT_DELAY);
        assert!(total < Duration::from_secs(60 * 60), "schedule {total:?}");
    }

    /// A distinct `(contract, delegate, key)` for index `i`, for tests that need
    /// more pairs than `pair`'s single seed byte gives.
    fn indexed_pair(i: u16) -> (ContractInstanceId, DelegateKey, ContractKey) {
        let mut id = [0xA5; 32];
        id[0..2].copy_from_slice(&i.to_be_bytes());
        id[31] = 0xE8;
        let contract = ContractInstanceId::new(id);
        let delegate = DelegateKey::new(id, CodeHash::new([0xE8; 32]));
        let key = ContractKey::from_id_and_code(contract, CodeHash::new([0x11; 32]));
        (contract, delegate, key)
    }

    /// The contract store's code lookup for the `indexed_pair` keys: code held.
    fn code_held(_: &ContractInstanceId) -> Option<CodeHash> {
        Some(CodeHash::new([0x11; 32]))
    }

    fn host(op: &OpManager, key: &ContractKey) {
        let _ = op.ring.host_contract(
            *key,
            1024,
            crate::ring::AccessType::Put,
            crate::ring::HostingCause::Other,
        );
    }

    fn restore_pair(contract: ContractInstanceId, delegate: &DelegateKey) {
        delegate_subscriptions::subscribe(
            contract,
            delegate,
            delegate_subscriptions::Durability::InMemoryOnly,
        );
    }

    /// #6733 regression: a restored pair for a contract this node hosts ranks
    /// as local demand as soon as `spawn_reestablish` returns, which is before
    /// the event loop runs, exactly as a live subscribe to a hosted contract
    /// would. Before the fix it waited for a network subscribe (15 s at the
    /// earliest, often never), and its contract ranked as an unsubscribed copy
    /// in every eviction decision meanwhile.
    #[tokio::test(start_paused = true)]
    async fn a_restored_pair_for_a_hosted_contract_is_local_demand_when_spawn_returns() {
        let (op, _g) = op_manager("restore-hosted-local").await;
        let (contract, delegate, key) = indexed_pair(1);
        host(&op, &key);
        restore_pair(contract, &delegate);
        assert_eq!(op.ring.local_and_downstream_counts(&key), (0, 0));

        spawn_reestablish(op.clone(), vec![(contract, delegate.clone())], code_held);

        assert_eq!(op.ring.local_and_downstream_counts(&key), (1, 0));
        assert!(op.ring.contract_in_use(&key));
        // With no network subscribe from restore, the upstream subscription
        // comes from the renewal sweep, as after a live local subscribe.
        assert!(op.ring.contracts_needing_renewal().contains(&key));
        // The interest refcount a live subscribe takes, which the hold's
        // release gives back (nothing else registered interest here).
        assert!(op.interest_manager.has_local_interest(&key));
        assert!(delegate_interest::holds(
            &contract,
            &delegate,
            op.node_identity
        ));
        // The ordinary removal path gives all of it back.
        cleanup(&contract, &delegate);
        assert_eq!(op.ring.local_and_downstream_counts(&key), (0, 0));
        assert!(!op.ring.contract_in_use(&key));
        assert!(!op.interest_manager.has_local_interest(&key));
    }

    /// A pair whose contract is not hosted here has nothing to evict, and a
    /// live subscribe would go to the network for it: it is left to the task.
    #[tokio::test(start_paused = true)]
    async fn a_restored_pair_for_an_unhosted_contract_is_left_for_the_network() {
        let (op, _g) = op_manager("restore-unhosted").await;
        let (contract, delegate, key) = indexed_pair(2);
        restore_pair(contract, &delegate);
        let left = establish_hosted_locally(&op, vec![(contract, delegate.clone())], &code_held);
        assert_eq!(left, vec![(contract, delegate.clone())]);
        assert_eq!(op.ring.local_and_downstream_counts(&key), (0, 0));
        assert!(!delegate_interest::holds(
            &contract,
            &delegate,
            op.node_identity
        ));
        cleanup(&contract, &delegate);
    }

    /// A live subscribe refuses a banned contract even when it is held
    /// locally, so restore takes no local demand for one either.
    #[tokio::test(start_paused = true)]
    async fn a_restored_pair_for_a_banned_hosted_contract_takes_no_local_demand() {
        let (op, _g) = op_manager("restore-banned-hosted").await;
        let (contract, delegate, key) = indexed_pair(3);
        host(&op, &key);
        restore_pair(contract, &delegate);
        op.ring.contract_ban_list.ban(
            contract,
            tokio::time::Instant::now() + Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );
        let left = establish_hosted_locally(&op, vec![(contract, delegate.clone())], &code_held);
        assert_eq!(left.len(), 1, "left to reestablish_one, which refuses it");
        assert_eq!(op.ring.local_and_downstream_counts(&key), (0, 0));
        cleanup(&contract, &delegate);
    }

    /// A contract in the hosting cache whose state is not in the store is not
    /// held: a live subscribe would fetch it from the network, and local demand
    /// for it would rank a copy this node cannot serve above every unsubscribed
    /// one. The storage handle makes `contract_state_present` a real lookup; the
    /// other tests run without one, where it assumes present.
    #[cfg(feature = "redb")]
    #[tokio::test(start_paused = true)]
    async fn a_restored_pair_for_a_hosted_contract_without_state_is_left_for_the_network() {
        let (op, _g) = op_manager("restore-hosted-no-state").await;
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = crate::contract::storages::Storage::new(dir.path())
            .await
            .expect("storage");
        op.ring.set_hosting_storage(storage);
        let (contract, delegate, key) = indexed_pair(4);
        host(&op, &key);
        restore_pair(contract, &delegate);
        assert!(!op.ring.contract_state_present(&key));

        let left = establish_hosted_locally(&op, vec![(contract, delegate.clone())], &code_held);

        assert_eq!(left, vec![(contract, delegate.clone())]);
        assert_eq!(op.ring.local_and_downstream_counts(&key), (0, 0));
        assert!(!op.interest_manager.has_local_interest(&key));
        cleanup(&contract, &delegate);
    }

    /// What #6733 is for, asserted on the eviction itself rather than on its
    /// inputs: with room for one unsubscribed copy, a hosted contract with a
    /// restored delegate subscription is not counted against it, so the sweep
    /// sheds nothing. Without the local step both copies are Tier 0, one over
    /// the bound, and the sweep sheds one (the older, the restored room).
    #[tokio::test(start_paused = true)]
    async fn the_sweep_does_not_shed_a_hosted_contract_with_a_restored_subscription() {
        let (op, _g) = op_manager("restore-hosted-sweep").await;
        let (room, delegate, room_key) = indexed_pair(5);
        let (_, _, other_key) = indexed_pair(6);
        host(&op, &room_key);
        host(&op, &other_key);
        restore_pair(room, &delegate);
        op.ring.configure_tier0_count_cap_for_test(1, false);

        spawn_reestablish(op.clone(), vec![(room, delegate.clone())], code_held);
        assert_eq!(op.ring.local_and_downstream_counts(&room_key), (1, 0));
        let swept = op.ring.sweep_expired_hosting();

        assert!(
            swept.expired.is_empty(),
            "nothing is over the Tier-0 bound: {:?}",
            swept.expired
        );
        assert!(op.ring.is_hosting_contract(&room_key));
        assert!(op.ring.is_hosting_contract(&other_key));
        cleanup(&room, &delegate);
    }

    /// The control for the test above: the same two copies and bound, with the
    /// restored pair never established, and the sweep does shed one. Without
    /// this the test above could pass because the bound does not bind here.
    #[tokio::test(start_paused = true)]
    async fn without_the_restored_subscription_the_same_sweep_sheds_one() {
        let (op, _g) = op_manager("restore-hosted-sweep-control").await;
        let (_, _, room_key) = indexed_pair(7);
        let (_, _, other_key) = indexed_pair(8);
        host(&op, &room_key);
        host(&op, &other_key);
        op.ring.configure_tier0_count_cap_for_test(1, false);

        let swept = op.ring.sweep_expired_hosting();

        assert_eq!(swept.expired.len(), 1, "{:?}", swept.expired);
    }

    /// A cached key whose code the contract store does not hold (the #4978
    /// fallback hash) is not held: the live arm's `lookup_key` would miss and
    /// go to the network, which fetches the code.
    #[tokio::test(start_paused = true)]
    async fn a_restored_pair_for_a_hosted_contract_without_code_is_left_for_the_network() {
        let (op, _g) = op_manager("restore-hosted-no-code").await;
        let (contract, delegate, key) = indexed_pair(9);
        host(&op, &key);
        restore_pair(contract, &delegate);

        let left = establish_hosted_locally(&op, vec![(contract, delegate.clone())], &|_| None);
        assert_eq!(left, vec![(contract, delegate.clone())]);
        // A code row under another hash than the cached key's is a miss too.
        let other = CodeHash::new([0x22; 32]);
        let left = establish_hosted_locally(&op, left, &|_| Some(other));
        assert_eq!(left, vec![(contract, delegate.clone())]);
        assert_eq!(op.ring.local_and_downstream_counts(&key), (0, 0));
        cleanup(&contract, &delegate);
    }

    /// The per-boot cap paces network subscribes; a hosted pair takes none, so
    /// every hosted pair is established, however many there are. Through
    /// `spawn_reestablish`, so applying the cap before the local step fails it.
    #[tokio::test(start_paused = true)]
    async fn every_hosted_pair_is_established_past_the_network_cap() {
        let (op, _g) = op_manager("restore-hosted-past-cap").await;
        let n = u16::try_from(MAX_REESTABLISH_PER_STARTUP + 8).unwrap();
        let pairs: Vec<_> = (100..100 + n).map(indexed_pair).collect();
        for (contract, delegate, key) in &pairs {
            host(&op, key);
            restore_pair(*contract, delegate);
        }
        spawn_reestablish(
            op.clone(),
            pairs.iter().map(|(c, d, _)| (*c, d.clone())).collect(),
            code_held,
        );
        for (contract, delegate, key) in &pairs {
            assert_eq!(op.ring.local_and_downstream_counts(key), (1, 0));
            cleanup(contract, delegate);
        }
    }
}
