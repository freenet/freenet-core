//! Interest a delegate subscription took, and the obligation to give it back
//! (#5542).
//!
//! # Why this exists
//!
//! Before #5542 the V1 delegate SUBSCRIBE arm inserted into the subscription
//! registry ([`super::delegate_subscriptions`]) and did nothing else. The
//! registry is a set, so a re-subscribe was idempotent for free and there was
//! no accounting to get wrong.
//!
//! #5542 routes a subscribe for a contract this node does not hold through
//! `run_executor_subscribe`, which ends in
//! `InterestManager::add_local_client` — a per-CONTRACT **refcount**, taking no
//! client id, explicitly non-idempotent. That is the demand registration the
//! feature needs: without it the contract is evicted out from under the
//! subscription. But it introduced an asymmetry, because **nothing on any
//! delegate path can decrement it**. The only decrement outside
//! `ring/interest.rs` is driven by `remove_client_from_all_subscriptions`
//! on a WebSocket `Disconnect`, keyed by `ClientId`, and a delegate has no
//! `ClientId` in this tree.
//!
//! The plain happy path was never the problem: a delegate subscription is
//! permanent, so a permanent local interest matching it is what we want. What
//! was missing is that subscription **removal** was not wired to interest
//! **release**, and three routine paths drop a delegate subscription —
//! `UnregisterDelegate`, contract removal, and notification-channel-closed
//! cleanup. `UnregisterDelegate` is an everyday operation, not an edge case.
//! Left unwired, `local_interests` never returns to zero for that contract and
//! `cleanup_contract_if_no_interest` never fires: demand nothing can retire, on
//! the interest path #5467 exists to make trustworthy.
//!
//! Since #4669 a hold also carries the HOSTING half of the demand: the hold is
//! recorded by `contract::record_delegate_demand`, which registers the
//! subscription as a local subscriber in `HostingManager` (so it counts in
//! `contract_in_use` and the eviction ranking exactly like a WebSocket
//! client), and the release closure gives both halves back.
//!
//! # Shape, and why it is this one
//!
//! Each hold is **self-discharging**: it stores the `ContractKey` to release
//! and a type-erased closure that performs the release. Two consequences, both
//! deliberate:
//!
//! * **No `crate::ring` dependency here.** The removal sites live in
//!   `wasm_runtime`, `InterestManager` lives in `ring`, and the closure is
//!   built where an `OpManager` is already in hand.
//! * **Per-node, not process-global behaviour.** The map itself is a global,
//!   matching the registry it shadows, but each hold carries ITS OWN node's
//!   release closure. A single global callback bound to one node's `OpManager`
//!   would release the wrong node's interest under the in-process multi-node
//!   test harness, where these globals are already shared (#4824).
//!
//! The closure captures `Weak<InterestManager>` and `Weak<Ring>` directly
//! (both `Arc`-shared across `OpManager::clone()`), so a hold never keeps a
//! shut-down node alive and cannot be invalidated by a dropped transient
//! `Arc<OpManager>` wrapper; a hold that cannot upgrade has nothing left to
//! release and is simply dropped.
//!
//! # What is recorded, and what deliberately is not
//!
//! **Only acquisitions this node actually made.** A subscribe answered from the
//! local store takes no refcount — it only inserts the registry hook. So this map is a strict subset of the subscription registry, keyed by
//! the same pair, and releasing is driven from HERE rather than from the
//! registry. That is what makes over-release impossible: an entry exists if and
//! only if `add_local_client` ran for that pair, so a decrement can never fall
//! on interest some other subscriber holds — which would be strictly worse than
//! the leak it was trying to fix.
//!
//! This is not a mirror of the subscription set that has to be kept in step
//! with it; it is a record of outstanding obligations, and it may legitimately
//! be smaller. Anything that removes a subscription may call the release
//! functions unconditionally: a pair with no hold is a no-op.

use std::sync::Arc;

use dashmap::DashMap;
use freenet_stdlib::prelude::{ContractInstanceId, ContractKey, DelegateKey};

/// Performs the actual `InterestManager::remove_local_client`, and releases the
/// hosting-side local demand registered with the hold
/// (`Ring::remove_delegate_subscription`, #4669); see
/// `contract::delegate_interest_release_closure`. Type-erased so this module
/// needs no `crate::ring` or `crate::node` dependency.
pub type InterestRelease = Arc<dyn Fn(&ContractKey) + Send + Sync>;

/// Releases SEVERAL holds of one node as a single hosting event (#6745): the
/// same two halves as [`InterestRelease`] for every key, but the hosting side
/// treats them as a batch (one Tier-0 ceiling hold for the whole set, not one
/// per contract). Used by [`release_delegate`], which discharges up to
/// `MAX_CONTRACT_SUBSCRIPTIONS_PER_DELEGATE` holds in a row; see
/// `contract::delegate_interest_batch_release_closure`.
pub type InterestBatchRelease = Arc<dyn Fn(&[ContractKey]) + Send + Sync>;

struct Hold {
    key: ContractKey,
    release: InterestRelease,
    /// Batch form of `release`, if the recorder supplied one. A hold without
    /// it is discharged one at a time.
    batch_release: Option<InterestBatchRelease>,
}

/// In-process identity of the node that took a hold (#5542 findings M3/F4 and
/// C): `OpManager::node_identity`, a monotonic per-process counter.
///
/// The hold map is process-global, so "which node" has to be represented
/// explicitly, and it means exactly "which `OpManager` instance". In production
/// there is only ever one; it earns its place in the in-process multi-node
/// harness, which is the environment this module's per-hold-closure design was
/// written for in the first place.
///
/// NOT the `Arc<OpManager>` address, which was the first implementation and is
/// unsound here. `OpManager` has no `Drop`, and glibc's tcache reuses freed
/// allocations LIFO, so a second `OpManager` can land on a dropped one's
/// address and inherit its identity — its `record` is then discarded as a
/// duplicate and its refcount leaks. Reachable under `cargo test`, which does
/// not use the binary's jemalloc.
pub(crate) type NodeIdentity = usize;

/// Outstanding local-interest refcounts taken on behalf of delegate
/// subscriptions, keyed by the `(contract, delegate)` pair, with one hold per
/// NODE that took one.
///
/// The per-node split is load-bearing and was missing. With a single `Hold` per
/// pair, `record`'s `or_insert` silently discarded a second node's obligation
/// when two nodes in one process subscribed the same delegate to the same
/// contract: both incremented their own `InterestManager`, one hold existed, so
/// release discharged one and leaked the other permanently. The module already
/// argued that per-node behaviour matters here — it is why each hold carries its
/// own release closure rather than a single global callback — but the storage
/// did not carry that intent.
///
/// THE OUTER KEY STAYS THE PAIR, deliberately, and this is a compatibility
/// constraint rather than a style choice. Every release path in the tree
/// discharges by `(contract, delegate)` — including the per-delegate
/// subscription cap's eviction path on #5623, which looks a pair up here
/// directly. Moving the node into the KEY would make those lookups miss, and a
/// miss here is a silent no-op by design, so the cap would leak again through
/// exactly the door it closed. Putting the node in the VALUE keeps every
/// pair-keyed lookup total: remove the pair and every node's hold for it is
/// discharged.
type HoldMap =
    DashMap<(ContractInstanceId, DelegateKey), std::collections::HashMap<NodeIdentity, Hold>>;

static DELEGATE_INTEREST_HOLDS: std::sync::LazyLock<HoldMap> =
    std::sync::LazyLock::new(crate::util::compact_dashmap);

fn record_batched_in(
    holds_map: &HoldMap,
    contract: ContractInstanceId,
    delegate: DelegateKey,
    key: ContractKey,
    release: InterestRelease,
    batch_release: Option<InterestBatchRelease>,
    node: NodeIdentity,
) -> bool {
    let mut holds = holds_map.entry((contract, delegate)).or_default();
    match holds.entry(node) {
        std::collections::hash_map::Entry::Occupied(_) => false,
        std::collections::hash_map::Entry::Vacant(slot) => {
            slot.insert(Hold {
                key,
                release,
                batch_release,
            });
            true
        }
    }
}

/// Record that one local-interest refcount was taken for
/// `(contract, delegate)`, and how to give it back, with an optional batch
/// form (`batch_release`) so [`release_delegate`] can release all of a node's
/// holds for one delegate as a single hosting event (#6745).
///
/// Idempotent per (pair, node): recording twice for the SAME node keeps ONE
/// obligation, matching that caller's own guarantee that it increments at most
/// once per pair (the `already_subscribed` gate plus the in-round
/// de-duplication). A DIFFERENT node recording the same pair gets its own
/// obligation, because it took its own refcount on its own `InterestManager`:
/// collapsing the two is how the second one leaked. If that guarantee were ever
/// broken, holding one obligation for two increments leaks, which is the safe
/// direction, since the alternative is releasing interest that was never taken.
///
/// Returns `true` if this call recorded a NEW obligation, `false` if this node
/// already held one for the pair. Since #5493 a `false` is reachable: the
/// boot-time restore (`contract::delegate_restore`) takes and records a
/// refcount off-loop, and a live re-subscribe from the delegate can take its
/// own in the same window. On a hosted node two users' runs of one delegate can
/// also subscribe to the same contract at once. A caller that sees `false` holds a refcount no hold
/// accounts for and must give it back, or it leaks.
///
/// `batch_release` (when `Some`) must do exactly what `release` does for each
/// key, and all `batch_release` closures recorded under the same `NodeIdentity`
/// must be interchangeable with the same lifetime (since [`release_delegate`]
/// invokes one `batch_release` closure per node with all of that node's batched
/// keys).
pub(crate) fn record_batched(
    contract: ContractInstanceId,
    delegate: DelegateKey,
    key: ContractKey,
    release: InterestRelease,
    batch_release: Option<InterestBatchRelease>,
    node: NodeIdentity,
) -> bool {
    record_batched_in(
        &DELEGATE_INTEREST_HOLDS,
        contract,
        delegate,
        key,
        release,
        batch_release,
        node,
    )
}

/// Test-only shorthand for [`record_batched`] without a batch release closure.
#[cfg(test)]
pub(crate) fn record(
    contract: ContractInstanceId,
    delegate: DelegateKey,
    key: ContractKey,
    release: InterestRelease,
    node: NodeIdentity,
) -> bool {
    record_batched(contract, delegate, key, release, None, node)
}

/// Whether THIS node already holds an interest obligation for
/// `(contract, delegate)` (#5542, Codex P2).
///
/// The subscription registry is process-global and
/// carries no node identity, so asking it "is this delegate already subscribed"
/// answers for the PROCESS, not for this node. In an in-process multi-node run
/// the second node to subscribe the same delegate to the same contract sees the
/// first node's entry, short-circuits, and returns `Ok(())` without taking its
/// own local-interest refcount or establishing its own network subscription —
/// the first-arrival process-global pattern `testing.md` describes.
///
/// This map IS node-keyed, so it can answer the per-node question. It is the
/// right source for the idempotency gate for the same reason it was the right
/// source for release: an entry exists if and only if THIS node actually took
/// the refcount.
pub(crate) fn holds(
    contract: &ContractInstanceId,
    delegate: &DelegateKey,
    node: NodeIdentity,
) -> bool {
    DELEGATE_INTEREST_HOLDS
        .get(&(*contract, delegate.clone()))
        .is_some_and(|holds| holds.contains_key(&node))
}

fn release_delegate_from(holds_map: &HoldMap, delegate: &DelegateKey) {
    // Collect first: `retain` holds shard locks, and a release closure reaches
    // into `InterestManager`, which takes its own locks. Doing that under a
    // DashMap shard guard is how lock-order inversions get built.
    let mut discharged = Vec::new();
    holds_map.retain(|(_, holder), holds| {
        if holder == delegate {
            discharged.extend(
                std::mem::take(holds)
                    .into_iter()
                    .map(|(node, hold)| (node, hold.key, hold.release, hold.batch_release)),
            );
            false
        } else {
            true
        }
    });
    // This is a batch for hosting purposes (#6745): up to
    // `MAX_CONTRACT_SUBSCRIPTIONS_PER_DELEGATE` contracts drop out of local
    // demand together, so each node's holds go back in ONE batch call, which
    // lets the hosting manager hold its Tier-0 ceiling once. Holds that
    // carry no batch form are released one at a time.
    let mut batches: std::collections::BTreeMap<
        NodeIdentity,
        (InterestBatchRelease, Vec<ContractKey>),
    > = std::collections::BTreeMap::new();
    let mut singles = Vec::new();
    for (node, key, release, batch_release) in discharged {
        match batch_release {
            Some(batch) => batches
                .entry(node)
                .or_insert_with(|| (batch, Vec::new()))
                .1
                .push(key),
            None => singles.push((node, key, release)),
        }
    }
    for (batch, mut keys) in batches.into_values() {
        keys.sort_by(|a, b| a.id().as_bytes().cmp(b.id().as_bytes()));
        batch(&keys);
    }
    singles.sort_by(|(n1, k1, _), (n2, k2, _)| {
        n1.cmp(n2)
            .then_with(|| k1.id().as_bytes().cmp(k2.id().as_bytes()))
    });
    for (_, key, release) in singles {
        release(&key);
    }
}

/// Release every hold taken for `delegate`, across all contracts.
///
/// Called from `UnregisterDelegate`, which drops the delegate from every
/// subscription entry.
pub(crate) fn release_delegate(delegate: &DelegateKey) {
    release_delegate_from(&DELEGATE_INTEREST_HOLDS, delegate);
}

/// Release the hold taken for exactly ONE `(contract, delegate)` pair, leaving
/// every other delegate's hold on that contract and every other hold of that
/// delegate alone.
///
/// The two functions above discharge a whole delegate or a whole contract,
/// which is right for the three sites that drop subscriptions in bulk
/// (`UnregisterDelegate`, contract removal, channel-closed cleanup). Neither
/// fits a drop of a SINGLE pair: `release_delegate` would discharge holds on
/// contracts the delegate still subscribes to, and `release_contract` would
/// discharge holds belonging to OTHER delegates — over-release, which is
/// strictly worse than the leak, because the decrement falls on interest a real
/// subscriber holds.
///
/// The caller is the per-delegate subscription cap: when a delegate at its cap
/// admits a new contract, the coldest subscription is evicted, and the refcount
/// that subscription took has to come back with it. Without this, an evicted
/// pair's `add_local_client` stands forever, `local_interests` never returns to
/// zero and `cleanup_contract_if_no_interest` never fires — the leak this
/// module exists to close, arriving through a door it did not have when it was
/// written.
///
/// A no-op for a pair holding nothing, exactly like the other two: most pairs
/// take no refcount at all (a subscribe answered from the local store).
pub(crate) fn release_pair(contract: &ContractInstanceId, delegate: &DelegateKey) {
    // Remove first and release afterwards, outside the shard guard: a release
    // closure reaches into `InterestManager`, which takes its own locks, and
    // doing that under a DashMap guard is how lock-order inversions get built.
    // `remove` hands back the owned entry, so the guard is gone by the time the
    // closure runs.
    // EVERY node's hold under this pair, not the first. The value is a map
    // keyed by node identity (#5542 M3), because two nodes in an in-process run
    // each take their own refcount on their own `InterestManager`. Discharging
    // one and dropping the entry would leave the other's interest standing with
    // nothing left to release it, which is the leak this whole module exists to
    // close, reintroduced by an eviction. #5615's
    // `a_pair_keyed_lookup_discharges_every_node_holding_it` pins the same
    // property from the other side.
    let Some((_, holds)) = DELEGATE_INTEREST_HOLDS.remove(&(*contract, delegate.clone())) else {
        return;
    };
    for hold in holds.into_values() {
        (hold.release)(&hold.key);
    }
}

/// Release every hold taken for `contract`, across all delegates.
///
/// Called from contract removal and from notification-channel-closed cleanup,
/// both of which drop every delegate subscription for one contract.
pub(crate) fn release_contract(contract: &ContractInstanceId) {
    let mut discharged = Vec::new();
    DELEGATE_INTEREST_HOLDS.retain(|(id, _), holds| {
        if id == contract {
            discharged.extend(holds.values().map(|hold| (hold.key, hold.release.clone())));
            false
        } else {
            true
        }
    });
    for (key, release) in discharged {
        release(&key);
    }
}

/// Release every hold THIS node took for `contract`, across all delegates,
/// leaving other nodes' holds alone (#4669).
///
/// Called when subscriber-primary eviction sheds a contract a delegate on this
/// node is subscribed to (`operations::sync_interest_for_evicted_in_use`). The
/// eviction is per-node, so the release must be too: [`release_contract`]
/// would also discharge holds other in-process nodes took on their own
/// `InterestManager`s, for a contract they did not evict.
///
/// Only the demand is given back here; the subscription-registry entry is not
/// touched. What happens to it next depends on the reclamation that follows:
/// normally `ContractStore::remove_contract` reclaims the contract and removes
/// the in-memory registry entry, so the delegate is silently unsubscribed until
/// the next boot restores its persisted row. If the contract is re-hosted
/// before reclamation runs, the entry survives and the delegate keeps being
/// notified, but with no hold it counts as zero demand until it re-subscribes.
/// Either way the delegate is not told, the same last-resort outcome a
/// WebSocket client's subscription has on this path.
pub(crate) fn release_contract_for_node(contract: &ContractInstanceId, node: NodeIdentity) {
    let mut discharged = Vec::new();
    DELEGATE_INTEREST_HOLDS.retain(|(id, _), holds| {
        if id == contract {
            if let Some(hold) = holds.remove(&node) {
                discharged.push((hold.key, hold.release));
            }
            !holds.is_empty()
        } else {
            true
        }
    });
    for (key, release) in discharged {
        release(&key);
    }
}

#[cfg(test)]
mod tests {
    //! ISOLATION CONTRACT for anything added here: `DELEGATE_INTEREST_HOLDS` is
    //! a process global and `cargo test` runs these in parallel, so a test must
    //! (a) use key bytes no sibling uses, and (b) NEVER clear the map or assert
    //! on its total size. An earlier version of these tests ended with
    //! `DELEGATE_INTEREST_HOLDS.clear()`, which wiped siblings' entries
    //! mid-run and made all three fail against correct code. Assert on the
    //! specific pairs you created.
    use super::*;
    use freenet_stdlib::prelude::CodeHash;
    use std::sync::Mutex;

    fn key(byte: u8) -> ContractKey {
        ContractKey::from_id_and_code(
            ContractInstanceId::new([byte; 32]),
            CodeHash::new([byte; 32]),
        )
    }

    fn delegate(byte: u8) -> DelegateKey {
        DelegateKey::new([byte; 32], CodeHash::new([byte; 32]))
    }

    /// Two distinct in-process node identities. In production there is only
    /// ever one; these stand for two `OpManager`s in one test process.
    const NODE_A: NodeIdentity = 0xA;
    const NODE_B: NodeIdentity = 0xB;

    /// A release closure must run with NO `DELEGATE_INTEREST_HOLDS` shard lock
    /// held — the collect-first discipline in `release_delegate` and
    /// `release_contract` (#5542 WARNING 4).
    ///
    /// Those functions collect the holds inside `retain` and invoke the release
    /// closures AFTER it returns, because `retain` holds a shard write lock and
    /// a release closure reaches into `InterestManager`, which takes its own
    /// locks. Calling out under a shard guard is how lock-order inversions get
    /// built. The comment saying so was load-bearing and had no counterfactual:
    /// the existing tests use a closure that only pushes to a `Vec`, so they
    /// pass identically whether `release(&key)` sits inside the `retain` body or
    /// after it.
    ///
    /// This closes that by having both the single and batch release closures
    /// probe a private hold map they were released from. Using a private
    /// `HoldMap` avoids spurious `Locked` results from parallel tests calling
    /// `retain` on the process-global map, while `try_get` reports `Locked`
    /// rather than blocking so moving either call back inside `retain` makes
    /// this FAIL deterministically rather than deadlock.
    #[test]
    fn a_release_closure_runs_with_no_shard_lock_held() {
        let map: Arc<HoldMap> = Arc::new(crate::util::compact_dashmap());
        let d = delegate(180);
        let k_single = key(181);
        let k_batch = key(182);
        let single_pair = (*k_single.id(), d.clone());
        let batch_pair = (*k_batch.id(), d.clone());
        let single_saw_absent: Arc<Mutex<Option<bool>>> = Default::default();
        let batch_saw_absent: Arc<Mutex<Option<bool>>> = Default::default();

        let single_map = map.clone();
        let single_probe = single_saw_absent.clone();
        let release: InterestRelease = Arc::new(move |_k: &ContractKey| {
            // Same shard as the entry being released, since it is the same key.
            let absent = matches!(
                single_map.try_get(&single_pair),
                dashmap::try_result::TryResult::Absent
            );
            *single_probe.lock().unwrap() = Some(absent);
        });
        let batch_map = map.clone();
        let batch_probe = batch_saw_absent.clone();
        let batch_release: InterestBatchRelease = Arc::new(move |_ks: &[ContractKey]| {
            let absent = matches!(
                batch_map.try_get(&batch_pair),
                dashmap::try_result::TryResult::Absent
            );
            *batch_probe.lock().unwrap() = Some(absent);
        });
        assert!(record_batched_in(
            &map,
            *k_single.id(),
            d.clone(),
            k_single,
            release.clone(),
            None,
            NODE_A,
        ));
        assert!(record_batched_in(
            &map,
            *k_batch.id(),
            d.clone(),
            k_batch,
            release,
            Some(batch_release),
            NODE_A,
        ));

        release_delegate_from(&map, &d);

        assert_eq!(
            *single_saw_absent.lock().unwrap(),
            Some(true),
            "the single release closure must run AFTER `retain` has removed the \
             entry and released its shard lock. `Some(false)` means it saw the \
             shard locked or the entry still present; `None` means the closure \
             never ran and this test proved nothing"
        );
        assert_eq!(
            *batch_saw_absent.lock().unwrap(),
            Some(true),
            "the batch release closure must run AFTER `retain` has removed the \
             entry and released its shard lock"
        );
    }

    /// A pair-keyed lookup must find EVERY node's hold for that pair.
    ///
    /// This is the compatibility constraint the per-delegate subscription cap
    /// (#5623) depends on: its eviction path discharges by `(contract,
    /// delegate)`. If the node identity moved into the KEY, that lookup would
    /// miss — and a miss here is a silent no-op by design, so the cap would leak
    /// again through the door it just closed. Pinned so a future refactor that
    /// re-keys this map fails here rather than in another PR's runtime.
    #[test]
    fn a_pair_keyed_lookup_discharges_every_node_holding_it() {
        let (release_a, seen_a) = recorder();
        let (release_b, seen_b) = recorder();
        let d = delegate(250);
        let k = key(251);
        record(*k.id(), d.clone(), k, release_a, NODE_A);
        record(*k.id(), d.clone(), k, release_b, NODE_B);

        assert!(
            DELEGATE_INTEREST_HOLDS.contains_key(&(*k.id(), d.clone())),
            "the pair itself must be the key, so a pair-keyed release path finds it"
        );

        release_contract(k.id());

        assert_eq!(seen_a.lock().unwrap().len(), 1);
        assert_eq!(
            seen_b.lock().unwrap().len(),
            1,
            "removing the pair must discharge every node's hold under it"
        );
    }

    /// Subscriber-primary eviction is per node, so its release must be too
    /// (#4669): `release_contract_for_node` discharges every hold THIS node has
    /// on the contract, across delegates, and leaves another node's hold on the
    /// same pair, and this node's holds on other contracts, standing.
    #[test]
    fn releasing_a_contract_for_one_node_leaves_other_nodes_holds() {
        let (release_a, seen_a) = recorder();
        let (release_b, seen_b) = recorder();
        let d1 = delegate(184);
        let d2 = delegate(185);
        let k = key(186);
        let elsewhere = key(187);
        record(*k.id(), d1.clone(), k, release_a.clone(), NODE_A);
        record(*k.id(), d2.clone(), k, release_a.clone(), NODE_A);
        record(*elsewhere.id(), d1.clone(), elsewhere, release_a, NODE_A);
        record(*k.id(), d1.clone(), k, release_b, NODE_B);

        release_contract_for_node(k.id(), NODE_A);

        assert_eq!(
            *seen_a.lock().unwrap(),
            vec![k, k],
            "both of node A's holds on the contract are released, and its hold \
             on another contract is not"
        );
        assert!(seen_b.lock().unwrap().is_empty());
        assert!(!holds(k.id(), &d1, NODE_A));
        assert!(!holds(k.id(), &d2, NODE_A));
        assert!(holds(k.id(), &d1, NODE_B), "node B's hold must survive");
        assert!(holds(elsewhere.id(), &d1, NODE_A));
        release_delegate(&d1);
        release_delegate(&d2);
    }

    /// Two NODES in one process, subscribing the same delegate to the same
    /// contract, each hold their own obligation (#5542 finding M3/F4).
    ///
    /// Keyed on `(contract, delegate)` alone, `record`'s `or_insert` made the
    /// second node's call a silent no-op. Both nodes had incremented their own
    /// `InterestManager`, one hold existed, so release discharged one node's
    /// refcount and leaked the other's permanently. Exposure is the in-process
    /// multi-node harness — which is exactly the environment this module's
    /// per-hold release closure was designed for, so the key had to carry the
    /// same intent the closure already did.
    #[test]
    fn two_nodes_holding_the_same_pair_each_keep_their_obligation() {
        let (release_a, seen_a) = recorder();
        let (release_b, seen_b) = recorder();
        let d = delegate(240);
        let k = key(241);

        record(*k.id(), d.clone(), k, release_a, NODE_A);
        record(*k.id(), d.clone(), k, release_b, NODE_B);

        release_delegate(&d);

        assert_eq!(
            seen_a.lock().unwrap().len(),
            1,
            "node A's refcount must be released"
        );
        assert_eq!(
            seen_b.lock().unwrap().len(),
            1,
            "node B took its own refcount on its own InterestManager, so it must \
             get its own release; collapsing the two leaks whichever recorded \
             second"
        );
    }

    /// The three sites that DROP a delegate subscription must each release the
    /// interest it held. The module tests above prove the mechanism; these
    /// prove it is actually reached, which is the half that silently rots — a
    /// release function nobody calls is indistinguishable from the leak it was
    /// written to close.
    ///
    /// Source-level rather than behavioural because two of the three sites sit
    /// inside `UnregisterDelegate` / notification-dispatch paths that need a
    /// live executor and a live notification channel to reach. If you make
    /// those reachable in a unit test, replace these.
    ///
    /// TWO VACUITY TRAPS this pin walked into and now avoids, both of which
    /// `contract.rs`'s pin helpers were written for after the same defects
    /// shipped there (#5450 and the #5554-era pins):
    ///
    /// * **A commented-out call is still text.** Without stripping comments a
    ///   scrape cannot tell `foo();` from `// foo();`, so it stays green over a
    ///   call that no longer runs — and commenting a line out is exactly what
    ///   someone does while debugging, which is precisely when the pin is the
    ///   only thing still watching.
    /// * **An unbounded search passes if the call merely MOVES.** Searching a
    ///   whole file, or the entire suffix after a match arm's opener, is
    ///   satisfied by the call existing anywhere later in the file — including
    ///   in a function that never runs on this path. Each search is now bounded
    ///   to the region that has to contain it.
    #[test]
    fn every_subscription_removal_site_releases_its_interest() {
        /// Comment-stripped text between `start` and the next `end` after it.
        /// Panics rather than returning empty if either anchor is missing, so a
        /// rename fails the pin loudly instead of vacuously passing it.
        fn region(src: &str, start: &str, end: &str) -> String {
            let stripped = crate::contract::source_pin_util::strip_comments(src);
            let from = stripped
                .find(start)
                .unwrap_or_else(|| panic!("anchor `{start}` must exist"));
            let rest = &stripped[from + start.len()..];
            let to = rest
                .find(end)
                .unwrap_or_else(|| panic!("closing anchor `{end}` must follow `{start}`"));
            rest[..to].to_string()
        }

        // `UnregisterDelegate` — an ORDINARY operation, not an edge case.
        // Bounded to that match arm: the next arm's opener ends it.
        let unregister = region(
            include_str!("../contract/executor/runtime/delegates.rs"),
            "DelegateRequest::UnregisterDelegate(key) => {",
            "DelegateRequest::ApplicationMessages {",
        );
        assert!(
            unregister.contains("delegate_interest::release_delegate(&key)"),
            "UnregisterDelegate drops the delegate from every subscription entry, \
             so it must also give back the local interest those subscriptions \
             took; without it `local_interests` never returns to zero and \
             `cleanup_contract_if_no_interest` never fires (#5542)"
        );

        // Contract removal, bounded to `ContractStore::remove_contract`.
        let remove_contract = region(
            include_str!("contract_store.rs"),
            "pub fn remove_contract(&mut self, key: &ContractKey) -> RuntimeResult<Option<CodeHash>> {",
            "\n    pub fn ",
        );
        assert!(
            remove_contract.contains("delegate_interest::release_contract(key.id())"),
            "removing a contract drops its delegate subscriptions, so it must \
             release the interest they took (#5542)"
        );

        // The simulation/mock backend must agree with the production store, or
        // a simulation models a node that behaves differently from the shipped
        // one. It diverged from #3251 until #5542 found it.
        let in_memory_remove = region(
            include_str!("simulation_runtime.rs"),
            "pub fn remove_contract(&self, key: &ContractKey) -> Result<(), anyhow::Error> {",
            "\n    pub fn ",
        );
        assert!(
            in_memory_remove.contains("delegate_interest::release_contract(key.id())"),
            "`InMemoryContractStore::remove_contract` must release delegate \
             interest exactly as the production `ContractStore` does; a backend \
             that diverges here makes every simulation model a node that behaves \
             differently from the one that ships (#5542)"
        );

        // Notification-channel-closed cleanup, bounded to its own function.
        let notify = region(
            include_str!("../contract/executor/runtime/executor_impl.rs"),
            "fn send_delegate_contract_notifications(&self, key: &ContractKey, new_state: &WrappedState) {",
            "async fn fetch_related_for_validation(",
        );
        assert!(
            notify.contains("delegate_interest::release_contract(&instance_id)"),
            "channel-closed cleanup removes every subscription for the contract, \
             so it must release the interest they took (#5542)"
        );
    }

    /// The obligation must be RECORDED where the refcount is taken, or the
    /// release sites above have nothing to discharge and the whole mechanism is
    /// inert while looking present.
    #[test]
    fn the_subscribe_path_records_the_obligation_it_incurs() {
        let contract =
            crate::contract::source_pin_util::strip_comments(include_str!("../contract.rs"));
        let body = contract
            .split("fn apply_resolved_contract_op<CH>(")
            .nth(1)
            .expect("apply_resolved_contract_op must exist");
        // BOUNDED BY THE NEXT FUNCTION'S ACTUAL NAME, not by `"\nfn "`.
        //
        // `"\nfn "` does not match `async fn`, so the previous bound skipped
        // past `run_contract_op_off_loop` and landed 1,848 lines later at
        // `try_recv_delegate_notification`. The window then contained the
        // LOCAL-branch `record` call added by M4, so deleting the call this pin
        // exists to guard left it green. That is the same vacuity the sibling
        // pin above was repaired for in the same commit; this one did not get
        // the fix, which is why the region helper is used here too.
        let body = &body[..body.find("async fn run_contract_op_off_loop(").expect(
            "apply_resolved_contract_op must be followed by \
                 run_contract_op_off_loop; if that moved, re-anchor this pin \
                 rather than widening it",
        )];
        assert!(
            body.contains("record_delegate_demand("),
            "the site that installs the subscription-registry hook after a \
             successful network subscribe is the site that took the \
             `add_local_client` refcount, so it must record the obligation to \
             release it (#5542), through the shared `record_delegate_demand` \
             so the hosting half of the demand is registered with it (#4669)"
        );
        // The shared constructor records the hold with the shared release
        // closure AND registers the hosting half of the demand.
        let helper = contract
            .split("fn record_delegate_demand(")
            .nth(1)
            .expect("record_delegate_demand must exist");
        let helper = &helper[..helper
            .find("fn delegate_network_op_banned<CH>(")
            .expect("record_delegate_demand must be followed by delegate_network_op_banned")];
        for required in [
            "delegate_interest::record_batched(",
            "delegate_interest_release_closure(",
            "delegate_interest_batch_release_closure(",
            "ring.add_delegate_subscription(",
        ] {
            assert!(
                helper.contains(required),
                "record_delegate_demand must call `{required}`: the hold, its \
                 shared release closure, and the hosting-side local demand \
                 (#4669) are registered together or not at all"
            );
        }
        // ...and the release closure must actually give back BOTH halves.
        // Bounded by the next function's actual name: the helper that follows
        // it also mentions both calls, so an unbounded window could not tell a
        // closure that releases nothing from one that releases both.
        let closure = contract
            .split("fn delegate_interest_release_closure(")
            .nth(1)
            .expect("delegate_interest_release_closure must exist");
        let closure = &closure[..closure
            .find("fn delegate_interest_batch_release_closure(")
            .expect("delegate_interest_release_closure must be followed by its batch form")];
        assert!(
            closure.contains("remove_local_client"),
            "the release closure must actually call `remove_local_client`; \
             recording an obligation that discharges to nothing is the same leak \
             with more code"
        );
        assert!(
            closure.contains("ring.remove_delegate_subscription("),
            "the release closure must give back the hosting-side local demand \
             too (#4669), or every removal path (UnregisterDelegate, contract \
             removal, channel-closed cleanup, the per-delegate cap) leaves the \
             contract `contract_in_use` with no subscription behind it"
        );
        assert!(
            closure.contains("Arc::downgrade(&op_manager.interest_manager)")
                && closure.contains("Arc::downgrade(&op_manager.ring)"),
            "the release closure must downgrade `interest_manager` and `ring` directly \
             so dropped `Arc<OpManager>` clones cannot invalidate a live node's callback"
        );
        // The batch form (#6745) must give back the same two halves, with the
        // hosting half through the batch entry point that holds the Tier-0
        // ceiling once. It is a hand-written twin of the closure above, so pin
        // it the same way.
        let batch = contract
            .split("fn delegate_interest_batch_release_closure(")
            .nth(1)
            .expect("delegate_interest_batch_release_closure must exist");
        let batch = &batch[..batch.find("fn record_delegate_demand(").expect(
            "delegate_interest_batch_release_closure must be followed by record_delegate_demand",
        )];
        assert!(
            batch.contains("remove_local_client"),
            "the batch release closure must give back every interest refcount"
        );
        assert!(
            batch.contains("ring.remove_delegate_subscriptions("),
            "the batch release closure must release the hosting-side demand \
             through the batch entry point, so the Tier-0 ceiling is held once \
             for the whole UnregisterDelegate (#6745)"
        );
        assert!(
            batch.contains("Arc::downgrade(&op_manager.interest_manager)")
                && batch.contains("Arc::downgrade(&op_manager.ring)"),
            "the batch release closure must downgrade `interest_manager` and `ring` \
             directly so one dropped `Arc<OpManager>` clone cannot drop a live node's \
             whole batch"
        );
    }

    /// #6745: `release_delegate` hands each node's batch-capable holds to that
    /// node's batch release in ONE deterministic call (including when two nodes
    /// hold the same `(contract, delegate)` pair), never mixes nodes, and still
    /// releases a hold with no batch form one key at a time.
    #[test]
    fn release_delegate_batches_per_node_and_falls_back_without_a_batch_form() {
        type BatchEvent = (NodeIdentity, Vec<ContractKey>);

        let d = delegate(190);
        // Six keys for NODE_A recorded in descending order so dropping
        // `sort_by` has only a 1/720 chance of matching the sorted expectation.
        let node_a_sorted = [key(191), key(192), key(195), key(196), key(197), key(198)];
        let k_shared = node_a_sorted[0];
        let k_b_only = key(193);
        let k_single_lo = key(194);
        let k_single_hi = key(199);
        let extra_nodes: [NodeIdentity; 4] = [0xC, 0xD, 0xE, 0xF];
        let single_calls: Arc<Mutex<Vec<(NodeIdentity, ContractKey)>>> = Arc::default();
        let batch_events: Arc<Mutex<Vec<BatchEvent>>> = Arc::default();
        let single_for = |node: NodeIdentity| -> InterestRelease {
            let log = single_calls.clone();
            Arc::new(move |k: &ContractKey| log.lock().unwrap().push((node, *k)))
        };
        let batch_for = |node: NodeIdentity| -> InterestBatchRelease {
            let log = batch_events.clone();
            Arc::new(move |ks: &[ContractKey]| log.lock().unwrap().push((node, ks.to_vec())))
        };
        let batch_a_fn = batch_for(NODE_A);
        let batch_b_fn = batch_for(NODE_B);

        // Insert higher NodeIdentity values first so dropping `BTreeMap` for a
        // HashMap or insertion-order map fails with probability >= 719/720.
        for &node in extra_nodes.iter().rev() {
            assert!(record_batched(
                *k_shared.id(),
                d.clone(),
                k_shared,
                single_for(node),
                Some(batch_for(node)),
                node,
            ));
        }
        // Node B: two batch-capable holds (one sharing `k_shared` with Node A),
        // inserted in reverse order, plus non-batch holds in descending `(node, key)`
        // order so `singles.sort_by` is verified too.
        for &k in &[k_b_only, k_shared] {
            assert!(record_batched(
                *k.id(),
                d.clone(),
                k,
                single_for(NODE_B),
                Some(batch_b_fn.clone()),
                NODE_B,
            ));
        }
        for &(node, k) in &[
            (NODE_B, k_single_hi),
            (NODE_B, k_single_lo),
            (NODE_A, k_single_hi),
            (NODE_A, k_single_lo),
        ] {
            assert!(record(*k.id(), d.clone(), k, single_for(node), node));
        }
        // Node A: six batch-capable holds inserted in reverse order.
        for &k in node_a_sorted.iter().rev() {
            assert!(record_batched(
                *k.id(),
                d.clone(),
                k,
                single_for(NODE_A),
                Some(batch_a_fn.clone()),
                NODE_A,
            ));
        }

        release_delegate(&d);

        let mut expected_batches = vec![
            (NODE_A, node_a_sorted.to_vec()),
            (NODE_B, vec![k_shared, k_b_only]),
        ];
        expected_batches.extend(extra_nodes.into_iter().map(|n| (n, vec![k_shared])));
        assert_eq!(
            *batch_events.lock().unwrap(),
            expected_batches,
            "each node receives one deterministically ordered batch in NodeIdentity order"
        );
        assert_eq!(
            *single_calls.lock().unwrap(),
            vec![
                (NODE_A, k_single_lo),
                (NODE_A, k_single_hi),
                (NODE_B, k_single_lo),
                (NODE_B, k_single_hi),
            ],
            "holds without a batch form release singly in deterministic (node, key) order"
        );
        for k in node_a_sorted
            .into_iter()
            .chain([k_b_only, k_single_lo, k_single_hi])
        {
            assert!(
                !DELEGATE_INTEREST_HOLDS.contains_key(&(*k.id(), d.clone())),
                "every hold is discharged"
            );
        }
    }

    /// Every site that takes a delegate's `add_local_client` refcount must
    /// register it through `record_delegate_demand` (#4669), so a delegate
    /// subscription feeds the SAME local-subscription count a WebSocket
    /// client's does on every path: live network subscribe, live subscribe to
    /// a local contract, and the boot-time restore. A site calling
    /// `delegate_interest::record_batched` directly would take interest but no
    /// hosting demand, which is the pre-#4669 bug on one path.
    #[test]
    fn every_delegate_demand_site_goes_through_record_delegate_demand() {
        use crate::contract::source_pin_util::strip_comments;
        let contract = strip_comments(include_str!("../contract.rs"));
        let restore = strip_comments(include_str!("../contract/delegate_restore.rs"));
        // Production code only: the test modules record holds directly. Cut
        // at each file's own `mod tests`, and fail loudly if that anchor
        // moves, rather than scraping the whole file or nothing.
        let prod = |src: &str, anchor: &str| -> String {
            src[..src
                .find(anchor)
                .unwrap_or_else(|| panic!("anchor `{anchor}` must exist"))]
                .to_string()
        };
        let contract = prod(
            &contract,
            "#[cfg(test)]\n#[allow(clippy::wildcard_enum_match_arm)]\nmod tests {",
        );
        let restore = prod(&restore, "#[cfg(test)]\nmod tests {");
        assert_eq!(
            contract
                .matches("delegate_interest::record_batched(")
                .count(),
            1,
            "contract.rs must call `delegate_interest::record_batched` exactly once, \
             inside `record_delegate_demand`"
        );
        assert_eq!(
            contract.matches("delegate_interest::record(").count(),
            0,
            "contract.rs must not call test-only `delegate_interest::record`"
        );
        assert_eq!(
            contract.matches("record_delegate_demand(").count(),
            3,
            "contract.rs: the definition plus the network path and the local \
             path must all use `record_delegate_demand`"
        );
        assert!(
            !restore.contains("delegate_interest::record"),
            "the boot-time restore must not record a hold directly"
        );
        assert!(
            restore.contains("record_delegate_demand("),
            "the boot-time restore must register its demand through \
             `record_delegate_demand`, so a restored subscription counts as \
             local demand exactly like a live one"
        );
    }

    /// A release closure that records what it was asked to release.
    fn recorder() -> (InterestRelease, Arc<Mutex<Vec<ContractKey>>>) {
        let seen: Arc<Mutex<Vec<ContractKey>>> = Default::default();
        let sink = seen.clone();
        let release: InterestRelease = Arc::new(move |k: &ContractKey| {
            sink.lock().unwrap().push(*k);
        });
        (release, seen)
    }

    /// `UnregisterDelegate` is an ordinary operation, and it must give back
    /// every refcount that delegate's subscriptions took. Before #5542 wired
    /// `run_executor_subscribe` in there was nothing to give back; after it,
    /// skipping this leaves `local_interests` permanently above zero for the
    /// contract, so `cleanup_contract_if_no_interest` never fires.
    #[test]
    fn unregistering_a_delegate_releases_every_interest_it_held() {
        let (release, seen) = recorder();
        let d = delegate(200);
        record(*key(201).id(), d.clone(), key(201), release.clone(), NODE_A);
        record(*key(202).id(), d.clone(), key(202), release.clone(), NODE_A);
        // A different delegate's hold on one of the same contracts must survive.
        let other = delegate(203);
        record(*key(201).id(), other.clone(), key(201), release, NODE_A);

        release_delegate(&d);

        let mut released: Vec<_> = seen.lock().unwrap().clone();
        released.sort_by_key(|k| k.to_string());
        assert_eq!(
            released,
            vec![key(201), key(202)],
            "every contract the delegate held interest in must be released"
        );
        assert!(
            DELEGATE_INTEREST_HOLDS.contains_key(&(*key(201).id(), other)),
            "another delegate's hold on the same contract must NOT be discharged \
             — releasing interest a different subscriber holds is worse than the \
             leak this closes"
        );
    }

    /// Contract removal and channel-closed cleanup both drop every delegate
    /// subscription for one contract, so both must discharge every hold on it.
    #[test]
    fn removing_a_contract_releases_every_delegate_hold_on_it() {
        let (release, seen) = recorder();
        let target = key(210);
        record(*target.id(), delegate(211), target, release.clone(), NODE_A);
        record(*target.id(), delegate(212), target, release.clone(), NODE_A);
        record(*key(213).id(), delegate(211), key(213), release, NODE_A);

        release_contract(target.id());

        assert_eq!(
            seen.lock().unwrap().len(),
            2,
            "both delegates' holds on the removed contract must be released"
        );
        assert!(
            DELEGATE_INTEREST_HOLDS.contains_key(&(*key(213).id(), delegate(211))),
            "a hold on a DIFFERENT contract must survive"
        );
    }

    /// Releasing a pair that never took a refcount must be a no-op, not a
    /// decrement. A subscribe answered from the local store takes none, so
    /// the removal paths call these functions for pairs that hold nothing, and a
    /// decrement there would fall on interest a real client holds.
    #[test]
    fn releasing_a_pair_that_holds_nothing_does_not_decrement() {
        let (release, seen) = recorder();
        record(*key(220).id(), delegate(221), key(220), release, NODE_A);

        release_delegate(&delegate(222));
        release_contract(key(223).id());

        assert!(
            seen.lock().unwrap().is_empty(),
            "no hold matched, so nothing may be released"
        );
        assert!(
            DELEGATE_INTEREST_HOLDS.contains_key(&(*key(220).id(), delegate(221))),
            "the unrelated hold must be untouched"
        );
    }

    /// Recording the same pair twice keeps ONE obligation. The caller
    /// increments at most once per pair; if that ever broke, leaking one
    /// refcount is the safe direction, because the alternative is releasing
    /// interest that was never taken.
    #[test]
    fn a_pair_recorded_twice_holds_one_obligation() {
        let (release, seen) = recorder();
        record(
            *key(230).id(),
            delegate(231),
            key(230),
            release.clone(),
            NODE_A,
        );
        record(*key(230).id(), delegate(231), key(230), release, NODE_A);

        release_delegate(&delegate(231));

        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "one obligation must produce exactly one release"
        );
    }
}
