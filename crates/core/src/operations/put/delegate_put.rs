//! Publishing the contracts that delegates PUT (#6409).
//!
//! A delegate's `PutContractRequest` is stored by the `contract_handling` loop,
//! which then answers the delegate. Storing alone leaves the contract on this
//! node: nothing routes it toward its key, and this node does not even host it.
//! So the loop also calls [`start_delegate_put`], which runs the ordinary PUT
//! driver in a task of its own, off the loop.
//!
//! The answer to the delegate does not wait for the network, as with a
//! delegate's UPDATE. `Ok` means the contract is stored here and queued to be
//! published; a publish that cannot be queued is reported as an error. A publish
//! that fails later is logged, and the delegate can PUT again to retry it. The
//! queue is in memory, so a restart drops the publishes still waiting in it.
//!
//! Because the delegate is answered first, it or an app may UPDATE the contract
//! while the publish runs. A contract that rejects older states then rejects
//! the one being published, and the UPDATE itself reaches nobody, as no other
//! node has the contract yet. So a publish that fails is run again if the stored
//! state has changed since it was read.
//!
//! A delegate chooses how many contracts it PUTs, so both the tasks and the
//! work are bounded. At most [`MAX_RUNNING`] publishes run at once, and at most
//! [`MAX_RUNNING_PER_DELEGATE`] for one delegate. The rest wait holding only a
//! key: each reads the state from the store when its turn comes. A PUT of a
//! contract that is already waiting therefore needs no second publish.

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use freenet_stdlib::prelude::{
    ContractContainer, ContractInstanceId, ContractKey, DelegateKey, WrappedState,
};
use parking_lot::Mutex;
use tokio::sync::Semaphore;

use crate::config::GlobalExecutor;
use crate::contract::{ContractHandlerEvent, Priority, StoreResponse};
use crate::node::OpManager;
use crate::operations::OpError;

/// Delegate publishes that may run at once on this node. Each holds a full
/// state and contract in memory, and a streaming one can last minutes.
const MAX_RUNNING: usize = 8;

/// Of those, the most that one delegate may have, so that the slow publishes of
/// one delegate do not hold up every other delegate's.
const MAX_RUNNING_PER_DELEGATE: usize = 4;

/// Delegate publishes that may wait for their turn on this node.
const MAX_WAITING: usize = 1024;

/// Of those, the most that one delegate may have, so that a single delegate
/// cannot take the whole queue.
const MAX_WAITING_PER_DELEGATE: usize = 256;

/// Times one publish may read the stored state and send it.
const MAX_ATTEMPTS: usize = 3;

/// Wait before reading the store again after a read failed, for instance
/// because the contract handler was overloaded.
const READ_RETRY_DELAY: Duration = Duration::from_secs(2);

/// Why a contract a delegate PUT was not queued to be published.
#[derive(Debug, thiserror::Error)]
pub(crate) enum DelegatePutError {
    #[error(transparent)]
    Refused(#[from] OpError),
    #[error("too many contracts are waiting to be published")]
    QueueFull,
}

#[derive(Default)]
struct Entry {
    /// The delegate whose PUT is waiting for its turn.
    waiting: Option<DelegateKey>,
    /// Publishes of this contract that have started. More than one when the
    /// delegate PUT it again after the first had read the state.
    running: usize,
}

/// The delegate publishes waiting or running on one node.
pub(crate) struct DelegatePuts {
    /// Bounded by `MAX_WAITING + MAX_RUNNING`. A [`Ticket`] owns each entry's
    /// share and gives it back when dropped.
    entries: Mutex<HashMap<ContractInstanceId, Entry>>,
    running: Arc<Semaphore>,
    /// Each delegate's own share of `running`, kept while a [`Ticket`] uses it.
    running_by_delegate: Mutex<HashMap<DelegateKey, Weak<Semaphore>>>,
}

impl Default for DelegatePuts {
    fn default() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            running: Arc::new(Semaphore::new(MAX_RUNNING)),
            running_by_delegate: Mutex::new(HashMap::new()),
        }
    }
}

impl DelegatePuts {
    /// Whether a delegate's PUT of this contract is still being published.
    ///
    /// This node holds the state and is about to host it, so its own clients
    /// may read it already.
    pub(crate) fn is_pending(&self, id: &ContractInstanceId) -> bool {
        self.entries.lock().contains_key(id)
    }

    /// Queue a publish. `Ok(None)` means one is already waiting, which will
    /// read the state this PUT stored.
    fn admit(
        self: &Arc<Self>,
        id: ContractInstanceId,
        delegate: &DelegateKey,
    ) -> Result<Option<Ticket>, DelegatePutError> {
        let mut entries = self.entries.lock();
        if entries.get(&id).is_some_and(|e| e.waiting.is_some()) {
            return Ok(None);
        }
        let (mut waiting, mut own) = (0, 0);
        for owner in entries.values().filter_map(|e| e.waiting.as_ref()) {
            waiting += 1;
            own += usize::from(owner == delegate);
        }
        if waiting >= MAX_WAITING || own >= MAX_WAITING_PER_DELEGATE {
            return Err(DelegatePutError::QueueFull);
        }
        entries.entry(id).or_default().waiting = Some(delegate.clone());
        Ok(Some(Ticket {
            puts: self.clone(),
            id,
            delegate_share: self.delegate_share(delegate),
            started: false,
        }))
    }

    fn delegate_share(&self, delegate: &DelegateKey) -> Arc<Semaphore> {
        let mut shares = self.running_by_delegate.lock();
        if let Some(share) = shares.get(delegate).and_then(Weak::upgrade) {
            return share;
        }
        shares.retain(|_, share| share.strong_count() > 0);
        let share = Arc::new(Semaphore::new(MAX_RUNNING_PER_DELEGATE));
        shares.insert(delegate.clone(), Arc::downgrade(&share));
        share
    }

    /// Keep `id` pending until the returned value is dropped.
    #[cfg(test)]
    pub(crate) fn hold_for_test(
        self: &Arc<Self>,
        id: ContractInstanceId,
        delegate: &DelegateKey,
    ) -> Box<dyn std::any::Any + Send> {
        Box::new(self.admit(id, delegate).unwrap().expect("not waiting yet"))
    }

    /// Take every place `delegate` may have in the queue.
    #[cfg(test)]
    pub(crate) fn fill_for_test(
        self: &Arc<Self>,
        delegate: &DelegateKey,
    ) -> Vec<Box<dyn std::any::Any + Send>> {
        (0..MAX_WAITING_PER_DELEGATE)
            .map(|n| {
                let mut id = [0xF1u8; 32];
                id[..8].copy_from_slice(&(n as u64).to_le_bytes());
                self.hold_for_test(ContractInstanceId::new(id), delegate)
            })
            .collect()
    }
}

/// One publish's place in [`DelegatePuts`], given back on drop.
struct Ticket {
    puts: Arc<DelegatePuts>,
    id: ContractInstanceId,
    delegate_share: Arc<Semaphore>,
    started: bool,
}

impl Ticket {
    /// Stop waiting. Must come before the state is read: a PUT stored after
    /// this queues a publish of its own, so its state is never missed.
    fn start(&mut self) {
        if self.started {
            return;
        }
        self.started = true;
        if let Some(entry) = self.puts.entries.lock().get_mut(&self.id) {
            entry.waiting = None;
            entry.running += 1;
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut entries = self.puts.entries.lock();
        let Some(entry) = entries.get_mut(&self.id) else {
            return;
        };
        if self.started {
            entry.running = entry.running.saturating_sub(1);
        } else {
            entry.waiting = None;
        }
        if entry.waiting.is_none() && entry.running == 0 {
            entries.remove(&self.id);
        }
    }
}

/// Publish a contract that `delegate` PUT and this node has just stored.
///
/// Never waits, so the `contract_handling` loop may call it. Refuses what
/// `start_client_put` refuses: a contract this node has banned, and any PUT
/// once the node is shutting down.
pub(crate) fn start_delegate_put(
    op_manager: &Arc<OpManager>,
    delegate: &DelegateKey,
    key: ContractKey,
) -> Result<(), DelegatePutError> {
    crate::operations::reject_if_contract_banned(op_manager, key.id())?;
    // As for a client's PUT: this node's clients may ask for the key again.
    op_manager.ring.not_found_backoff().clear(key.id());
    let Some(mut ticket) = op_manager.delegate_puts.admit(*key.id(), delegate)? else {
        return Ok(());
    };
    // Shutdown waits for this guard, but not for a publish that has been queued
    // for longer than `OPERATION_TTL`. `publish` restarts that clock when the
    // publish gets its turn.
    let Some(guard) = op_manager.admit_client_op() else {
        return Err(OpError::NodeShuttingDown.into());
    };
    let op_manager = op_manager.clone();
    GlobalExecutor::spawn(async move {
        let drain = guard.drain_handle();
        crate::node::with_client_op_drain(drain, async move {
            // The delegate's own share first, so that a delegate waiting for it
            // takes none of the node's. Neither semaphore is ever closed.
            let share = ticket.delegate_share.clone();
            let running = op_manager.delegate_puts.running.clone();
            let Ok(_share) = share.acquire_owned().await else {
                return;
            };
            let Ok(_permit) = running.acquire_owned().await else {
                return;
            };
            ticket.start();
            publish(&op_manager, key).await;
        })
        .await;
    });
    Ok(())
}

/// Read the stored contract and run the PUT driver on it, again if that fails
/// and the stored state has changed meanwhile.
async fn publish(op_manager: &Arc<OpManager>, key: ContractKey) {
    let mut failed: Option<WrappedState> = None;
    for attempt in 1..=MAX_ATTEMPTS {
        // The contract may have been banned while this publish waited.
        if let Err(err) = crate::operations::reject_if_contract_banned(op_manager, key.id()) {
            tracing::warn!(contract = %key, error = %err, "Not publishing a contract a delegate PUT");
            return;
        }
        // A lookup while the publish waited may have found nothing.
        op_manager.ring.not_found_backoff().clear(key.id());
        // Give the shutdown drain a full window from here.
        crate::node::note_client_op_phase_end();
        let (contract, state) = match load_stored(op_manager, &key).await {
            Ok(stored) => stored,
            Err(reason) => {
                tracing::warn!(
                    contract = %key,
                    attempt,
                    reason,
                    "Could not read back a contract a delegate PUT, to publish it"
                );
                if attempt < MAX_ATTEMPTS {
                    tokio::time::sleep(READ_RETRY_DELAY).await;
                }
                continue;
            }
        };
        if failed.as_ref() == Some(&state) {
            return;
        }
        // Asking first whether another node has the contract can take seconds, in
        // which the next UPDATE could make this state stale too. So only the
        // first attempt asks.
        let summary_first = failed.is_none();
        if super::op_ctx_task::run_delegate_put(op_manager, contract, state.clone(), summary_first)
            .await
        {
            return;
        }
        failed = Some(state);
    }
}

/// Read a contract and its state back from this node's store, or say why not.
async fn load_stored(
    op_manager: &OpManager,
    key: &ContractKey,
) -> Result<(ContractContainer, WrappedState), String> {
    let query = ContractHandlerEvent::GetQuery {
        instance_id: *key.id(),
        return_contract_code: true,
    };
    // `ClientLocal`, like the store the PUT driver makes for this contract: the
    // delegate serves this node's own user.
    match op_manager
        .notify_contract_handler_prioritized(query, Priority::ClientLocal)
        .await
    {
        Ok(ContractHandlerEvent::GetResponse {
            response:
                Ok(StoreResponse {
                    state: Some(state),
                    contract: Some(contract),
                }),
            ..
        }) => Ok((contract, state)),
        Ok(ContractHandlerEvent::GetResponse {
            response: Err(err), ..
        }) => Err(err.to_string()),
        Ok(_) => Err("not in the store".to_string()),
        Err(err) => Err(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use freenet_stdlib::prelude::CodeHash;

    fn id(n: usize) -> ContractInstanceId {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&(n as u64).to_le_bytes());
        ContractInstanceId::new(bytes)
    }

    fn delegate(n: u8) -> DelegateKey {
        DelegateKey::new([n; 32], CodeHash::new([n; 32]))
    }

    #[test]
    fn a_put_of_a_waiting_contract_joins_it_and_one_of_a_running_contract_does_not() {
        let puts = Arc::new(DelegatePuts::default());
        let mut first = puts.admit(id(1), &delegate(1)).unwrap().expect("queued");
        assert!(
            puts.admit(id(1), &delegate(1)).unwrap().is_none(),
            "the waiting publish has not read the state yet, so it covers this PUT"
        );
        first.start();
        let second = puts
            .admit(id(1), &delegate(1))
            .unwrap()
            .expect("the running publish may have read the older state");
        drop(first);
        assert!(puts.is_pending(&id(1)), "the second publish still waits");
        drop(second);
        assert!(!puts.is_pending(&id(1)));
        assert!(
            puts.entries.lock().is_empty(),
            "no entry outlives its tickets"
        );
    }

    #[test]
    fn a_running_publish_outlives_a_waiting_one_that_ends_first() {
        let puts = Arc::new(DelegatePuts::default());
        let mut running = puts.admit(id(1), &delegate(1)).unwrap().unwrap();
        running.start();
        running.start();
        drop(puts.admit(id(1), &delegate(1)).unwrap().unwrap());
        assert!(puts.is_pending(&id(1)));
        drop(running);
        assert!(!puts.is_pending(&id(1)));
    }

    #[test]
    fn one_delegate_cannot_fill_the_queue() {
        let puts = Arc::new(DelegatePuts::default());
        let mut held: Vec<Ticket> = (0..MAX_WAITING_PER_DELEGATE)
            .map(|n| puts.admit(id(n), &delegate(1)).unwrap().unwrap())
            .collect();
        let next = id(MAX_WAITING_PER_DELEGATE);
        assert!(matches!(
            puts.admit(next, &delegate(1)),
            Err(DelegatePutError::QueueFull)
        ));
        assert!(!puts.is_pending(&next), "a refusal leaves nothing behind");
        assert!(puts.admit(next, &delegate(2)).unwrap().is_some());
        // A publish that starts makes room.
        held[0].start();
        assert!(puts.admit(next, &delegate(1)).unwrap().is_some());
    }

    #[test]
    fn the_queue_is_bounded_across_delegates() {
        let puts = Arc::new(DelegatePuts::default());
        let held: Vec<Ticket> = (0..MAX_WAITING)
            .map(|n| {
                let owner = delegate((n / MAX_WAITING_PER_DELEGATE) as u8);
                puts.admit(id(n), &owner).unwrap().unwrap()
            })
            .collect();
        let newcomer = delegate(200);
        assert!(matches!(
            puts.admit(id(MAX_WAITING), &newcomer),
            Err(DelegatePutError::QueueFull)
        ));
        drop(held);
        assert!(puts.admit(id(MAX_WAITING), &newcomer).unwrap().is_some());
    }

    #[test]
    fn each_delegate_has_its_own_share_and_an_unused_one_is_forgotten() {
        let puts = Arc::new(DelegatePuts::default());
        let first = puts.admit(id(1), &delegate(1)).unwrap().unwrap();
        let same = puts.admit(id(2), &delegate(1)).unwrap().unwrap();
        let other = puts.admit(id(3), &delegate(2)).unwrap().unwrap();
        assert!(Arc::ptr_eq(&first.delegate_share, &same.delegate_share));
        assert!(!Arc::ptr_eq(&first.delegate_share, &other.delegate_share));
        assert_eq!(
            first.delegate_share.available_permits(),
            MAX_RUNNING_PER_DELEGATE
        );
        drop((first, same, other));
        let _last = puts.admit(id(4), &delegate(3)).unwrap().unwrap();
        assert_eq!(puts.running_by_delegate.lock().len(), 1);
    }
}

/// `start_delegate_put` and the real PUT driver, against a scripted event loop
/// and contract handler.
#[cfg(test)]
mod publish_tests {
    use super::*;
    use crate::message::{MessageStats, NetMessage, NetMessageV1, TransactionType};
    use crate::operations::put::PutMsg;
    use crate::operations::route_attempt::driver_test_support::{
        Answer, LocalStore, Step, answer_summaries, op_manager_with_peers_and_store,
        serve_attempts, set_stored_contract, slow_gets,
    };
    use freenet_stdlib::prelude::CodeHash;
    use std::sync::atomic::Ordering;

    /// What the network was sent: the state of each full PUT, `None` for a
    /// summary-first probe.
    type Sent = Arc<Mutex<Vec<Option<WrappedState>>>>;

    struct Node {
        op_manager: Arc<OpManager>,
        key: ContractKey,
        store: LocalStore,
        sent: Sent,
        _guards: Box<dyn std::any::Any>,
    }

    fn delegate() -> DelegateKey {
        DelegateKey::new([1; 32], CodeHash::new([1; 32]))
    }

    fn state(n: u8) -> WrappedState {
        WrappedState::new(vec![n; 8])
    }

    fn accept(id: crate::message::Transaction, key: ContractKey) -> Answer {
        Answer::Reply(NetMessage::from(PutMsg::Response {
            id,
            key,
            hop_count: 1,
        }))
    }

    /// What the driver gets when this node's own contract rejects the state.
    fn reject(id: crate::message::Transaction) -> Answer {
        Answer::Reply(NetMessage::from(PutMsg::Error {
            id,
            cause: "New state version must be higher".to_string(),
        }))
    }

    /// A node that stores a contract in `state(1)`. `script` answers the PUT
    /// messages it sends and may change the store, as an UPDATE would.
    async fn node<F>(label: &str, probes: bool, mut script: F) -> Node
    where
        F: FnMut(usize, crate::message::Transaction, ContractKey, &LocalStore) -> Answer
            + Send
            + 'static,
    {
        let contract = crate::operations::test_utils::make_test_contract(label.as_bytes());
        let key = contract.key();
        let (op_manager, rx, peers, guards, store) =
            op_manager_with_peers_and_store(label, 3).await;
        if probes {
            answer_summaries(label);
            for peer in &peers {
                op_manager.ring.connection_manager.record_remote_version(
                    peer.socket_addr().unwrap(),
                    Some(crate::node::SUMMARY_FIRST_PUT_MIN_VERSION),
                );
            }
        }
        set_stored_contract(label, Some(contract));
        *store.lock() = Some((key, state(1)));
        let sent = Sent::default();
        let (log, script_store) = (sent.clone(), store.clone());
        serve_attempts(
            op_manager.clone(),
            rx,
            TransactionType::Put,
            move |i, msg, _| {
                log.lock().push(match msg {
                    NetMessage::V1(NetMessageV1::Put(PutMsg::Request { value, .. })) => {
                        Some(value.clone())
                    }
                    _ => None,
                });
                Step {
                    hop: None,
                    answer: script(i, *msg.id(), key, &script_store),
                }
            },
        );
        Node {
            op_manager,
            key,
            store,
            sent,
            _guards: guards,
        }
    }

    impl Node {
        fn put(&self) -> Result<(), DelegatePutError> {
            start_delegate_put(&self.op_manager, &delegate(), self.key)
        }

        fn sent(&self) -> Vec<Option<WrappedState>> {
            self.sent.lock().clone()
        }

        fn is_pending(&self) -> bool {
            self.op_manager.delegate_puts.is_pending(self.key.id())
        }

        async fn finish(&self) {
            for _ in 0..600 {
                if !self.is_pending() {
                    return;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            panic!("the publish never ended; sent {:?}", self.sent());
        }
    }

    async fn settle() {
        for _ in 0..50 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// The delegate is answered before its contract is published, so it may
    /// UPDATE the contract meanwhile. The state that was read first is then
    /// refused, and the updated one must be published instead, without another
    /// probe that would give the next UPDATE time to do the same.
    ///
    /// FALSIFY: return from `publish` after the first `run_delegate_put`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn an_update_during_the_publish_is_published_in_place_of_the_refused_state() {
        let node = node("d6409-update", true, |i, tx, key, store| match i {
            0 => {
                *store.lock() = Some((key, state(2)));
                Answer::Never
            }
            1 => reject(tx),
            _ => accept(tx, key),
        })
        .await;
        node.put().unwrap();
        node.finish().await;
        assert_eq!(node.sent(), vec![None, Some(state(1)), Some(state(2))]);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_failed_publish_of_an_unchanged_state_is_not_repeated() {
        let node = node("d6409-unchanged", false, |_, tx, _, _| reject(tx)).await;
        node.put().unwrap();
        node.finish().await;
        assert_eq!(node.sent(), vec![Some(state(1))]);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_publish_that_updates_keep_defeating_gives_up() {
        let node = node("d6409-bounded", false, |i, tx, key, store| {
            *store.lock() = Some((key, state(i as u8 + 2)));
            reject(tx)
        })
        .await;
        node.put().unwrap();
        node.finish().await;
        assert_eq!(node.sent().len(), MAX_ATTEMPTS);
    }

    /// A publish stops waiting before it reads the store, so a PUT stored during
    /// that read queues a publish of its own.
    ///
    /// FALSIFY: move `ticket.start()` after `publish`'s store read.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_put_during_the_store_read_is_published_too() {
        let label = "d6409-order";
        let node = node(label, false, |_, tx, key, _| accept(tx, key)).await;
        slow_gets(label, Duration::from_secs(5));
        node.put().unwrap();
        settle().await;
        assert!(node.sent().is_empty(), "the store has not answered yet");
        *node.store.lock() = Some((node.key, state(2)));
        node.put().unwrap();
        node.finish().await;
        assert_eq!(node.sent().len(), 2, "{:?}", node.sent());
        assert_eq!(node.sent().last(), Some(&Some(state(2))));
    }

    /// FALSIFY: raise either semaphore's size, or drop either `acquire_owned`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_publish_waits_for_the_nodes_share_and_for_its_delegates() {
        let node = node("d6409-cap", false, |_, tx, key, _| accept(tx, key)).await;
        let puts = node.op_manager.delegate_puts.clone();
        let mut whole_node = puts
            .running
            .clone()
            .try_acquire_many_owned(MAX_RUNNING as u32)
            .unwrap();
        node.put().unwrap();
        settle().await;
        assert!(node.is_pending());
        assert!(
            node.sent().is_empty(),
            "{MAX_RUNNING} publishes are running"
        );
        drop(whole_node.split(1));
        node.finish().await;
        assert_eq!(node.sent().len(), 1);
        drop(whole_node);

        let share = puts.delegate_share(&delegate());
        let mut whole_share = share
            .try_acquire_many_owned(MAX_RUNNING_PER_DELEGATE as u32)
            .unwrap();
        node.put().unwrap();
        settle().await;
        assert_eq!(node.sent().len(), 1, "the delegate has its share running");
        assert_eq!(
            puts.running.available_permits(),
            MAX_RUNNING,
            "waiting for its delegate's share, it must not hold one of the node's"
        );
        drop(whole_share.split(1));
        node.finish().await;
        assert_eq!(node.sent().len(), 2);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_put_during_shutdown_is_refused_and_leaves_nothing_pending() {
        let node = node("d6409-shutdown", false, |_, tx, key, _| accept(tx, key)).await;
        node.op_manager.shutting_down.store(true, Ordering::SeqCst);
        assert!(matches!(
            node.put(),
            Err(DelegatePutError::Refused(OpError::NodeShuttingDown))
        ));
        assert!(!node.is_pending());
    }

    /// The shutdown drain counts from the publish's turn, not from the PUT.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_publish_that_waited_long_gets_a_full_drain_window() {
        let node = node("d6409-drain", false, |_, _, _, _| Answer::Never).await;
        let running = node.op_manager.delegate_puts.running.clone();
        let all = running.try_acquire_many_owned(MAX_RUNNING as u32).unwrap();
        node.put().unwrap();
        settle().await;
        tokio::time::sleep(crate::config::OPERATION_TTL * 2).await;
        let deadline = || {
            node.op_manager
                .inflight_client_op_deadlines
                .latest_deadline()
                .expect("the publish is still in flight")
        };
        assert!(deadline() < tokio::time::Instant::now());
        drop(all);
        settle().await;
        assert_eq!(node.sent().len(), 1, "precondition: it is running");
        assert!(deadline() > tokio::time::Instant::now() + crate::config::OPERATION_TTL / 2);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_contract_banned_while_its_publish_waits_is_not_published() {
        let node = node("d6409-ban", false, |_, tx, key, _| accept(tx, key)).await;
        let running = node.op_manager.delegate_puts.running.clone();
        let all = running.try_acquire_many_owned(MAX_RUNNING as u32).unwrap();
        node.put().unwrap();
        settle().await;
        node.op_manager.ring.contract_ban_list.ban(
            *node.key.id(),
            tokio::time::Instant::now() + Duration::from_secs(3600),
            crate::ring::contract_ban_list::BanReason::AutoMad,
        );
        drop(all);
        node.finish().await;
        assert!(node.sent().is_empty());
    }

    /// A read that fails is tried again, and one that keeps failing must not
    /// leave the contract pending: this node would serve its copy for ever.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_failed_store_read_is_retried_and_then_given_up() {
        let node = node("d6409-read", false, |_, tx, key, _| accept(tx, key)).await;
        let stored = node.store.lock().take();
        node.put().unwrap();
        settle().await;
        assert!(node.is_pending());
        *node.store.lock() = stored;
        node.finish().await;
        assert_eq!(node.sent(), vec![Some(state(1))]);

        *node.store.lock() = None;
        node.put().unwrap();
        node.finish().await;
        assert_eq!(node.sent().len(), 1);
    }
}
