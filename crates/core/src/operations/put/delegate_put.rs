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
//! published; a publish that cannot be queued is reported as an error. The delegate
//! does not hear of a later failure, so a publish that fails, for instance
//! because the node is offline, goes back to waiting and is tried again after
//! [`RETRY_BACKOFF`], up to [`MAX_TURNS`] turns. A PUT of the same contract ends
//! that wait at once and renews its turns. A node that has not joined the network
//! uses up no turns, and waits up to [`MAX_JOIN_WAIT`]. The queue is in memory, so a restart drops what waits in it.
//!
//! Because the delegate is answered first, it or an app may UPDATE the contract
//! while the publish runs. A contract that rejects older states then rejects
//! the one being published, and the UPDATE itself reaches nobody, as no other
//! node has the contract yet. So a publish that fails is run again at once if the
//! stored state has changed since it was read.
//!
//! A delegate chooses how many contracts it PUTs, so both the tasks and the
//! work are bounded. At most [`MAX_RUNNING`] publishes run at once, and at most
//! [`MAX_RUNNING_PER_DELEGATE`] for one delegate. The rest wait holding only a
//! key: each reads the state from the store when its turn comes. A PUT of a
//! contract that is already waiting therefore needs no second publish.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use freenet_stdlib::prelude::{
    ContractContainer, ContractInstanceId, ContractKey, DelegateKey, WrappedState,
};
use parking_lot::Mutex;
use tokio::sync::{Notify, Semaphore};
use tokio::time::Instant;

use crate::config::{GlobalExecutor, GlobalRng};
use crate::contract::{ContractHandlerEvent, Priority, StoreResponse};
use crate::node::OpManager;
use crate::operations::OpError;
use crate::util::backoff::ExponentialBackoff;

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

/// Times one turn may read the stored state and send it, while each failure
/// finds that the state has changed.
const MAX_ATTEMPTS: usize = 3;

/// Turns a publish may take before it is given up: about 8 minutes of waiting,
/// besides the turns themselves. Those before this node has joined do not count.
const MAX_TURNS: u32 = 6;

/// How long a publish waits for this node to join the network. It ends, so that
/// `is_pending` does not keep a contract from eviction for ever.
const MAX_JOIN_WAIT: Duration = Duration::from_secs(24 * 60 * 60);

/// Wait between those turns, varied by up to a fifth either way.
const RETRY_BACKOFF: ExponentialBackoff =
    ExponentialBackoff::new(Duration::from_secs(15), Duration::from_secs(240));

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
    /// Set while that wait is one between turns: ends it.
    retry_now: Option<Arc<Notify>>,
    /// The delegate PUT the contract again during that wait.
    put_again: bool,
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
        if let Some(entry) = entries.get_mut(&id).filter(|e| e.waiting.is_some()) {
            entry.put_again = true;
            if let Some(retry_now) = &entry.retry_now {
                retry_now.notify_one();
            }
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
            delegate: delegate.clone(),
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
    delegate: DelegateKey,
    delegate_share: Arc<Semaphore>,
    started: bool,
}

impl Ticket {
    /// Stop waiting. Must come before the state is read: a PUT stored after
    /// this queues a publish of its own, so its state is never missed. Returns
    /// whether the delegate PUT the contract again during the wait.
    fn start(&mut self) -> bool {
        if self.started {
            return false;
        }
        self.started = true;
        let mut entries = self.puts.entries.lock();
        let Some(entry) = entries.get_mut(&self.id) else {
            return false;
        };
        entry.waiting = None;
        entry.retry_now = None;
        entry.running += 1;
        std::mem::take(&mut entry.put_again)
    }

    /// Go back to waiting after a turn that failed. Returns what ends the wait
    /// early, or `None` when a later PUT of the contract is waiting already and
    /// will publish it.
    fn wait_again(&mut self) -> Option<Arc<Notify>> {
        let mut entries = self.puts.entries.lock();
        let entry = entries.get_mut(&self.id)?;
        if entry.waiting.is_some() {
            return None;
        }
        let retry_now = Arc::new(Notify::new());
        entry.waiting = Some(self.delegate.clone());
        entry.retry_now = Some(retry_now.clone());
        entry.running = entry.running.saturating_sub(1);
        self.started = false;
        Some(retry_now)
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
            entry.retry_now = None;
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
    let Some(ticket) = op_manager.delegate_puts.admit(*key.id(), delegate)? else {
        return Ok(());
    };
    if op_manager.admit_client_op().is_none() {
        return Err(OpError::NodeShuttingDown.into());
    }
    GlobalExecutor::spawn(take_turns(op_manager.clone(), ticket, key));
    Ok(())
}

/// Publish the ticket's contract when its turn comes, and again after a while if
/// that fails.
async fn take_turns(op_manager: Arc<OpManager>, mut ticket: Ticket, key: ContractKey) {
    let mut failed_turns = 0;
    let mut unjoined_since = None;
    loop {
        // The delegate's own share first, so that a delegate waiting for it
        // takes none of the node's. Neither semaphore is ever closed.
        let share = ticket.delegate_share.clone();
        let running = op_manager.delegate_puts.running.clone();
        let Ok(share) = share.acquire_owned().await else {
            return;
        };
        let Ok(permit) = running.acquire_owned().await else {
            return;
        };
        // Shutdown waits for a publish that is running, not for a waiting one.
        let Some(guard) = op_manager.admit_client_op() else {
            tracing::info!(contract = %key, "Shutting down before a contract a delegate PUT was published");
            return;
        };
        if ticket.start() {
            failed_turns = 0;
            unjoined_since = None;
        }
        let turn =
            crate::node::with_client_op_drain(guard.drain_handle(), publish(&op_manager, key))
                .await;
        drop((guard, permit, share));
        match turn {
            Turn::Finished => return,
            Turn::Failed => failed_turns += 1,
            Turn::NotJoined => {
                let since = *unjoined_since.get_or_insert_with(|| {
                    tracing::info!(contract = %key, "A contract a delegate PUT will be published once this node has joined");
                    Instant::now()
                });
                if since.elapsed() >= MAX_JOIN_WAIT {
                    tracing::warn!(contract = %key, "Giving up on publishing a contract a delegate PUT: this node has not joined");
                    return;
                }
            }
        }
        if failed_turns == MAX_TURNS {
            tracing::warn!(contract = %key, "Giving up on publishing a contract a delegate PUT");
            return;
        }
        let Some(retry_now) = ticket.wait_again() else {
            return;
        };
        let delay = RETRY_BACKOFF
            .delay_for_failures(failed_turns.max(1))
            .mul_f64(GlobalRng::random_range(0.8_f64..=1.2_f64));
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = retry_now.notified() => {}
        }
    }
}

/// How a publish's turn ended.
enum Turn {
    /// Published, or never to be.
    Finished,
    Failed,
    /// This node has not joined the network yet, so nothing was sent.
    NotJoined,
}

/// Read the stored contract and run the PUT driver on it, again if that fails
/// and the stored state has changed meanwhile.
async fn publish(op_manager: &Arc<OpManager>, key: ContractKey) -> Turn {
    // A client's PUT is refused here (`ensure_peer_ready`). The driver would
    // report success after storing the contract on this node alone.
    if !op_manager.is_gateway && !op_manager.peer_ready.load(Ordering::SeqCst) {
        return Turn::NotJoined;
    }
    let mut failed: Option<WrappedState> = None;
    for _ in 0..MAX_ATTEMPTS {
        // The contract may have been banned while this publish waited.
        if let Err(err) = crate::operations::reject_if_contract_banned(op_manager, key.id()) {
            tracing::warn!(contract = %key, error = %err, "Not publishing a contract a delegate PUT");
            return Turn::Finished;
        }
        // A lookup while the publish waited may have found nothing.
        op_manager.ring.not_found_backoff().clear(key.id());
        let (contract, state) = match load_stored(op_manager, &key).await {
            Ok(stored) => stored,
            Err(reason) => {
                tracing::warn!(
                    contract = %key,
                    reason,
                    "Could not read back a contract a delegate PUT, to publish it"
                );
                return Turn::Failed;
            }
        };
        if failed.as_ref() == Some(&state) {
            return Turn::Failed;
        }
        // Asking first whether another node has the contract can take seconds, in
        // which the next UPDATE could make this state stale too. So only the
        // first attempt asks.
        let summary_first = failed.is_none();
        if super::op_ctx_task::run_delegate_put(op_manager, contract, state.clone(), summary_first)
            .await
        {
            return Turn::Finished;
        }
        failed = Some(state);
    }
    Turn::Failed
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
    fn a_failed_publish_waits_again_unless_a_later_put_already_does() {
        let puts = Arc::new(DelegatePuts::default());
        let mut first = puts.admit(id(1), &delegate(1)).unwrap().unwrap();
        first.start();
        assert!(first.wait_again().is_some());
        assert!(
            puts.admit(id(1), &delegate(1)).unwrap().is_none(),
            "it reads the store again, so it covers this PUT"
        );
        first.start();
        let later = puts.admit(id(1), &delegate(1)).unwrap().unwrap();
        assert!(first.wait_again().is_none());
        drop(first);
        assert!(puts.is_pending(&id(1)));
        drop(later);
        assert!(puts.entries.lock().is_empty());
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
        op_manager.peer_ready.store(true, Ordering::SeqCst);
        set_stored_contract(label, Some(contract));
        *store.lock() = Some((key, state(1)));
        let sent = Sent::default();
        let (log, script_store) = (sent.clone(), store.clone());
        let registry = op_manager.stream_progress_registry().clone();
        serve_attempts(
            op_manager.clone(),
            rx,
            TransactionType::Put,
            move |i, msg, _| {
                // The loopback relay stores the contract before it sends it on.
                if let Some(progress) = registry.get(msg.id()) {
                    progress.mark_local_store_committed();
                }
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

        fn drain_deadline(&self) -> Option<tokio::time::Instant> {
            self.op_manager
                .inflight_client_op_deadlines
                .latest_deadline()
        }

        async fn finish(&self) {
            for _ in 0..3600 {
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

    /// The delegate was told `Ok` and hears of no later failure, so this node has
    /// to try again itself.
    ///
    /// FALSIFY: return from `take_turns` after a failed turn.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_failed_publish_is_tried_again_after_a_while_and_then_given_up() {
        let node = node("d6409-retry", false, |_, tx, _, _| reject(tx)).await;
        node.put().unwrap();
        settle().await;
        assert_eq!(node.sent(), vec![Some(state(1))], "not repeated at once");
        assert!(node.is_pending());
        assert_eq!(
            node.op_manager.delegate_puts.running.available_permits(),
            MAX_RUNNING,
            "it takes up no turn while it waits"
        );
        let share = node.op_manager.delegate_puts.delegate_share(&delegate());
        assert_eq!(share.available_permits(), MAX_RUNNING_PER_DELEGATE);
        assert_eq!(node.drain_deadline(), None, "nor does it hold up shutdown");
        node.finish().await;
        assert_eq!(node.sent().len(), MAX_TURNS as usize);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_put_ends_the_wait_between_turns() {
        let node = node("d6409-wake", false, |i, tx, key, _| match i {
            0 => reject(tx),
            _ => accept(tx, key),
        })
        .await;
        node.put().unwrap();
        settle().await;
        assert!(node.is_pending());
        node.put().unwrap();
        settle().await;
        assert_eq!(node.sent().len(), 2);
        assert!(!node.is_pending());
    }

    /// A PUT gets as many turns as the first one had, also when it comes after the
    /// wait between turns has ended, while the publish queues for its next turn.
    ///
    /// FALSIFY: reset `failed_turns` only when `retry_now` ends the wait.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_put_of_a_failing_contract_renews_its_turns() {
        let node = node("d6409-renew", false, |_, tx, _, _| reject(tx)).await;
        node.put().unwrap();
        while node.sent().len() < MAX_TURNS as usize - 1 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        settle().await;
        let running = node.op_manager.delegate_puts.running.clone();
        let all = running.try_acquire_many_owned(MAX_RUNNING as u32).unwrap();
        tokio::time::sleep(RETRY_BACKOFF.max() * 2).await;
        node.put().unwrap();
        drop(all);
        node.finish().await;
        assert_eq!(node.sent().len(), 2 * MAX_TURNS as usize - 1);
    }

    /// The driver tells a client that a contract too large for one message was
    /// stored when only this node is known to have it (#5458, #5671). For a
    /// delegate's that would end the only attempts to publish it.
    ///
    /// FALSIFY: return true from `PutCaller::accepts_unconfirmed`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_large_contract_no_other_node_confirmed_is_tried_again() {
        for (label, answers) in [("d6409-large-silent", false), ("d6409-large-refused", true)] {
            let node = node(label, false, move |i, tx, key, _| match (i, answers) {
                (0, false) => Answer::Never,
                (0, true) => reject(tx),
                _ => accept(tx, key),
            })
            .await;
            let large = WrappedState::new(vec![7; node.op_manager.streaming_threshold + 1024]);
            *node.store.lock() = Some((node.key, large.clone()));
            node.put().unwrap();
            node.finish().await;
            assert_eq!(
                node.sent(),
                vec![Some(large.clone()), Some(large)],
                "{label}"
            );
        }
    }

    /// Before it has joined, a node could only store the contract on itself. It
    /// may take longer to join than a failing publish may take.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_put_before_the_node_has_joined_is_published_once_it_has() {
        let node = node("d6409-join", false, |_, tx, key, _| accept(tx, key)).await;
        node.op_manager.peer_ready.store(false, Ordering::SeqCst);
        node.put().unwrap();
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert!(node.sent().is_empty());
        node.op_manager.peer_ready.store(true, Ordering::SeqCst);
        node.finish().await;
        assert_eq!(node.sent(), vec![Some(state(1))]);

        node.op_manager.peer_ready.store(false, Ordering::SeqCst);
        node.put().unwrap();
        tokio::time::sleep(MAX_JOIN_WAIT + RETRY_BACKOFF.max()).await;
        assert!(!node.is_pending(), "it does not wait for ever");
        assert_eq!(node.sent().len(), 1);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn updates_that_keep_defeating_a_publish_end_its_turn() {
        let node = node("d6409-bounded", false, |i, tx, key, store| {
            *store.lock() = Some((key, state(i as u8 + 2)));
            reject(tx)
        })
        .await;
        node.put().unwrap();
        settle().await;
        assert_eq!(node.sent().len(), MAX_ATTEMPTS);
        assert!(node.is_pending());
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

    /// Shutdown waits for a running publish. One that still waits neither holds it
    /// up nor starts.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn shutdown_waits_for_a_running_publish_only() {
        let node = node("d6409-drain", false, |_, _, _, _| Answer::Never).await;
        let running = node.op_manager.delegate_puts.running.clone();
        let all = running.try_acquire_many_owned(MAX_RUNNING as u32).unwrap();
        node.put().unwrap();
        settle().await;
        assert!(node.is_pending());
        assert_eq!(node.drain_deadline(), None);

        node.op_manager.shutting_down.store(true, Ordering::SeqCst);
        drop(all);
        settle().await;
        assert!(!node.is_pending());
        assert!(node.sent().is_empty());

        node.op_manager.shutting_down.store(false, Ordering::SeqCst);
        node.put().unwrap();
        settle().await;
        assert_eq!(node.sent().len(), 1, "precondition: it is running");
        assert!(node.drain_deadline().is_some());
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
