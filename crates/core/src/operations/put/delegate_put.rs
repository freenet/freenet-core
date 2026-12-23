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
//! that fails later is logged, and the delegate can PUT again to retry it.
//!
//! A delegate chooses how many contracts it PUTs, so both the tasks and the
//! work are bounded. At most [`MAX_RUNNING`] publishes run at once. The rest
//! wait holding only a key: each reads the state from the store when its turn
//! comes. A PUT of a contract that is already waiting therefore needs no second
//! publish.

use std::collections::HashMap;
use std::sync::Arc;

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

/// Delegate publishes that may wait for their turn on this node.
const MAX_WAITING: usize = 1024;

/// Of those, the most that one delegate may have, so that a single delegate
/// cannot take the whole queue.
const MAX_WAITING_PER_DELEGATE: usize = 256;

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
}

impl Default for DelegatePuts {
    fn default() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            running: Arc::new(Semaphore::new(MAX_RUNNING)),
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
            started: false,
        }))
    }
}

/// One publish's place in [`DelegatePuts`], given back on drop.
struct Ticket {
    puts: Arc<DelegatePuts>,
    id: ContractInstanceId,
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
    // Shutdown waits for this guard, so a queued publish is not cut off by a
    // restart unless the drain runs out of time.
    let Some(guard) = op_manager.admit_client_op() else {
        return Err(OpError::NodeShuttingDown.into());
    };
    let op_manager = op_manager.clone();
    GlobalExecutor::spawn(async move {
        let drain = guard.drain_handle();
        crate::node::with_client_op_drain(drain, async move {
            let running = op_manager.delegate_puts.running.clone();
            // The semaphore is never closed.
            let Ok(_permit) = running.acquire_owned().await else {
                return;
            };
            ticket.start();
            let Some((contract, state)) = load_stored(&op_manager, &key).await else {
                tracing::warn!(
                    contract = %key,
                    "Not publishing a contract a delegate PUT: it could not be read back from the store"
                );
                return;
            };
            super::op_ctx_task::run_delegate_put(&op_manager, contract, state).await;
        })
        .await;
    });
    Ok(())
}

/// Read a contract and its state back from this node's store.
async fn load_stored(
    op_manager: &OpManager,
    key: &ContractKey,
) -> Option<(ContractContainer, WrappedState)> {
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
        }) => Some((contract, state)),
        Ok(other) => {
            tracing::debug!(contract = %key, ?other, "delegate PUT: contract not in the store");
            None
        }
        Err(err) => {
            tracing::debug!(contract = %key, error = %err, "delegate PUT: store read failed");
            None
        }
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
}
