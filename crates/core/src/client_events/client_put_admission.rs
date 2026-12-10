//! Per-client bound on concurrent streaming PUTs (#6679).
//!
//! A client PUT whose payload exceeds the streaming threshold is sent as a
//! stream, and every outbound stream on the node shares the node-wide egress
//! cap and the per-connection congestion windows. Nothing limited how many of
//! them one local client could start, so one client issuing ~96 PUTs in a few
//! minutes on a slow uplink split that capacity across dozens of streams, the
//! streams missed the receivers' inactivity timeout, and an unrelated client's
//! 0.89 MiB publish timed out behind them.
//!
//! A client may have at most [`PER_CLIENT_STREAMING_PUTS`] streaming PUTs in
//! flight. Further ones WAIT for a permit, in arrival order, so a client that
//! issues a burst still gets every PUT run; up to
//! [`PER_CLIENT_QUEUED_STREAMING_PUTS`] may wait, and a PUT beyond that is
//! refused. PUTs at or below the streaming threshold are not counted: they are
//! a single message and do not hold a stream.
//!
//! The permit is held by the PUT driver from the moment it is spawned until
//! the PUT itself has finished (it rides on the driver's `InflightPutGuard`),
//! so a follow-up subscription, which can run for minutes under
//! `blocking_subscribe`, does not hold it.
//!
//! The state is per node (owned by `OpManager`), not process-global, so
//! simulated nodes sharing a process do not share permits. An entry exists
//! only while its client has a streaming PUT running or waiting, and a client
//! disconnect closes its semaphore, so its waiting PUTs end at once instead of
//! being started for a client that is gone.

use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::client_events::ClientId;

/// Streaming PUTs one client may have in flight at once.
///
/// The reporter of #6679, writing the Fora dApp, gated its own client at 2
/// after seeing the starvation, and suggested 2 to 4. 4 keeps a legitimate
/// multi-contract sync parallel while bounding one client's share of the
/// uplink to a handful of streams instead of dozens.
pub(crate) const PER_CLIENT_STREAMING_PUTS: usize = 4;

/// Streaming PUTs one client may have WAITING for a permit. A PUT beyond this
/// is refused with an error telling the client to retry later.
///
/// The bound exists so that one client cannot park an unbounded number of
/// multi-MiB payloads in this node's memory. 64 is well above the 96-PUTs-
/// over-5-minutes burst that #6679 reported, given that 4 run at once.
pub(crate) const PER_CLIENT_QUEUED_STREAMING_PUTS: usize = 64;

/// Why a streaming PUT was not admitted.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PutAdmissionError {
    /// The client already has [`PER_CLIENT_QUEUED_STREAMING_PUTS`] waiting.
    QueueFull,
    /// The client disconnected while the PUT was waiting.
    ClientGone,
}

struct ClientSlot {
    permits: Arc<Semaphore>,
    /// PUTs that have registered and not yet obtained a permit (or given up).
    /// Changed only under the entry's shard guard.
    waiting: usize,
}

/// Per-node table of per-client streaming-PUT permits.
pub(crate) struct ClientPutAdmission {
    per_client: usize,
    max_waiting: usize,
    clients: DashMap<ClientId, ClientSlot>,
}

impl Default for ClientPutAdmission {
    fn default() -> Self {
        Self::new(PER_CLIENT_STREAMING_PUTS, PER_CLIENT_QUEUED_STREAMING_PUTS)
    }
}

/// A held streaming-PUT permit. Dropping it releases the permit and removes
/// the client's entry once nothing is running or waiting for that client.
#[must_use = "dropping the permit immediately admits the client's next PUT"]
pub(crate) struct ClientPutPermit {
    permit: Option<OwnedSemaphorePermit>,
    admission: Arc<ClientPutAdmission>,
    client_id: ClientId,
}

impl std::fmt::Debug for ClientPutPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientPutPermit")
            .field("client_id", &self.client_id)
            .finish()
    }
}

impl Drop for ClientPutPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.admission.forget_if_idle(self.client_id);
    }
}

/// Undoes a waiter's registration if its wait is cancelled or fails, so the
/// `waiting` count cannot leak when the future holding it is dropped.
struct WaitRegistration<'a> {
    admission: &'a ClientPutAdmission,
    client_id: ClientId,
    permits: &'a Arc<Semaphore>,
}

impl Drop for WaitRegistration<'_> {
    fn drop(&mut self) {
        // The slot may have been replaced after a disconnect removed it; only
        // the slot this waiter registered with is decremented.
        let per_client = self.admission.per_client;
        self.admission
            .clients
            .remove_if_mut(&self.client_id, |_, slot| {
                if !Arc::ptr_eq(&slot.permits, self.permits) {
                    return false;
                }
                slot.waiting = slot.waiting.saturating_sub(1);
                slot.waiting == 0 && Self::idle(slot, per_client)
            });
    }
}

impl WaitRegistration<'_> {
    fn idle(slot: &ClientSlot, per_client: usize) -> bool {
        slot.permits.is_closed() || slot.permits.available_permits() == per_client
    }
}

impl ClientPutAdmission {
    pub(crate) fn new(per_client: usize, max_waiting: usize) -> Self {
        assert!(per_client > 0, "a client must be able to run a PUT");
        Self {
            per_client,
            max_waiting,
            clients: DashMap::new(),
        }
    }

    /// Wait for a permit for one of `client_id`'s streaming PUTs.
    ///
    /// Returns immediately when the client has a free permit. Otherwise waits
    /// behind the client's earlier PUTs, unless [`Self::max_waiting`] are
    /// already waiting, in which case it is refused.
    pub(crate) async fn acquire(
        self: &Arc<Self>,
        client_id: ClientId,
    ) -> Result<ClientPutPermit, PutAdmissionError> {
        let permits = {
            // The shard guard is released at the end of this block, before
            // any `.await`.
            let mut slot = self.clients.entry(client_id).or_insert_with(|| ClientSlot {
                permits: Arc::new(Semaphore::new(self.per_client)),
                waiting: 0,
            });
            if slot.permits.is_closed() {
                return Err(PutAdmissionError::ClientGone);
            }
            if slot.waiting >= self.max_waiting {
                return Err(PutAdmissionError::QueueFull);
            }
            slot.waiting += 1;
            slot.permits.clone()
        };
        let registration = WaitRegistration {
            admission: self,
            client_id,
            permits: &permits,
        };
        let acquired = permits.clone().acquire_owned().await;
        // Decrements `waiting`; the slot stays while the permit is held,
        // because a held permit makes it non-idle.
        drop(registration);
        match acquired {
            Ok(permit) => Ok(ClientPutPermit {
                permit: Some(permit),
                admission: self.clone(),
                client_id,
            }),
            Err(_closed) => Err(PutAdmissionError::ClientGone),
        }
    }

    /// End every PUT of `client_id` still waiting for a permit, and forget
    /// the client. PUTs already running keep their permits until they finish.
    pub(crate) fn client_disconnected(&self, client_id: ClientId) {
        if let Some((_, slot)) = self.clients.remove(&client_id) {
            slot.permits.close();
        }
    }

    fn forget_if_idle(&self, client_id: ClientId) {
        let per_client = self.per_client;
        self.clients.remove_if(&client_id, |_, slot| {
            slot.waiting == 0 && WaitRegistration::idle(slot, per_client)
        });
    }

    /// Clients with a streaming PUT running or waiting.
    #[cfg(test)]
    pub(crate) fn tracked_clients(&self) -> usize {
        self.clients.len()
    }

    /// Streaming PUTs of `client_id` waiting for a permit.
    #[cfg(test)]
    pub(crate) fn waiting(&self, client_id: ClientId) -> usize {
        self.clients.get(&client_id).map_or(0, |slot| slot.waiting)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    fn admission(per_client: usize, max_waiting: usize) -> Arc<ClientPutAdmission> {
        Arc::new(ClientPutAdmission::new(per_client, max_waiting))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn caps_concurrent_puts_per_client() {
        let adm = admission(2, 8);
        let client = ClientId::next();
        let a = adm.acquire(client).await.unwrap();
        let _b = adm.acquire(client).await.unwrap();

        let mut third = Box::pin(adm.acquire(client));
        assert!(
            (&mut third).now_or_never().is_none(),
            "a third PUT must wait while two are in flight"
        );
        assert_eq!(adm.waiting(client), 1);

        drop(a);
        let _c = third.await.expect("admitted once a permit is released");
        assert_eq!(adm.waiting(client), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn other_clients_are_not_affected() {
        let adm = admission(1, 8);
        let busy = ClientId::next();
        let _held = adm.acquire(busy).await.unwrap();
        let mut queued = Box::pin(adm.acquire(busy));
        assert!((&mut queued).now_or_never().is_none());

        let other = ClientId::next();
        assert!(
            adm.acquire(other).now_or_never().is_some(),
            "another client's PUT must be admitted at once"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refuses_beyond_the_waiting_bound() {
        let adm = admission(1, 2);
        let client = ClientId::next();
        let _held = adm.acquire(client).await.unwrap();
        let mut w1 = Box::pin(adm.acquire(client));
        let mut w2 = Box::pin(adm.acquire(client));
        assert!((&mut w1).now_or_never().is_none());
        assert!((&mut w2).now_or_never().is_none());

        let refused = adm.acquire(client).now_or_never().expect("refused at once");
        assert_eq!(refused.unwrap_err(), PutAdmissionError::QueueFull);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_waiter_frees_its_queue_slot() {
        let adm = admission(1, 1);
        let client = ClientId::next();
        let _held = adm.acquire(client).await.unwrap();
        let mut w = Box::pin(adm.acquire(client));
        assert!((&mut w).now_or_never().is_none());
        drop(w);
        assert_eq!(adm.waiting(client), 0);
        let mut again = Box::pin(adm.acquire(client));
        assert!(
            (&mut again).now_or_never().is_none(),
            "the slot freed by the cancelled waiter must be usable (waits, not refused)"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_ends_waiting_puts_and_forgets_the_client() {
        let adm = admission(1, 8);
        let client = ClientId::next();
        let held = adm.acquire(client).await.unwrap();
        let waiter = tokio::spawn({
            let adm = adm.clone();
            async move { adm.acquire(client).await.map(|_| ()) }
        });
        tokio::task::yield_now().await;
        assert_eq!(adm.waiting(client), 1);

        adm.client_disconnected(client);
        assert_eq!(
            waiter.await.unwrap(),
            Err(PutAdmissionError::ClientGone),
            "a waiting PUT must not start for a client that is gone"
        );
        assert_eq!(adm.tracked_clients(), 0);
        // The running PUT finishing afterwards must not resurrect anything.
        drop(held);
        assert_eq!(adm.tracked_clients(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn entry_removed_once_idle() {
        let adm = admission(2, 8);
        let client = ClientId::next();
        let a = adm.acquire(client).await.unwrap();
        let b = adm.acquire(client).await.unwrap();
        assert_eq!(adm.tracked_clients(), 1);
        drop(a);
        assert_eq!(adm.tracked_clients(), 1, "one PUT still running");
        drop(b);
        assert_eq!(adm.tracked_clients(), 0);
    }
}
