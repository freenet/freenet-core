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
//! refused. A "client" is one client-API connection (a `ClientId`), not a user
//! or an address: a client with several connections gets this bound on each.
//!
//! Which PUTs count is decided on the same size estimate the PUT driver uses
//! for its streaming timeouts (state plus contract code plus parameters,
//! `client_put_payload_size`). Contract code alone is often above the 64 KiB
//! threshold, so in practice most PUTs that carry a contract count, including
//! ones whose first hop already holds the code and so receives less.
//!
//! # What a permit covers
//!
//! The permit is held by the PUT driver from the moment it is spawned until the
//! PUT itself has finished (it rides on the driver's `InflightPutGuard`), so a
//! follow-up subscription, which can run for minutes under
//! `blocking_subscribe`, does not hold it. It bounds DRIVERS, not transport
//! streams: when a driver finishes early (it reports a locally stored PUT as a
//! success after its attempt timed out), the stream it started may still be
//! sending until the transport gives up on it, so a client can briefly have
//! more than [`PER_CLIENT_STREAMING_PUTS`] streams on the wire.
//!
//! # Ordering
//!
//! A queued PUT has not been stored locally yet, and may stay queued for
//! minutes. Without a hold, the client's later GET, SUBSCRIBE or UPDATE of the
//! same contract would run during that time and fail on a contract the node
//! does not have. So those requests wait while the client has a PUT of that
//! contract queued ([`ClientPutAdmission::wait_for_queued_put`]). They are
//! released when the PUT is ADMITTED, not when it is stored: from there the
//! two race exactly as an uncapped PUT and a pipelined request always have.
//! The hold removes the new failure the cap would add; it does not order
//! requests more strictly than before. Requests for other contracts, and
//! other clients' requests, are not held.
//!
//! # Limits
//!
//! A queued PUT has no deadline of its own. It waits until the client's
//! earlier PUTs finish, which in the slow-uplink case this module exists for
//! can be minutes per round, and it still runs if the client stopped waiting
//! for the reply while keeping its connection open. That is what happened
//! before this bound too (every such PUT ran at once); the bound only changes
//! when it runs.
//!
//! A request held behind a queued PUT has no deadline either: it waits as
//! long as any PUT of that contract from its client is queued, including PUTs
//! queued after it. Both are bounded by the client's own queue
//! ([`PER_CLIENT_QUEUED_STREAMING_PUTS`]).
//!
//! Only streaming PUTs from client connections are counted. A PUT under the
//! streaming threshold is neither capped nor ordered behind a queued one, and
//! a PUT a delegate issues through the executor does not pass through here.
//!
//! The state is per node (owned by `OpManager`), not process-global, so
//! simulated nodes sharing a process do not share permits. An entry exists
//! only while its client has a streaming PUT running or waiting, and a client
//! disconnect closes its semaphore, so its waiting PUTs end at once instead of
//! being started for a client that is gone.

use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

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
/// The bound exists so that one client connection cannot park an unbounded
/// number of multi-MiB payloads in this node's memory (it is per connection,
/// so it does not bound the node as a whole). With 4 running, a client can
/// have 68 PUTs outstanding at once: #6679's 96 PUTs, spread over 5 minutes
/// while earlier ones completed, stay under it, but the same 96 sent in one
/// burst would have 28 refused.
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
    /// The contracts of those waiting PUTs, with a count each. Changed only
    /// under the entry's shard guard, together with `waiting`.
    queued: HashMap<ContractInstanceId, usize>,
    /// Woken whenever `queued` loses an entry or the slot is removed.
    queue_changed: Arc<Notify>,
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

/// Undoes a waiter's registration when its wait ends for any reason (permit
/// granted, slot closed, or the waiting future dropped), so `waiting` and
/// `queued` cannot leak and requests held behind this PUT are released.
struct WaitRegistration<'a> {
    admission: &'a ClientPutAdmission,
    client_id: ClientId,
    key: ContractInstanceId,
    permits: &'a Arc<Semaphore>,
    queue_changed: Arc<Notify>,
}

impl Drop for WaitRegistration<'_> {
    fn drop(&mut self) {
        // The slot may have been replaced after a disconnect removed it; only
        // the slot this waiter registered with is decremented.
        let per_client = self.admission.per_client;
        let key = self.key;
        self.admission
            .clients
            .remove_if_mut(&self.client_id, |_, slot| {
                if !Arc::ptr_eq(&slot.permits, self.permits) {
                    return false;
                }
                slot.waiting = slot.waiting.saturating_sub(1);
                if let Some(count) = slot.queued.get_mut(&key) {
                    *count = count.saturating_sub(1);
                    if *count == 0 {
                        slot.queued.remove(&key);
                    }
                }
                slot.waiting == 0 && Self::idle(slot, per_client)
            });
        // Outside the shard guard: wakes requests held behind this PUT.
        self.queue_changed.notify_waiters();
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
        // `waiting` also counts a PUT on its way to a free permit, so a bound
        // of 0 would refuse every PUT.
        assert!(max_waiting > 0, "a PUT must be able to register");
        Self {
            per_client,
            max_waiting,
            clients: crate::util::compact_dashmap::compact_dashmap(),
        }
    }

    /// Wait for a permit for one of `client_id`'s streaming PUTs of `key`.
    ///
    /// Returns immediately when the client has a free permit. Otherwise waits
    /// behind the client's earlier PUTs, unless `max_waiting` are already
    /// waiting, in which case it is refused. While it waits, the client's
    /// requests for `key` that call [`Self::wait_for_queued_put`] wait too.
    pub(crate) async fn acquire(
        self: &Arc<Self>,
        client_id: ClientId,
        key: ContractInstanceId,
    ) -> Result<ClientPutPermit, PutAdmissionError> {
        let (permits, queue_changed) = {
            // The shard guard is released at the end of this block, before
            // any `.await`.
            let mut slot = self.clients.entry(client_id).or_insert_with(|| ClientSlot {
                permits: Arc::new(Semaphore::new(self.per_client)),
                waiting: 0,
                queued: HashMap::new(),
                queue_changed: Arc::new(Notify::new()),
            });
            if slot.permits.is_closed() {
                return Err(PutAdmissionError::ClientGone);
            }
            if slot.waiting >= self.max_waiting {
                return Err(PutAdmissionError::QueueFull);
            }
            if slot.waiting == 0 && slot.permits.available_permits() == 0 {
                // Once per queueing episode, so a burst logs one line.
                tracing::info!(
                    %client_id,
                    in_flight = self.per_client,
                    "Client is at its streaming-PUT limit; further PUTs wait (#6679)"
                );
            }
            slot.waiting += 1;
            *slot.queued.entry(key).or_insert(0) += 1;
            (slot.permits.clone(), slot.queue_changed.clone())
        };
        let registration = WaitRegistration {
            admission: self,
            client_id,
            key,
            permits: &permits,
            queue_changed,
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

    /// Wait while `client_id` has a PUT of `key` waiting for a permit, so the
    /// client's later request for that contract does not overtake its PUT.
    /// Returns at once in the common case (no PUT of `key` queued).
    pub(crate) async fn wait_for_queued_put(&self, client_id: ClientId, key: ContractInstanceId) {
        loop {
            let queue_changed = match self.clients.get(&client_id) {
                Some(slot) if slot.queued.contains_key(&key) => slot.queue_changed.clone(),
                _ => return,
            };
            let notified = queue_changed.notified();
            tokio::pin!(notified);
            // Register for the wake-up before re-checking, so a PUT admitted
            // between the check above and the await below is not missed.
            notified.as_mut().enable();
            match self.clients.get(&client_id) {
                // A slot replaced since the first check has a different
                // `Notify`; go round again and wait on the current one.
                Some(slot) if !Arc::ptr_eq(&slot.queue_changed, &queue_changed) => continue,
                Some(slot) if slot.queued.contains_key(&key) => {}
                _ => return,
            }
            notified.await;
        }
    }

    /// End every PUT of `client_id` still waiting for a permit, and forget
    /// the client. PUTs already running keep their permits until they finish.
    pub(crate) fn client_disconnected(&self, client_id: ClientId) {
        if let Some((_, slot)) = self.clients.remove(&client_id) {
            slot.permits.close();
            slot.queue_changed.notify_waiters();
        }
    }

    /// Remove the client's entry if nothing is running or waiting. Not tied
    /// to the slot the permit came from (no `Arc::ptr_eq`, unlike
    /// `WaitRegistration`): removing an idle replacement slot is equally
    /// correct, since an idle slot holds nothing.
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

    /// Await `fut`, failing the test instead of hanging if it never completes.
    async fn within<F: std::future::Future>(fut: F) -> F::Output {
        tokio::time::timeout(std::time::Duration::from_secs(30), fut)
            .await
            .expect("timed out: the future this test waits on never completed")
    }

    fn key() -> ContractInstanceId {
        ContractInstanceId::new([7u8; 32])
    }

    fn admission(per_client: usize, max_waiting: usize) -> Arc<ClientPutAdmission> {
        Arc::new(ClientPutAdmission::new(per_client, max_waiting))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn caps_concurrent_puts_per_client() {
        let adm = admission(2, 8);
        let client = ClientId::next();
        let a = adm.acquire(client, key()).await.unwrap();
        let _b = adm.acquire(client, key()).await.unwrap();

        let mut third = Box::pin(adm.acquire(client, key()));
        assert!(
            (&mut third).now_or_never().is_none(),
            "a third PUT must wait while two are in flight"
        );
        assert_eq!(adm.waiting(client), 1);

        drop(a);
        let _c = within(third)
            .await
            .expect("admitted once a permit is released");
        assert_eq!(adm.waiting(client), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn other_clients_are_not_affected() {
        let adm = admission(1, 8);
        let busy = ClientId::next();
        let _held = adm.acquire(busy, key()).await.unwrap();
        let mut queued = Box::pin(adm.acquire(busy, key()));
        assert!((&mut queued).now_or_never().is_none());

        let other = ClientId::next();
        assert!(
            adm.acquire(other, key()).now_or_never().is_some(),
            "another client's PUT must be admitted at once"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refuses_beyond_the_waiting_bound() {
        let adm = admission(1, 2);
        let client = ClientId::next();
        let _held = adm.acquire(client, key()).await.unwrap();
        let mut w1 = Box::pin(adm.acquire(client, key()));
        let mut w2 = Box::pin(adm.acquire(client, key()));
        assert!((&mut w1).now_or_never().is_none());
        assert!((&mut w2).now_or_never().is_none());

        let refused = adm
            .acquire(client, key())
            .now_or_never()
            .expect("refused at once");
        assert_eq!(refused.unwrap_err(), PutAdmissionError::QueueFull);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_waiter_frees_its_queue_slot() {
        let adm = admission(1, 1);
        let client = ClientId::next();
        let _held = adm.acquire(client, key()).await.unwrap();
        let mut w = Box::pin(adm.acquire(client, key()));
        assert!((&mut w).now_or_never().is_none());
        drop(w);
        assert_eq!(adm.waiting(client), 0);
        let mut again = Box::pin(adm.acquire(client, key()));
        assert!(
            (&mut again).now_or_never().is_none(),
            "the slot freed by the cancelled waiter must be usable (waits, not refused)"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disconnect_ends_waiting_puts_and_forgets_the_client() {
        let adm = admission(1, 8);
        let client = ClientId::next();
        let held = adm.acquire(client, key()).await.unwrap();
        let waiter = tokio::spawn({
            let adm = adm.clone();
            async move { adm.acquire(client, key()).await.map(|_| ()) }
        });
        tokio::task::yield_now().await;
        assert_eq!(adm.waiting(client), 1);

        adm.client_disconnected(client);
        assert_eq!(
            within(waiter).await.unwrap(),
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
        let a = adm.acquire(client, key()).await.unwrap();
        let b = adm.acquire(client, key()).await.unwrap();
        assert_eq!(adm.tracked_clients(), 1);
        drop(a);
        assert_eq!(adm.tracked_clients(), 1, "one PUT still running");
        drop(b);
        assert_eq!(adm.tracked_clients(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn request_for_a_queued_contract_waits_behind_its_put() {
        let adm = admission(1, 8);
        let client = ClientId::next();
        let held = adm
            .acquire(client, ContractInstanceId::new([1u8; 32]))
            .await
            .unwrap();

        // Nothing queued: returns at once.
        assert!(
            adm.wait_for_queued_put(client, key())
                .now_or_never()
                .is_some()
        );

        let mut put = Box::pin(adm.acquire(client, key()));
        assert!((&mut put).now_or_never().is_none());

        let mut same = Box::pin(adm.wait_for_queued_put(client, key()));
        assert!(
            (&mut same).now_or_never().is_none(),
            "a request for the queued PUT's contract must wait behind it"
        );
        let other_key = ContractInstanceId::new([2u8; 32]);
        assert!(
            adm.wait_for_queued_put(client, other_key)
                .now_or_never()
                .is_some(),
            "requests for other contracts are not held"
        );
        assert!(
            adm.wait_for_queued_put(ClientId::next(), key())
                .now_or_never()
                .is_some(),
            "other clients are not held"
        );

        drop(held);
        let _admitted = within(put).await.unwrap();
        assert!(
            same.now_or_never().is_some(),
            "admitting the PUT releases the held request"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn held_request_released_when_its_put_is_cancelled_or_disconnected() {
        let adm = admission(1, 8);
        let client = ClientId::next();
        let _held = adm
            .acquire(client, ContractInstanceId::new([1u8; 32]))
            .await
            .unwrap();

        let mut put = Box::pin(adm.acquire(client, key()));
        assert!((&mut put).now_or_never().is_none());
        let mut same = Box::pin(adm.wait_for_queued_put(client, key()));
        assert!((&mut same).now_or_never().is_none());
        drop(put);
        assert!(
            same.now_or_never().is_some(),
            "a cancelled PUT must release the request held behind it"
        );

        let mut put = Box::pin(adm.acquire(client, key()));
        assert!((&mut put).now_or_never().is_none());
        let mut same = Box::pin(adm.wait_for_queued_put(client, key()));
        assert!((&mut same).now_or_never().is_none());
        adm.client_disconnected(client);
        assert!(same.now_or_never().is_some());
        assert!(matches!(
            put.now_or_never().expect("woken by close"),
            Err(PutAdmissionError::ClientGone)
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn held_until_every_queued_put_of_the_contract_is_admitted() {
        let adm = admission(1, 8);
        let client = ClientId::next();
        let held = adm
            .acquire(client, ContractInstanceId::new([1u8; 32]))
            .await
            .unwrap();

        let mut first = Box::pin(adm.acquire(client, key()));
        let mut second = Box::pin(adm.acquire(client, key()));
        assert!((&mut first).now_or_never().is_none());
        assert!((&mut second).now_or_never().is_none());
        let mut same = Box::pin(adm.wait_for_queued_put(client, key()));
        assert!((&mut same).now_or_never().is_none());

        drop(held);
        let first_permit = within(first).await.unwrap();
        assert!(
            (&mut same).now_or_never().is_none(),
            "a second PUT of the contract is still queued, so the request stays held"
        );

        drop(first_permit);
        let _second_permit = within(second).await.unwrap();
        assert!(
            same.now_or_never().is_some(),
            "released once the last queued PUT of the contract is admitted"
        );
    }

    #[test]
    #[should_panic(expected = "a PUT must be able to register")]
    fn zero_waiting_bound_is_rejected() {
        let _ = ClientPutAdmission::new(1, 0);
    }
}
