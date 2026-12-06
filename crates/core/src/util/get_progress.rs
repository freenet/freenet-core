//! Progress of streamed client GETs, readable from the HTTP gateway (#6639).
//!
//! The GET driver samples a streamed reply's received-fragment count about
//! once a second while it assembles the body. It records each increase here,
//! keyed by the client that asked and the contract, so the gateway can tell a
//! fetch that is still receiving bytes from one that has stalled. Without it
//! the gateway can only see "no reply yet", and a fixed wait cuts off slow but
//! healthy transfers.
//!
//! Keyed by client as well as contract so that an unrelated GET of the same
//! contract (another client, a sub-operation) cannot keep a stalled fetch
//! alive or mask its stall. The key is the transient client the gateway
//! registered for its own fetch; the GET driver learns it from
//! [`CLIENT_SCOPE`], set where the client's GET is started.
//!
//! One registry per node (owned by the `OpManager`, handed to the HTTP layer
//! through `set_op_manager`), never a process global: simulations and tests
//! run several nodes in one process.
//!
//! An entry outlives its last assembly for [`RETAIN`], with `last_progress`
//! set to the moment the assembly ended. That keeps the gateway's stall timer
//! running across the gap between retry attempts and through the post-assembly
//! store, which report no fragments of their own. Entries older than that are
//! swept whenever an assembly starts, and the gateway forgets its own entry
//! when its fetch ends, so the map is bounded by the streams recently
//! assembled.
//!
//! Times are `tokio::time::Instant`: the consumer is the HTTP gateway's wait,
//! which runs on tokio's clock (as the rest of `server/` does), and under
//! `start_paused` tests that clock is deterministic. Nothing here feeds a
//! simulated decision.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::Instant;

use super::compact_dashmap::compact_dashmap;
use crate::client_events::ClientId;

/// How long an entry outlives its last assembly.
pub(crate) const RETAIN: Duration = Duration::from_secs(60);

tokio::task_local! {
    /// The client whose GET the current driver task serves, if any. Set by
    /// `start_client_get`; unset on relay and sub-operation tasks, which have
    /// no HTTP waiter to inform.
    pub(crate) static CLIENT_SCOPE: ClientId;
}

type Key = (ClientId, ContractInstanceId);

#[derive(Debug)]
struct Entry {
    /// Assemblies currently running for this key.
    active: usize,
    /// Last time any of them gained a fragment, or the last one ended.
    last_progress: Instant,
}

/// A node's streamed-GET progress, by client and contract.
#[derive(Debug)]
pub(crate) struct GetProgress {
    map: DashMap<Key, Entry>,
}

impl Default for GetProgress {
    fn default() -> Self {
        Self {
            map: compact_dashmap(),
        }
    }
}

impl GetProgress {
    /// When the client's GET for `instance_id` last made progress, or `None`
    /// when it has none running and none ended within [`RETAIN`].
    pub(crate) fn last_progress(
        &self,
        client_id: ClientId,
        instance_id: &ContractInstanceId,
    ) -> Option<Instant> {
        let entry = self.map.get(&(client_id, *instance_id))?;
        (entry.active > 0 || entry.last_progress.elapsed() <= RETAIN).then_some(entry.last_progress)
    }

    /// Drop the entry for a fetch that has ended.
    pub(crate) fn forget(&self, client_id: ClientId, instance_id: &ContractInstanceId) {
        self.map
            .remove_if(&(client_id, *instance_id), |_, e| e.active == 0);
    }

    fn touch(&self, key: &Key) {
        if let Some(mut e) = self.map.get_mut(key) {
            e.last_progress = Instant::now();
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
}

/// Marks one streamed GET assembly as running. Dropping it (success, failure
/// or cancellation) counts as the last sign of life and leaves the entry for
/// [`RETAIN`].
#[must_use = "dropping the guard immediately ends the assembly's progress"]
pub(crate) struct GetProgressGuard {
    registry: Arc<GetProgress>,
    key: Key,
    /// Highest fragment count this assembly has reported. Per assembly: a
    /// retry attempt starts again from zero and must still count as growth.
    fragments: AtomicUsize,
}

impl GetProgressGuard {
    pub(crate) fn start(
        registry: &Arc<GetProgress>,
        client_id: ClientId,
        instance_id: ContractInstanceId,
    ) -> Self {
        let now = Instant::now();
        registry.map.retain(|_, e| {
            e.active > 0 || now.saturating_duration_since(e.last_progress) <= RETAIN
        });
        let key = (client_id, instance_id);
        registry
            .map
            .entry(key)
            .and_modify(|e| {
                e.active += 1;
                e.last_progress = now;
            })
            .or_insert(Entry {
                active: 1,
                last_progress: now,
            });
        Self {
            registry: registry.clone(),
            key,
            fragments: AtomicUsize::new(0),
        }
    }

    /// Start a guard for the client the current task serves, or `None` on a
    /// task that serves no client (relay, sub-operation).
    pub(crate) fn for_current_client(
        registry: &Arc<GetProgress>,
        instance_id: ContractInstanceId,
    ) -> Option<Self> {
        let client_id = CLIENT_SCOPE.try_with(|c| *c).ok()?;
        Some(Self::start(registry, client_id, instance_id))
    }

    /// Record the stream's current received-fragment count; counts as
    /// progress only when it grew since this assembly's last observation.
    pub(crate) fn observe(&self, fragments: usize) {
        if fragments > self.fragments.fetch_max(fragments, Ordering::Relaxed) {
            self.registry.touch(&self.key);
        }
    }
}

impl Drop for GetProgressGuard {
    fn drop(&mut self) {
        if let Some(mut e) = self.registry.map.get_mut(&self.key) {
            e.active = e.active.saturating_sub(1);
            e.last_progress = Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: u8) -> ContractInstanceId {
        ContractInstanceId::new([n; 32])
    }

    fn client(n: usize) -> ClientId {
        ClientId(n)
    }

    #[tokio::test(start_paused = true)]
    async fn progress_advances_only_when_fragments_grow() {
        let reg = Arc::new(GetProgress::default());
        let (c, key) = (client(1), id(1));
        assert!(reg.last_progress(c, &key).is_none());
        let guard = GetProgressGuard::start(&reg, c, key);
        let started = reg.last_progress(c, &key).unwrap();

        tokio::time::advance(Duration::from_secs(5)).await;
        guard.observe(0);
        assert_eq!(reg.last_progress(c, &key), Some(started), "no growth");

        guard.observe(10);
        let grew = reg.last_progress(c, &key).unwrap();
        assert!(grew > started);

        tokio::time::advance(Duration::from_secs(5)).await;
        guard.observe(10);
        assert_eq!(
            reg.last_progress(c, &key),
            Some(grew),
            "same count is a stall"
        );
    }

    /// The count is per assembly: a retry attempt restarts at zero and its
    /// first fragments are still progress, and a second assembly of the same
    /// contract does not have to pass the first one's count.
    #[tokio::test(start_paused = true)]
    async fn the_fragment_count_is_per_assembly() {
        let reg = Arc::new(GetProgress::default());
        let (c, key) = (client(1), id(1));
        let first = GetProgressGuard::start(&reg, c, key);
        first.observe(500);
        drop(first);

        tokio::time::advance(Duration::from_secs(10)).await;
        let second = GetProgressGuard::start(&reg, c, key);
        tokio::time::advance(Duration::from_secs(10)).await;
        let before = reg.last_progress(c, &key).unwrap();
        second.observe(3);
        assert!(
            reg.last_progress(c, &key).unwrap() > before,
            "3 fragments on a fresh assembly are progress though 500 were seen before"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_gap_between_assemblies_counts_from_the_last_one_ending() {
        let reg = Arc::new(GetProgress::default());
        let (c, key) = (client(1), id(1));
        let guard = GetProgressGuard::start(&reg, c, key);
        guard.observe(10);
        tokio::time::advance(Duration::from_secs(20)).await;
        drop(guard);
        let ended = reg
            .last_progress(c, &key)
            .expect("kept after the guard drops");

        tokio::time::advance(Duration::from_secs(RETAIN.as_secs() + 1)).await;
        assert!(
            reg.last_progress(c, &key).is_none(),
            "stale entries read as none"
        );
        assert!(ended > Instant::now() - Duration::from_secs(RETAIN.as_secs() + 2));
        // Starting another assembly sweeps the stale entry.
        let _other = GetProgressGuard::start(&reg, client(2), id(2));
        assert_eq!(reg.len(), 1, "stale entry must be swept");
    }

    #[tokio::test]
    async fn forget_removes_an_idle_entry_only() {
        let reg = Arc::new(GetProgress::default());
        let (c, key) = (client(1), id(1));
        let guard = GetProgressGuard::start(&reg, c, key);
        reg.forget(c, &key);
        assert_eq!(reg.len(), 1, "a running assembly keeps its entry");
        drop(guard);
        reg.forget(c, &key);
        assert_eq!(reg.len(), 0, "an idle entry is forgotten");
    }

    #[tokio::test]
    async fn other_clients_contracts_and_registries_are_invisible() {
        let (a, b) = (
            Arc::new(GetProgress::default()),
            Arc::new(GetProgress::default()),
        );
        let _guard = GetProgressGuard::start(&a, client(1), id(3));
        assert!(
            a.last_progress(client(2), &id(3)).is_none(),
            "another client"
        );
        assert!(
            a.last_progress(client(1), &id(4)).is_none(),
            "another contract"
        );
        assert!(b.last_progress(client(1), &id(3)).is_none(), "another node");
        assert!(a.last_progress(client(1), &id(3)).is_some());
    }
}
