//! Progress of streamed client GETs, readable from the HTTP gateway (#6639).
//!
//! The GET driver samples a streamed reply's received-fragment count about
//! once a second while it assembles the body. It records each increase here,
//! keyed by the requested contract, so the gateway can tell a fetch that is
//! still receiving bytes from one that has stalled. Without it the gateway
//! can only see "no reply yet", and a fixed wait cuts off slow but healthy
//! transfers.
//!
//! One registry per node (owned by the `OpManager`, handed to the HTTP layer
//! through `set_op_manager`), never a process global: simulations and tests
//! run several nodes in one process, and a global would let one node's
//! progress extend another's wait for the same contract. Entries exist only
//! while an assembly is running (see [`GetProgressGuard`]), so the map is
//! bounded by the number of streams being assembled.

use std::sync::Arc;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::Instant;

use super::compact_dashmap::compact_dashmap;

#[derive(Debug)]
struct Entry {
    /// Assemblies currently running for this contract.
    active: usize,
    /// Fragments seen at the last observation, to detect growth.
    fragments: usize,
    /// Last time the fragment count grew (or the assembly started).
    last_progress: Instant,
}

/// A node's streamed-GET progress, by contract.
#[derive(Debug)]
pub(crate) struct GetProgress {
    map: DashMap<ContractInstanceId, Entry>,
}

impl Default for GetProgress {
    fn default() -> Self {
        Self {
            map: compact_dashmap(),
        }
    }
}

impl GetProgress {
    /// When a streamed GET for `instance_id` last made progress, or `None`
    /// when no assembly for it is running.
    pub(crate) fn last_progress(&self, instance_id: &ContractInstanceId) -> Option<Instant> {
        self.map.get(instance_id).map(|e| e.last_progress)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
}

/// Marks a streamed GET assembly for a contract as running. Dropping it
/// (success, failure or cancellation) removes the contract's entry once no
/// assembly for it remains.
#[must_use = "dropping the guard immediately clears the progress entry"]
pub(crate) struct GetProgressGuard {
    registry: Arc<GetProgress>,
    instance_id: ContractInstanceId,
}

impl GetProgressGuard {
    pub(crate) fn start(registry: &Arc<GetProgress>, instance_id: ContractInstanceId) -> Self {
        let now = Instant::now();
        registry
            .map
            .entry(instance_id)
            .and_modify(|e| {
                e.active += 1;
                e.last_progress = now;
            })
            .or_insert(Entry {
                active: 1,
                fragments: 0,
                last_progress: now,
            });
        Self {
            registry: registry.clone(),
            instance_id,
        }
    }

    /// Record the stream's current received-fragment count; counts as
    /// progress only when it grew since the last observation.
    pub(crate) fn observe(&self, fragments: usize) {
        if let Some(mut e) = self.registry.map.get_mut(&self.instance_id) {
            if fragments > e.fragments {
                e.fragments = fragments;
                e.last_progress = Instant::now();
            }
        }
    }
}

impl Drop for GetProgressGuard {
    fn drop(&mut self) {
        if let dashmap::mapref::entry::Entry::Occupied(mut e) =
            self.registry.map.entry(self.instance_id)
        {
            if e.get().active <= 1 {
                e.remove();
            } else {
                e.get_mut().active -= 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn id(n: u8) -> ContractInstanceId {
        ContractInstanceId::new([n; 32])
    }

    #[tokio::test(start_paused = true)]
    async fn progress_advances_only_when_fragments_grow() {
        let reg = Arc::new(GetProgress::default());
        let key = id(1);
        assert!(reg.last_progress(&key).is_none());
        let guard = GetProgressGuard::start(&reg, key);
        let started = reg.last_progress(&key).unwrap();

        tokio::time::advance(Duration::from_secs(5)).await;
        guard.observe(0);
        assert_eq!(
            reg.last_progress(&key),
            Some(started),
            "no growth, no progress"
        );

        guard.observe(10);
        let grew = reg.last_progress(&key).unwrap();
        assert!(grew > started);

        tokio::time::advance(Duration::from_secs(5)).await;
        guard.observe(10);
        assert_eq!(reg.last_progress(&key), Some(grew), "same count is a stall");
    }

    #[tokio::test]
    async fn entry_is_removed_when_the_last_guard_drops() {
        let reg = Arc::new(GetProgress::default());
        let key = id(2);
        let a = GetProgressGuard::start(&reg, key);
        let b = GetProgressGuard::start(&reg, key);
        drop(a);
        assert!(
            reg.last_progress(&key).is_some(),
            "one assembly still running"
        );
        drop(b);
        assert_eq!(reg.len(), 0, "entry must not leak");
    }

    #[tokio::test]
    async fn registries_do_not_share_progress() {
        let (a, b) = (
            Arc::new(GetProgress::default()),
            Arc::new(GetProgress::default()),
        );
        let _guard = GetProgressGuard::start(&a, id(3));
        assert!(
            b.last_progress(&id(3)).is_none(),
            "another node's fetch is invisible"
        );
    }
}
