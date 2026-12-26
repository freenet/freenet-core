//! Short holds that keep a contract from being evicted while a SUBSCRIBE that
//! passed through this node is still recording its subscriber.
//!
//! A node answers `Subscribed` first, then fetches the contract, then records
//! the downstream subscriber. Between the fetch and the record the contract has
//! no subscriber, so on a node at its limit of unsubscribed contracts it was
//! often the next one evicted. The subscriber was then never recorded, and the
//! requester, already told `Subscribed`, got no updates through this node until
//! its next renewal.
//!
//! While a hold lasts, eviction ranks the contract as if it had one downstream
//! subscriber. The hold registers nothing: it does not make the contract
//! `contract_in_use`, renew it, or send it updates.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use freenet_stdlib::prelude::ContractInstanceId;
use parking_lot::RwLock;
use tokio::time::Instant;

/// Most contracts held at once. Past it a SUBSCRIBE gets no hold and its
/// contract can be evicted before the subscriber is recorded, as before holds
/// existed; the refusal is counted and logged. This bounds how far a flood of
/// SUBSCRIBEs can push a node over its limit of unsubscribed contracts. The
/// busiest gateway admitted at most 299 contracts in any 10 s over 57 hours
/// (December 2026).
pub(crate) const MAX_SUBSCRIBER_HOLDS: usize = 512;

/// Longest a hold protects its contract, counted from the first SUBSCRIBE that
/// took one. Later SUBSCRIBEs that overlap it do not extend it, so a stream of
/// them cannot keep a contract from eviction. The body fetch it covers waits at
/// most 2 s (`CONTRACT_WAIT_TIMEOUT_MS`); the rest is for the contract handler.
pub(crate) const SUBSCRIBER_HOLD_MAX: Duration = Duration::from_secs(5);

struct Held {
    holders: usize,
    until: Instant,
}

/// The contracts currently held. Read under the hosting-cache lock during
/// eviction, so nothing here may take that lock.
#[derive(Default)]
pub(super) struct SubscriberHolds {
    held: RwLock<HashMap<ContractInstanceId, Held>>,
    /// SUBSCRIBEs that got no hold because the cap was reached.
    refused: AtomicU64,
}

impl SubscriberHolds {
    /// Hold `id`, or `None` when [`MAX_SUBSCRIBER_HOLDS`] others are held.
    pub(super) fn acquire(
        self: &Arc<Self>,
        id: ContractInstanceId,
        now: Instant,
    ) -> Option<SubscriberHold> {
        let mut held = self.held.write();
        if held.len() >= MAX_SUBSCRIBER_HOLDS && !held.contains_key(&id) {
            drop(held);
            self.note_refused();
            return None;
        }
        held.entry(id)
            .or_insert(Held {
                holders: 0,
                until: now + SUBSCRIBER_HOLD_MAX,
            })
            .holders += 1;
        drop(held);
        Some(SubscriberHold {
            holds: self.clone(),
            id,
        })
    }

    /// Count a refused hold. Remote peers set the rate, so log the 1st, 2nd,
    /// 4th, 8th, ... only. A refusal that costs the subscriber its registration
    /// also shows in `subscribe_unadmitted_evicted_total`.
    fn note_refused(&self) {
        let refused = self.refused.fetch_add(1, Ordering::Relaxed) + 1;
        if refused.is_power_of_two() {
            tracing::info!(
                refused,
                cap = MAX_SUBSCRIBER_HOLDS,
                "too many SUBSCRIBEs in progress to hold their contracts; \
                 some may be evicted before the subscriber is recorded"
            );
        }
    }

    /// Whether an unexpired hold covers `id`. `now` is read only for a contract
    /// that has a hold, because eviction asks about every hosted contract.
    pub(super) fn is_held(&self, id: &ContractInstanceId, now: impl FnOnce() -> Instant) -> bool {
        self.held
            .read()
            .get(id)
            .is_some_and(|held| now() < held.until)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.held.read().len()
    }

    fn release(&self, id: &ContractInstanceId) {
        let mut held = self.held.write();
        if let Some(entry) = held.get_mut(id) {
            entry.holders -= 1;
            if entry.holders == 0 {
                held.remove(id);
            }
        }
    }
}

/// Keeps one contract held; dropping it ends the hold.
#[must_use = "dropping the hold ends it"]
pub(crate) struct SubscriberHold {
    holds: Arc<SubscriberHolds>,
    id: ContractInstanceId,
}

impl Drop for SubscriberHold {
    fn drop(&mut self) {
        self.holds.release(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(n: usize) -> ContractInstanceId {
        let mut bytes = [0u8; 32];
        bytes[..8].copy_from_slice(&(n as u64).to_le_bytes());
        ContractInstanceId::new(bytes)
    }

    #[test]
    fn a_hold_ends_when_its_last_holder_drops_it() {
        let holds = Arc::new(SubscriberHolds::default());
        let now = Instant::now();
        let first = holds.acquire(id(1), now).expect("room");
        let second = holds.acquire(id(1), now).expect("room");
        drop(first);
        assert!(holds.is_held(&id(1), || now), "the second holder remains");
        drop(second);
        assert!(!holds.is_held(&id(1), || now));
        assert!(holds.len() == 0, "no entry is left behind");
    }

    #[test]
    fn a_hold_stops_protecting_after_its_time_limit() {
        let holds = Arc::new(SubscriberHolds::default());
        let now = Instant::now();
        let _hold = holds.acquire(id(1), now).expect("room");
        let last = now + SUBSCRIBER_HOLD_MAX - Duration::from_millis(1);
        assert!(holds.is_held(&id(1), || last));
        assert!(!holds.is_held(&id(1), || now + SUBSCRIBER_HOLD_MAX));
    }

    /// Overlapping SUBSCRIBEs for one contract must not keep it held forever.
    #[test]
    fn overlapping_holders_do_not_extend_a_hold() {
        let holds = Arc::new(SubscriberHolds::default());
        let now = Instant::now();
        let _first = holds.acquire(id(1), now).expect("room");
        let later = now + SUBSCRIBER_HOLD_MAX - Duration::from_secs(1);
        let _second = holds.acquire(id(1), later).expect("room");
        assert!(holds.is_held(&id(1), || later));
        assert!(!holds.is_held(&id(1), || now + SUBSCRIBER_HOLD_MAX));
    }

    #[test]
    fn holds_are_capped_and_a_released_one_makes_room() {
        let holds = Arc::new(SubscriberHolds::default());
        let now = Instant::now();
        let mut taken: Vec<_> = (0..MAX_SUBSCRIBER_HOLDS)
            .map(|n| holds.acquire(id(n), now).expect("room"))
            .collect();
        assert!(holds.acquire(id(MAX_SUBSCRIBER_HOLDS), now).is_none());
        assert!(!holds.is_held(&id(MAX_SUBSCRIBER_HOLDS), || now));
        assert_eq!(holds.refused.load(Ordering::Relaxed), 1);
        assert!(
            holds.acquire(id(0), now).is_some(),
            "another SUBSCRIBE for a held contract needs no room"
        );
        drop(taken.pop());
        assert!(holds.acquire(id(MAX_SUBSCRIBER_HOLDS), now).is_some());
    }
}
