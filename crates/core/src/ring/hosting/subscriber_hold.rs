//! Short holds that keep a contract from being evicted while a SUBSCRIBE that
//! passed through this node is still recording its subscriber.
//!
//! The contract is fetched first and the downstream subscriber recorded after.
//! In between the contract has no subscriber, so on a node at its limit of
//! unsubscribed contracts it was often the next one evicted, and the subscriber
//! was then never recorded. A relay that forwarded the SUBSCRIBE has answered
//! `Subscribed` by then, so the requester got no updates through it until its
//! next renewal.
//!
//! While a hold lasts, eviction ranks the contract as downstream-subscribed (see
//! `eviction_tier` in `cache.rs`). The hold registers nothing: subscriber counts
//! stay as they are, and it does not make the contract `contract_in_use`, renew
//! it, or send it updates.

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
/// (December 2026). There is no share per peer, so a few busy peers can use up
/// the slots; the others then get no hold, which is no worse than before.
pub(crate) const MAX_SUBSCRIBER_HOLDS: usize = 512;

/// Longest a hold protects its contract, counted from the first SUBSCRIBE that
/// took one; later ones that join it do not extend it. The body fetch it covers
/// waits at most 2 s (`CONTRACT_WAIT_TIMEOUT_MS`); the rest is for the contract
/// handler. A SUBSCRIBE whose body comes later takes another hold when it
/// arrives (`register_when_body_arrives`). A handler slower than that leaves
/// the contract evictable before its subscriber is recorded, as before holds
/// existed.
pub(crate) const SUBSCRIBER_HOLD_MAX: Duration = Duration::from_secs(5);

struct Held {
    holders: usize,
    /// When the hold expires. Also tells it from a later hold on the same
    /// contract, which always expires later.
    until: Instant,
}

/// The contracts currently held. One lock over a plain map, not a `DashMap`,
/// because the cap check and the insert must be atomic. Read under the
/// hosting-cache lock during eviction, so nothing here may take that lock.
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
        if let Some(live) = held.get_mut(&id).filter(|h| now < h.until) {
            live.holders += 1;
            let until = live.until;
            drop(held);
            return Some(self.guard(id, until));
        }
        if held.len() >= MAX_SUBSCRIBER_HOLDS {
            // A slow contract handler can outlast its hold, which then protects
            // nothing and must not keep a slot.
            held.retain(|_, h| now < h.until);
        }
        if held.len() >= MAX_SUBSCRIBER_HOLDS {
            drop(held);
            self.note_refused();
            return None;
        }
        let until = now + SUBSCRIBER_HOLD_MAX;
        held.insert(id, Held { holders: 1, until });
        drop(held);
        Some(self.guard(id, until))
    }

    fn guard(self: &Arc<Self>, id: ContractInstanceId, until: Instant) -> SubscriberHold {
        SubscriberHold {
            holds: self.clone(),
            id,
            until,
        }
    }

    /// Count a refused hold. Remote peers set the rate, so log the 1st, 2nd,
    /// 4th, 8th, ... only. A refusal costs the subscriber its registration only
    /// if the contract is then evicted. That counts as `evicted` or `cannot_host`
    /// in the `subscribe_unadmitted_*` totals, or in none of them if the contract
    /// was gone before the body fetch saw it.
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

    /// Whether an unexpired hold covers `id`.
    pub(super) fn is_held(&self, id: &ContractInstanceId, now: Instant) -> bool {
        self.held.read().get(id).is_some_and(|h| now < h.until)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.held.read().len()
    }

    /// Drop one holder of the hold on `id` that expires at `until`. That hold
    /// may be gone already, or replaced by a later one, which is left alone.
    fn release(&self, id: &ContractInstanceId, until: Instant) {
        let mut held = self.held.write();
        if let Some(entry) = held.get_mut(id).filter(|h| h.until == until) {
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
    until: Instant,
}

impl Drop for SubscriberHold {
    fn drop(&mut self) {
        self.holds.release(&self.id, self.until);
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
        assert!(holds.is_held(&id(1), now), "the second holder remains");
        drop(second);
        assert!(!holds.is_held(&id(1), now));
        assert!(holds.len() == 0, "no entry is left behind");
    }

    #[test]
    fn a_hold_stops_protecting_after_its_time_limit() {
        let holds = Arc::new(SubscriberHolds::default());
        let now = Instant::now();
        let _hold = holds.acquire(id(1), now).expect("room");
        let last = now + SUBSCRIBER_HOLD_MAX - Duration::from_millis(1);
        assert!(holds.is_held(&id(1), last));
        assert!(!holds.is_held(&id(1), now + SUBSCRIBER_HOLD_MAX));
    }

    /// Overlapping SUBSCRIBEs for one contract must not keep it held forever.
    #[test]
    fn overlapping_holders_do_not_extend_a_hold() {
        let holds = Arc::new(SubscriberHolds::default());
        let now = Instant::now();
        let _first = holds.acquire(id(1), now).expect("room");
        let later = now + SUBSCRIBER_HOLD_MAX - Duration::from_secs(1);
        let _second = holds.acquire(id(1), later).expect("room");
        assert!(holds.is_held(&id(1), later));
        assert!(!holds.is_held(&id(1), now + SUBSCRIBER_HOLD_MAX));
    }

    /// A SUBSCRIBE that outlasts its hold must not keep a slot from others, nor
    /// end the hold a later SUBSCRIBE took on the same contract.
    #[test]
    fn an_expired_hold_frees_its_slot_and_does_not_end_a_later_one() {
        let holds = Arc::new(SubscriberHolds::default());
        let start = Instant::now();
        let mut slow: Vec<_> = (0..MAX_SUBSCRIBER_HOLDS)
            .map(|n| holds.acquire(id(n), start).expect("room"))
            .collect();
        let later = start + SUBSCRIBER_HOLD_MAX;

        let again = holds.acquire(id(0), later).expect("the old hold expired");
        assert!(holds.is_held(&id(0), later), "the new hold protects");
        let _other = holds
            .acquire(id(MAX_SUBSCRIBER_HOLDS), later)
            .expect("expired holds make room");
        assert_eq!(holds.refused.load(Ordering::Relaxed), 0);

        drop(slow.remove(0));
        assert!(holds.is_held(&id(0), later), "the new hold remains");
        drop(again);
        assert!(!holds.is_held(&id(0), later));
        drop(slow);
        assert_eq!(holds.len(), 1);
    }

    #[test]
    fn holds_are_capped_and_a_released_one_makes_room() {
        let holds = Arc::new(SubscriberHolds::default());
        let now = Instant::now();
        let mut taken: Vec<_> = (0..MAX_SUBSCRIBER_HOLDS)
            .map(|n| holds.acquire(id(n), now).expect("room"))
            .collect();
        assert!(holds.acquire(id(MAX_SUBSCRIBER_HOLDS), now).is_none());
        assert!(!holds.is_held(&id(MAX_SUBSCRIBER_HOLDS), now));
        assert_eq!(holds.refused.load(Ordering::Relaxed), 1);
        assert!(
            holds.acquire(id(0), now).is_some(),
            "another SUBSCRIBE for a held contract needs no room"
        );
        drop(taken.pop());
        assert!(holds.acquire(id(MAX_SUBSCRIBER_HOLDS), now).is_some());
    }
}
