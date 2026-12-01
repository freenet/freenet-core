//! Leading-edge per-contract coalescer for `NodeEvent::BroadcastStateChange`.
//!
//! When a contract receives a burst of rapid state changes (concurrent CRDT
//! updates from multiple peers or bulk replay), fanning out every intermediate
//! state multiplies egress bandwidth across all co-hosts.
//!
//! This coalescer runs synchronously inside `P2pConnManager`'s event loop and
//! uses `tokio::time::Instant` via `zombie_sweep::next_wake` (zero extra tasks,
//! deterministic under `tokio::time::pause()`):
//!
//! - **Leading-edge (0ms first-update latency)**: an update for a contract that
//!   has not flushed within [`BROADCAST_COALESCE_WINDOW`] flushes immediately.
//!   Single interactive updates pay zero coalescing delay.
//! - **Fixed-window burst coalescing**: follow-up updates arriving within
//!   [`BROADCAST_COALESCE_WINDOW`] of the last flush are held until
//!   `last_flushed + BROADCAST_COALESCE_WINDOW`, replacing any buffered state
//!   with the newest committed state. The deadline is NOT extended on arrival,
//!   preventing starvation under continuous writes.
//! - **Conservative `#5147` coverage preservation**: each arriving event's
//!   [`BroadcastOrigin`] is captured once at arrival and carried with its
//!   entry. Any coalesced replacement or absorbed retry/re-emit downgrades the
//!   buffered entry's origin to [`BroadcastOrigin::local`], so delayed flushes
//!   can neither steal a later in-flight update's coverage nor over-suppress
//!   peers that only saw one of the merged updates.
//! - **Strict bounds & bounded per-tick work**: bounded by both
//!   [`MAX_COALESCED_CONTRACTS`] and [`BROADCAST_COALESCE_MAX_BYTES`]. When a
//!   cap would be exceeded, the single incoming update flushes immediately
//!   instead of bulk-evicting buffered entries, and [`BroadcastCoalescer::drain_one_due`]
//!   flushes at most one due contract per event-loop iteration so inline
//!   `simulation_tests` sends cannot overflow the cap-512 bridge channel.

use std::collections::{BTreeMap, BTreeSet};

use freenet_stdlib::prelude::{ContractKey, WrappedState};
use tokio::time::{Duration, Instant};

use crate::ring::broadcast_coverage::BroadcastOrigin;

/// Leading-edge coalescing window for rapid same-contract broadcasts.
pub(super) const BROADCAST_COALESCE_WINDOW: Duration = Duration::from_millis(100);

/// Maximum distinct contracts buffered simultaneously before incoming updates
/// bypass buffering and flush immediately.
pub(super) const MAX_COALESCED_CONTRACTS: usize = 256;

/// Hard byte ceiling across all states currently buffered in
/// [`BroadcastCoalescer`] (2 MiB). Any state that alone or combined with
/// buffered entries would exceed this cap flushes immediately.
pub(super) const BROADCAST_COALESCE_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Maximum contract timestamps retained in `last_flushed` before O(log N)
/// oldest-entry eviction.
const MAX_LAST_FLUSHED_ENTRIES: usize = 1024;

/// A broadcast ready to be handed to `P2pConnManager::handle_broadcast_state_change`.
#[derive(Debug)]
pub(super) struct PendingBroadcast {
    pub(super) key: ContractKey,
    pub(super) new_state: WrappedState,
    pub(super) is_retry: bool,
    pub(super) is_reemit: bool,
    pub(super) origin: BroadcastOrigin,
}

struct BufferedEntry {
    key: ContractKey,
    new_state: WrappedState,
    size_bytes: usize,
    deadline: Instant,
    origin: BroadcastOrigin,
}

pub(super) struct BroadcastCoalescer {
    window: Duration,
    max_contracts: usize,
    max_bytes: usize,
    pending: BTreeMap<[u8; 32], BufferedEntry>,
    /// Secondary deadline index for O(1) `next_deadline()` and O(log N)
    /// deterministic `drain_one_due()`.
    pending_deadlines: BTreeSet<(Instant, [u8; 32])>,
    pending_bytes: usize,
    last_flushed: BTreeMap<[u8; 32], Instant>,
    /// Secondary timestamp index for O(log N) expiry and capacity eviction.
    last_flushed_order: BTreeSet<(Instant, [u8; 32])>,
    coalesced_updates: u64,
    superseded_retries: u64,
    cap_bypass_flushes: u64,
    last_flushed_evictions: u64,
}

impl BroadcastCoalescer {
    pub(super) fn new() -> Self {
        Self::with_limits(
            BROADCAST_COALESCE_WINDOW,
            MAX_COALESCED_CONTRACTS,
            BROADCAST_COALESCE_MAX_BYTES,
        )
    }

    pub(super) fn with_limits(window: Duration, max_contracts: usize, max_bytes: usize) -> Self {
        Self {
            window,
            max_contracts: max_contracts.max(1),
            max_bytes,
            pending: BTreeMap::new(),
            pending_deadlines: BTreeSet::new(),
            pending_bytes: 0,
            last_flushed: BTreeMap::new(),
            last_flushed_order: BTreeSet::new(),
            coalesced_updates: 0,
            superseded_retries: 0,
            cap_bypass_flushes: 0,
            last_flushed_evictions: 0,
        }
    }

    /// Total rapid updates absorbed into an already-buffered contract state.
    pub(super) fn coalesced_updates(&self) -> u64 {
        self.coalesced_updates
    }

    /// Total `is_retry` / `is_reemit` events superseded by a fresher buffered state.
    pub(super) fn superseded_retries(&self) -> u64 {
        self.superseded_retries
    }

    /// Total updates that bypassed buffering due to contract-count or byte caps.
    pub(super) fn cap_bypass_flushes(&self) -> u64 {
        self.cap_bypass_flushes
    }

    /// Total `last_flushed` entries evicted early due to `MAX_LAST_FLUSHED_ENTRIES`.
    pub(super) fn last_flushed_evictions(&self) -> u64 {
        self.last_flushed_evictions
    }

    /// Earliest flush deadline among buffered contracts, if any. O(1).
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.pending_deadlines
            .first()
            .map(|(deadline, _)| *deadline)
    }

    /// Submit a `BroadcastStateChange` event at `now` along with its captured
    /// `#5147` [`BroadcastOrigin`]. Returns at most one broadcast to flush
    /// immediately.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn submit(
        &mut self,
        key: ContractKey,
        new_state: WrappedState,
        is_retry: bool,
        is_reemit: bool,
        is_banned: bool,
        origin: BroadcastOrigin,
        now: Instant,
    ) -> Option<PendingBroadcast> {
        let mut id = [0u8; 32];
        id.copy_from_slice(key.id().as_bytes());

        if is_banned {
            // Drop any buffered state for a newly banned contract and pass
            // through immediately so `handle_broadcast_state_change` runs its
            // existing ban-list retry/streak cleanup.
            self.remove_pending(&id);
            return Some(PendingBroadcast {
                key,
                new_state,
                is_retry,
                is_reemit,
                origin: BroadcastOrigin::local(),
            });
        }

        if is_retry || is_reemit {
            if let Some(existing) = self.pending.get_mut(&id) {
                // A fresher non-retry state is already buffered for this
                // contract; it supersedes this older retry/reemit. Downgrade
                // its coverage to `local()` so peers awaiting the #4359
                // stashed state or retry are never suppressed when it flushes.
                existing.origin = BroadcastOrigin::local();
                self.superseded_retries = self.superseded_retries.saturating_add(1);
                return None;
            }
            return Some(PendingBroadcast {
                key,
                new_state,
                is_retry,
                is_reemit,
                origin,
            });
        }

        let new_size = new_state.size();

        // Case 1: already buffered -> replace in place, keeping the fixed
        // deadline and downgrading origin to `local()` because the combined
        // super-state may include updates unknown to either single origin.
        if let Some(existing_size) = self.pending.get(&id).map(|e| e.size_bytes) {
            self.coalesced_updates = self.coalesced_updates.saturating_add(1);
            let projected_bytes = self
                .pending_bytes
                .saturating_sub(existing_size)
                .saturating_add(new_size);
            if projected_bytes > self.max_bytes {
                // Growing this entry would exceed the global byte ceiling:
                // drop its buffered slot and flush this single contract now.
                self.remove_pending(&id);
                self.record_flushed(id, now);
                self.cap_bypass_flushes = self.cap_bypass_flushes.saturating_add(1);
                return Some(PendingBroadcast {
                    key,
                    new_state,
                    is_retry: false,
                    is_reemit: false,
                    origin: BroadcastOrigin::local(),
                });
            }
            if let Some(existing) = self.pending.get_mut(&id) {
                self.pending_bytes = projected_bytes;
                existing.key = key;
                existing.new_state = new_state;
                existing.size_bytes = new_size;
                existing.origin = BroadcastOrigin::local();
            }
            return None;
        }

        // Case 2: not buffered. Check leading-edge window.
        let within_window = self
            .last_flushed
            .get(&id)
            .copied()
            .filter(|last| now.saturating_duration_since(*last) < self.window);

        let Some(last) = within_window else {
            // Leading-edge fast path: 0ms added latency on idle contracts.
            self.record_flushed(id, now);
            return Some(PendingBroadcast {
                key,
                new_state,
                is_retry: false,
                is_reemit: false,
                origin,
            });
        };

        // Case 3: within window of a recent flush -> buffer until
        // `last + window`, or flush this incoming update immediately if
        // buffering would exceed either cap.
        if self.pending.len() >= self.max_contracts
            || self.pending_bytes.saturating_add(new_size) > self.max_bytes
        {
            self.record_flushed(id, now);
            self.cap_bypass_flushes = self.cap_bypass_flushes.saturating_add(1);
            return Some(PendingBroadcast {
                key,
                new_state,
                is_retry: false,
                is_reemit: false,
                origin,
            });
        }

        let deadline = last + self.window;
        self.pending.insert(
            id,
            BufferedEntry {
                key,
                new_state,
                size_bytes: new_size,
                deadline,
                origin,
            },
        );
        self.pending_deadlines.insert((deadline, id));
        self.pending_bytes = self.pending_bytes.saturating_add(new_size);
        None
    }

    /// Drain at most ONE buffered entry whose deadline is `<= now`, ordered
    /// deterministically by `(deadline, contract_id)`. O(1) when nothing is
    /// due, O(log N) when one entry is drained.
    pub(super) fn drain_one_due(&mut self, now: Instant) -> Option<PendingBroadcast> {
        let &(deadline, id) = self.pending_deadlines.first()?;
        if deadline > now {
            return None;
        }
        let entry = self.remove_pending(&id)?;
        self.record_flushed(id, now);
        Some(PendingBroadcast {
            key: entry.key,
            new_state: entry.new_state,
            is_retry: false,
            is_reemit: false,
            origin: entry.origin,
        })
    }

    fn remove_pending(&mut self, id: &[u8; 32]) -> Option<BufferedEntry> {
        let removed = self.pending.remove(id)?;
        self.pending_deadlines.remove(&(removed.deadline, *id));
        self.pending_bytes = self.pending_bytes.saturating_sub(removed.size_bytes);
        Some(removed)
    }

    fn record_flushed(&mut self, id: [u8; 32], now: Instant) {
        if let Some(old_ts) = self.last_flushed.insert(id, now) {
            self.last_flushed_order.remove(&(old_ts, id));
        }
        self.last_flushed_order.insert((now, id));

        if self.last_flushed.len() > MAX_LAST_FLUSHED_ENTRIES {
            let window = self.window;
            // First drop expired entries from the front in O(log N) each.
            while let Some(&(ts, old_id)) = self.last_flushed_order.first() {
                if now.saturating_duration_since(ts) < window {
                    break;
                }
                self.last_flushed_order.pop_first();
                self.last_flushed.remove(&old_id);
            }
            // If still over capacity within the active window, evict oldest
            // entries from the front in O(log N) each.
            while self.last_flushed.len() > MAX_LAST_FLUSHED_ENTRIES {
                let Some((_, old_id)) = self.last_flushed_order.pop_first() else {
                    break;
                };
                self.last_flushed.remove(&old_id);
                self.last_flushed_evictions = self.last_flushed_evictions.saturating_add(1);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::TransportKeypair;
    use freenet_stdlib::prelude::{CodeHash, ContractCode, ContractInstanceId, Parameters};

    fn test_key(seed: u8) -> ContractKey {
        let code = ContractCode::from(vec![seed; 64]);
        let params = Parameters::from(vec![seed; 16]);
        ContractKey::from_params_and_code(params, &code)
    }

    fn test_state(byte: u8, len: usize) -> WrappedState {
        WrappedState::new(vec![byte; len])
    }

    fn relayed_origin() -> BroadcastOrigin {
        let kp = TransportKeypair::new();
        let peer = crate::ring::PeerKey::from(kp.public().clone());
        let sender: std::net::SocketAddr = "127.0.0.1:41000".parse().unwrap();
        BroadcastOrigin::relayed(sender, std::iter::once(peer).collect())
    }

    fn assert_invariants(c: &BroadcastCoalescer) {
        let sum: usize = c.pending.values().map(|e| e.size_bytes).sum();
        assert_eq!(c.pending_bytes, sum, "pending_bytes drifted");
        assert_eq!(
            c.pending.len(),
            c.pending_deadlines.len(),
            "pending_deadlines index drifted"
        );
        assert_eq!(
            c.last_flushed.len(),
            c.last_flushed_order.len(),
            "last_flushed_order index drifted"
        );
        assert!(c.pending.len() <= c.max_contracts);
        assert!(c.pending_bytes <= c.max_bytes);
    }

    #[test]
    fn leading_edge_first_update_flushes_immediately_with_origin_intact() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(1);
        let origin = relayed_origin();
        assert_eq!(origin.covered_len(), 1);

        let out = coalescer
            .submit(key, test_state(1, 128), false, false, false, origin, t0)
            .expect("first update must flush immediately");
        assert_eq!(out.new_state.as_ref(), &[1; 128][..]);
        assert_eq!(out.origin.covered_len(), 1);
        assert!(coalescer.next_deadline().is_none());
        assert_invariants(&coalescer);
    }

    #[test]
    fn single_buffered_update_preserves_origin_and_replacement_downgrades_to_local() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let k_single = test_key(2);
        let k_burst = test_key(3);

        // Prime leading edge on both contracts.
        assert!(
            coalescer
                .submit(
                    k_single,
                    test_state(1, 32),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0
                )
                .is_some()
        );
        assert!(
            coalescer
                .submit(
                    k_burst,
                    test_state(1, 32),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0
                )
                .is_some()
        );

        // Single buffered update on k_single keeps its relayed origin on flush.
        assert!(
            coalescer
                .submit(
                    k_single,
                    test_state(2, 32),
                    false,
                    false,
                    false,
                    relayed_origin(),
                    t0 + Duration::from_millis(10)
                )
                .is_none()
        );

        // Burst of 9 updates on k_burst: replacement downgrades origin to local()
        // and keeps fixed deadline.
        let fixed_deadline = t0 + BROADCAST_COALESCE_WINDOW;
        assert!(
            coalescer
                .submit(
                    k_burst,
                    test_state(2, 32),
                    false,
                    false,
                    false,
                    relayed_origin(),
                    t0 + Duration::from_millis(10)
                )
                .is_none()
        );
        for i in 3u8..=10u8 {
            let t = t0 + Duration::from_millis(u64::from(i - 1) * 10);
            assert!(
                coalescer
                    .submit(
                        k_burst,
                        test_state(i, 32),
                        false,
                        false,
                        false,
                        relayed_origin(),
                        t
                    )
                    .is_none()
            );
            assert_eq!(coalescer.next_deadline(), Some(fixed_deadline));
        }

        // Before deadline: nothing drains.
        assert!(
            coalescer
                .drain_one_due(fixed_deadline - Duration::from_millis(1))
                .is_none()
        );

        // At deadline: drains deterministically one contract per call.
        let first = coalescer
            .drain_one_due(fixed_deadline)
            .expect("first due contract");
        let second = coalescer
            .drain_one_due(fixed_deadline)
            .expect("second due contract");
        assert!(coalescer.drain_one_due(fixed_deadline).is_none());

        let (single_out, burst_out) = if first.key == k_single {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(single_out.new_state.as_ref(), &[2; 32][..]);
        assert_eq!(
            single_out.origin.covered_len(),
            1,
            "unreplaced buffered update must preserve its captured #5147 origin"
        );
        assert_eq!(burst_out.new_state.as_ref(), &[10; 32][..]);
        assert_eq!(
            burst_out.origin.covered_len(),
            0,
            "coalesced super-state must downgrade to BroadcastOrigin::local()"
        );
        assert_eq!(coalescer.coalesced_updates(), 8);
        assert_invariants(&coalescer);
    }

    #[test]
    fn update_after_window_elapses_flushes_immediately_again() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(4);

        assert!(
            coalescer
                .submit(
                    key,
                    test_state(1, 32),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0
                )
                .is_some()
        );
        let after = coalescer
            .submit(
                key,
                test_state(2, 32),
                false,
                false,
                false,
                BroadcastOrigin::local(),
                t0 + BROADCAST_COALESCE_WINDOW,
            )
            .expect("update at window boundary must flush immediately");
        assert_eq!(after.new_state.as_ref(), &[2; 32][..]);
        assert!(coalescer.next_deadline().is_none());
        assert_invariants(&coalescer);
    }

    #[test]
    fn retry_and_reemit_bypass_when_empty_and_downgrade_origin_when_superseded() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(5);

        // Retry and reemit with nothing buffered pass straight through without
        // stamping `last_flushed`.
        let retry = coalescer
            .submit(
                key,
                test_state(1, 32),
                true,
                false,
                false,
                BroadcastOrigin::local(),
                t0,
            )
            .expect("retry on empty passes through");
        assert!(retry.is_retry);
        let reemit = coalescer
            .submit(
                key,
                test_state(1, 32),
                false,
                true,
                false,
                BroadcastOrigin::local(),
                t0 + Duration::from_millis(2),
            )
            .expect("reemit on empty passes through");
        assert!(reemit.is_reemit);

        // Fresh update right after still gets 0ms leading-edge flush.
        assert!(
            coalescer
                .submit(
                    key,
                    test_state(2, 32),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0 + Duration::from_millis(5)
                )
                .is_some()
        );

        // Buffer a relayed update with non-empty coverage.
        assert!(
            coalescer
                .submit(
                    key,
                    test_state(3, 32),
                    false,
                    false,
                    false,
                    relayed_origin(),
                    t0 + Duration::from_millis(10)
                )
                .is_none()
        );

        // Arriving reemit (e.g. #4359 stash flush) is superseded by the fresher
        // buffered state AND downgrades buffered coverage to local() so peers
        // waiting on the stashed state are never suppressed.
        assert!(
            coalescer
                .submit(
                    key,
                    test_state(1, 32),
                    false,
                    true,
                    false,
                    BroadcastOrigin::local(),
                    t0 + Duration::from_millis(20)
                )
                .is_none()
        );

        let drained = coalescer
            .drain_one_due(t0 + Duration::from_millis(200))
            .expect("buffered state must drain");
        assert_eq!(drained.new_state.as_ref(), &[3; 32][..]);
        assert!(!drained.is_retry && !drained.is_reemit);
        assert_eq!(
            drained.origin.covered_len(),
            0,
            "absorbed reemit must downgrade buffered origin to local()"
        );
        assert_eq!(coalescer.superseded_retries(), 1);
        assert_invariants(&coalescer);
    }

    #[test]
    fn banned_contract_drops_buffered_entry_and_passes_through() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(6);

        let _ = coalescer.submit(
            key,
            test_state(1, 100),
            false,
            false,
            false,
            BroadcastOrigin::local(),
            t0,
        );
        assert!(
            coalescer
                .submit(
                    key,
                    test_state(2, 100),
                    false,
                    false,
                    false,
                    relayed_origin(),
                    t0 + Duration::from_millis(10)
                )
                .is_none()
        );
        assert_eq!(coalescer.pending_bytes, 100);

        let banned = coalescer
            .submit(
                key,
                test_state(3, 100),
                false,
                false,
                true,
                BroadcastOrigin::local(),
                t0 + Duration::from_millis(20),
            )
            .expect("banned pass-through");
        assert_eq!(banned.origin.covered_len(), 0);
        assert_eq!(coalescer.pending_bytes, 0);
        assert!(coalescer.next_deadline().is_none());
        assert_invariants(&coalescer);
    }

    #[test]
    fn caps_flush_incoming_immediately_without_bulk_eviction() {
        let mut coalescer = BroadcastCoalescer::with_limits(BROADCAST_COALESCE_WINDOW, 2, 100);
        let t0 = Instant::now();
        let k1 = test_key(10);
        let k2 = test_key(11);
        let k3 = test_key(12);

        for (k, dt) in [(k1, 0), (k2, 5), (k3, 10)] {
            assert!(
                coalescer
                    .submit(
                        k,
                        test_state(1, 30),
                        false,
                        false,
                        false,
                        BroadcastOrigin::local(),
                        t0 + Duration::from_millis(dt)
                    )
                    .is_some()
            );
        }

        // Fill contract cap (2 contracts, 60 bytes <= 100).
        assert!(
            coalescer
                .submit(
                    k1,
                    test_state(11, 30),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0 + Duration::from_millis(20)
                )
                .is_none()
        );
        assert!(
            coalescer
                .submit(
                    k2,
                    test_state(22, 30),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0 + Duration::from_millis(20)
                )
                .is_none()
        );

        // Contract cap exceeded: k3 flushes immediately; k1 and k2 stay buffered.
        let o3 = coalescer
            .submit(
                k3,
                test_state(33, 30),
                false,
                false,
                false,
                relayed_origin(),
                t0 + Duration::from_millis(20),
            )
            .expect("incoming must flush immediately when contract cap is full");
        assert_eq!(o3.key, k3);
        assert_eq!(o3.origin.covered_len(), 1);
        assert_eq!(coalescer.pending.len(), 2);
        assert_eq!(coalescer.cap_bypass_flushes(), 1);

        // In-place growth on k2 pushing total over 100 bytes (30 + 80 = 110 > 100):
        // removes k2 and flushes k2 immediately with local() origin.
        let grow = coalescer
            .submit(
                k2,
                test_state(24, 80),
                false,
                false,
                false,
                relayed_origin(),
                t0 + Duration::from_millis(25),
            )
            .expect("in-place growth over byte cap must flush immediately");
        assert_eq!(grow.key, k2);
        assert_eq!(grow.new_state.size(), 80);
        assert_eq!(grow.origin.covered_len(), 0);
        assert_eq!(coalescer.pending.len(), 1);
        assert_eq!(coalescer.pending_bytes, 30);
        assert_eq!(coalescer.cap_bypass_flushes(), 2);

        // New arrival on k3 exceeding remaining byte cap (30 + 80 = 110 > 100)
        // or exceeding total max_bytes (150 > 100) flushes incoming immediately.
        let over_rem = coalescer
            .submit(
                k3,
                test_state(34, 80),
                false,
                false,
                false,
                BroadcastOrigin::local(),
                t0 + Duration::from_millis(30),
            )
            .expect("new arrival exceeding remaining byte cap flushes immediately");
        assert_eq!(over_rem.key, k3);
        let over_total = coalescer
            .submit(
                k2,
                test_state(25, 150),
                false,
                false,
                false,
                BroadcastOrigin::local(),
                t0 + Duration::from_millis(35),
            )
            .expect("oversized new arrival flushes immediately");
        assert_eq!(over_total.key, k2);
        assert_eq!(coalescer.cap_bypass_flushes(), 4);
        assert_invariants(&coalescer);
    }

    #[test]
    fn drain_one_due_orders_deterministically_by_deadline_then_id() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let k_early = test_key(30);
        let k_late = test_key(31);

        let _ = coalescer.submit(
            k_early,
            test_state(1, 16),
            false,
            false,
            false,
            BroadcastOrigin::local(),
            t0,
        );
        let _ = coalescer.submit(
            k_late,
            test_state(2, 16),
            false,
            false,
            false,
            BroadcastOrigin::local(),
            t0 + Duration::from_millis(20),
        );

        assert!(
            coalescer
                .submit(
                    k_early,
                    test_state(11, 16),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0 + Duration::from_millis(30)
                )
                .is_none()
        );
        assert!(
            coalescer
                .submit(
                    k_late,
                    test_state(22, 16),
                    false,
                    false,
                    false,
                    BroadcastOrigin::local(),
                    t0 + Duration::from_millis(30)
                )
                .is_none()
        );

        let after_both = t0 + Duration::from_millis(200);
        let first = coalescer.drain_one_due(after_both).unwrap();
        let second = coalescer.drain_one_due(after_both).unwrap();
        assert!(coalescer.drain_one_due(after_both).is_none());
        assert_eq!(first.key, k_early);
        assert_eq!(second.key, k_late);
        assert_invariants(&coalescer);
    }

    #[test]
    fn last_flushed_table_stays_bounded_with_eviction_counter() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        for i in 0..(MAX_LAST_FLUSHED_ENTRIES + 128) {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            let key =
                ContractKey::from_id_and_code(ContractInstanceId::new(bytes), CodeHash::new(bytes));
            let _ = coalescer.submit(
                key,
                test_state(1, 8),
                false,
                false,
                false,
                BroadcastOrigin::local(),
                t0,
            );
        }
        assert!(coalescer.last_flushed.len() <= MAX_LAST_FLUSHED_ENTRIES);
        assert_eq!(coalescer.last_flushed_evictions(), 128);
        assert_invariants(&coalescer);
    }
}
