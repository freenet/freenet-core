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
//! - **Strict bounds**: bounded by both [`MAX_COALESCED_CONTRACTS`] and
//!   [`BROADCAST_COALESCE_MAX_BYTES`]; exceeding either flushes earliest-deadline
//!   entries immediately so no state update is ever dropped.

use std::collections::BTreeMap;

use freenet_stdlib::prelude::{ContractKey, WrappedState};
use tokio::time::{Duration, Instant};

/// Leading-edge coalescing window for rapid same-contract broadcasts.
pub(super) const BROADCAST_COALESCE_WINDOW: Duration = Duration::from_millis(100);

/// Maximum distinct contracts buffered simultaneously before flushing the
/// earliest-deadline entry early.
pub(super) const MAX_COALESCED_CONTRACTS: usize = 256;

/// Hard byte ceiling across all states currently buffered in
/// [`BroadcastCoalescer`] (2 MiB). Any single state larger than this cap
/// flushes immediately; inserting a state that would exceed the cap flushes
/// earliest-deadline entries first.
pub(super) const BROADCAST_COALESCE_MAX_BYTES: usize = 2 * 1024 * 1024;

/// Maximum contract timestamps retained in `last_flushed` before pruning.
const MAX_LAST_FLUSHED_ENTRIES: usize = 1024;

/// A broadcast ready to be handed to `P2pConnManager::handle_broadcast_state_change`.
#[derive(Debug)]
pub(super) struct PendingBroadcast {
    pub(super) key: ContractKey,
    pub(super) new_state: WrappedState,
    pub(super) is_retry: bool,
    pub(super) is_reemit: bool,
}

/// Result of submitting a `NodeEvent::BroadcastStateChange` to [`BroadcastCoalescer`].
#[derive(Debug, Default)]
pub(super) struct SubmitOutcome {
    /// Broadcasts that must be flushed immediately (in order).
    pub(super) to_flush: Vec<PendingBroadcast>,
    /// True when this submission replaced an already-buffered state for `key`.
    /// The caller must clear `op_manager.broadcast_coverage.take(key.id())`
    /// BEFORE flushing `to_flush` so single-origin `#5147` coverage from one
    /// update never over-suppresses a coalesced super-state.
    pub(super) replaced_buffered: bool,
}

struct BufferedEntry {
    key: ContractKey,
    new_state: WrappedState,
    size_bytes: usize,
    deadline: Instant,
}

pub(super) struct BroadcastCoalescer {
    window: Duration,
    max_contracts: usize,
    max_bytes: usize,
    pending: BTreeMap<[u8; 32], BufferedEntry>,
    pending_bytes: usize,
    last_flushed: BTreeMap<[u8; 32], Instant>,
    coalesced_updates: u64,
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
            pending_bytes: 0,
            last_flushed: BTreeMap::new(),
            coalesced_updates: 0,
        }
    }

    /// Earliest flush deadline among buffered contracts, if any.
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.pending.values().map(|e| e.deadline).min()
    }

    /// Submit a `BroadcastStateChange` event at `now`.
    pub(super) fn submit(
        &mut self,
        key: ContractKey,
        new_state: WrappedState,
        is_retry: bool,
        is_reemit: bool,
        is_banned: bool,
        now: Instant,
    ) -> SubmitOutcome {
        let mut id = [0u8; 32];
        id.copy_from_slice(key.id().as_bytes());

        if is_banned {
            // Drop any buffered state for a newly banned contract and pass
            // through immediately so `handle_broadcast_state_change` runs its
            // existing ban-list retry/streak cleanup.
            self.remove_pending(&id);
            return SubmitOutcome {
                to_flush: vec![PendingBroadcast {
                    key,
                    new_state,
                    is_retry,
                    is_reemit,
                }],
                replaced_buffered: false,
            };
        }

        if is_retry || is_reemit {
            if self.pending.contains_key(&id) {
                // A fresher non-retry state is already buffered for this
                // contract; it supersedes this older retry/reemit.
                return SubmitOutcome::default();
            }
            return SubmitOutcome {
                to_flush: vec![PendingBroadcast {
                    key,
                    new_state,
                    is_retry,
                    is_reemit,
                }],
                replaced_buffered: false,
            };
        }

        let new_size = new_state.size();

        // Case 1: already buffered -> replace in place, keeping the fixed deadline.
        if let Some(existing) = self.pending.get_mut(&id) {
            self.coalesced_updates = self.coalesced_updates.saturating_add(1);
            if new_size > self.max_bytes {
                // New state alone exceeds the byte ceiling: drop the buffered
                // slot and flush immediately.
                self.remove_pending(&id);
                self.record_flushed(id, now);
                return SubmitOutcome {
                    to_flush: vec![PendingBroadcast {
                        key,
                        new_state,
                        is_retry: false,
                        is_reemit: false,
                    }],
                    replaced_buffered: true,
                };
            }
            self.pending_bytes = self
                .pending_bytes
                .saturating_sub(existing.size_bytes)
                .saturating_add(new_size);
            existing.key = key;
            existing.new_state = new_state;
            existing.size_bytes = new_size;

            let mut to_flush = Vec::new();
            while self.pending_bytes > self.max_bytes {
                let Some(evicted) = self.evict_earliest_except(Some(&id), now) else {
                    break;
                };
                to_flush.push(evicted);
            }
            return SubmitOutcome {
                to_flush,
                replaced_buffered: true,
            };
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
            return SubmitOutcome {
                to_flush: vec![PendingBroadcast {
                    key,
                    new_state,
                    is_retry: false,
                    is_reemit: false,
                }],
                replaced_buffered: false,
            };
        };

        // Case 3: within window of a recent flush -> buffer until `last + window`.
        if new_size > self.max_bytes {
            // Single state exceeds the byte ceiling: flush immediately instead
            // of holding an unbounded allocation.
            self.record_flushed(id, now);
            return SubmitOutcome {
                to_flush: vec![PendingBroadcast {
                    key,
                    new_state,
                    is_retry: false,
                    is_reemit: false,
                }],
                replaced_buffered: false,
            };
        }

        let mut to_flush = Vec::new();
        while self.pending.len() >= self.max_contracts
            || self.pending_bytes.saturating_add(new_size) > self.max_bytes
        {
            let Some(evicted) = self.evict_earliest_except(None, now) else {
                break;
            };
            to_flush.push(evicted);
        }

        let deadline = last + self.window;
        self.pending.insert(
            id,
            BufferedEntry {
                key,
                new_state,
                size_bytes: new_size,
                deadline,
            },
        );
        self.pending_bytes = self.pending_bytes.saturating_add(new_size);

        SubmitOutcome {
            to_flush,
            replaced_buffered: false,
        }
    }

    /// Drain all buffered entries whose deadline is `<= now`, ordered
    /// deterministically by `(deadline, contract_id)`.
    pub(super) fn drain_due(&mut self, now: Instant) -> Vec<PendingBroadcast> {
        let mut due_keys: Vec<(Instant, [u8; 32])> = self
            .pending
            .iter()
            .filter(|(_, entry)| entry.deadline <= now)
            .map(|(id, entry)| (entry.deadline, *id))
            .collect();
        if due_keys.is_empty() {
            return Vec::new();
        }
        due_keys.sort_unstable();

        let mut drained = Vec::with_capacity(due_keys.len());
        for (_, id) in due_keys {
            if let Some(entry) = self.remove_pending(&id) {
                self.record_flushed(id, now);
                drained.push(PendingBroadcast {
                    key: entry.key,
                    new_state: entry.new_state,
                    is_retry: false,
                    is_reemit: false,
                });
            }
        }
        drained
    }

    fn remove_pending(&mut self, id: &[u8; 32]) -> Option<BufferedEntry> {
        let removed = self.pending.remove(id)?;
        self.pending_bytes = self.pending_bytes.saturating_sub(removed.size_bytes);
        Some(removed)
    }

    fn evict_earliest_except(
        &mut self,
        except: Option<&[u8; 32]>,
        now: Instant,
    ) -> Option<PendingBroadcast> {
        let victim_id = self
            .pending
            .iter()
            .filter(|(id, _)| except != Some(*id))
            .min_by_key(|(id, entry)| (entry.deadline, **id))
            .map(|(id, _)| *id)?;
        let entry = self.remove_pending(&victim_id)?;
        self.record_flushed(victim_id, now);
        Some(PendingBroadcast {
            key: entry.key,
            new_state: entry.new_state,
            is_retry: false,
            is_reemit: false,
        })
    }

    fn record_flushed(&mut self, id: [u8; 32], now: Instant) {
        self.last_flushed.insert(id, now);
        if self.last_flushed.len() > MAX_LAST_FLUSHED_ENTRIES {
            let window = self.window;
            self.last_flushed
                .retain(|_, ts| now.saturating_duration_since(*ts) < window);
            while self.last_flushed.len() > MAX_LAST_FLUSHED_ENTRIES {
                let Some(oldest_id) = self
                    .last_flushed
                    .iter()
                    .min_by_key(|(k, ts)| (**ts, **k))
                    .map(|(k, _)| *k)
                else {
                    break;
                };
                self.last_flushed.remove(&oldest_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use freenet_stdlib::prelude::{CodeHash, ContractCode, ContractInstanceId, Parameters};

    fn test_key(seed: u8) -> ContractKey {
        let code = ContractCode::from(vec![seed; 64]);
        let params = Parameters::from(vec![seed; 16]);
        ContractKey::from_params_and_code(params, &code)
    }

    fn test_state(byte: u8, len: usize) -> WrappedState {
        WrappedState::new(vec![byte; len])
    }

    #[test]
    fn leading_edge_first_update_flushes_immediately() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(1);

        let out = coalescer.submit(key, test_state(1, 128), false, false, false, t0);
        assert_eq!(out.to_flush.len(), 1);
        assert_eq!(out.to_flush[0].new_state.as_ref(), &[1; 128][..]);
        assert!(!out.replaced_buffered);
        assert!(coalescer.next_deadline().is_none());
    }

    #[test]
    fn burst_within_window_coalesces_to_latest_state_at_fixed_deadline() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(2);

        // First update: immediate leading-edge flush.
        let first = coalescer.submit(key, test_state(1, 64), false, false, false, t0);
        assert_eq!(first.to_flush.len(), 1);
        assert!(!first.replaced_buffered);

        // Second update at +10ms: buffered until t0 + 100ms, did NOT replace an
        // existing buffered entry yet so its #5147 coverage stays intact if no
        // third update arrives.
        let second = coalescer.submit(
            key,
            test_state(2, 64),
            false,
            false,
            false,
            t0 + Duration::from_millis(10),
        );
        assert!(second.to_flush.is_empty());
        assert!(!second.replaced_buffered);
        let fixed_deadline = t0 + BROADCAST_COALESCE_WINDOW;
        assert_eq!(coalescer.next_deadline(), Some(fixed_deadline));

        // Updates 3..=10 arrive every 10ms up to +90ms: each replaces the
        // buffered state and flags `replaced_buffered = true`, WITHOUT extending
        // the fixed deadline.
        for i in 3u8..=10u8 {
            let t = t0 + Duration::from_millis(u64::from(i - 1) * 10);
            let out = coalescer.submit(key, test_state(i, 64), false, false, false, t);
            assert!(out.to_flush.is_empty());
            assert!(out.replaced_buffered, "update {i} must signal replacement");
            assert_eq!(
                coalescer.next_deadline(),
                Some(fixed_deadline),
                "deadline must stay fixed (no starvation)"
            );
        }

        // Before deadline: nothing drains.
        assert!(
            coalescer
                .drain_due(fixed_deadline - Duration::from_millis(1))
                .is_empty()
        );

        // At deadline: single coalesced flush with latest state (#10).
        let drained = coalescer.drain_due(fixed_deadline);
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].new_state.as_ref(), &[10; 64][..]);
        assert!(coalescer.next_deadline().is_none());
        assert_eq!(coalescer.pending_bytes, 0);
        assert_eq!(coalescer.coalesced_updates, 8);
    }

    #[test]
    fn update_after_window_elapses_flushes_immediately_again() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(3);

        let _ = coalescer.submit(key, test_state(1, 32), false, false, false, t0);
        let after = coalescer.submit(
            key,
            test_state(2, 32),
            false,
            false,
            false,
            t0 + BROADCAST_COALESCE_WINDOW,
        );
        assert_eq!(after.to_flush.len(), 1);
        assert_eq!(after.to_flush[0].new_state.as_ref(), &[2; 32][..]);
        assert!(!after.replaced_buffered);
        assert!(coalescer.next_deadline().is_none());
    }

    #[test]
    fn retry_and_reemit_bypass_when_empty_and_drop_when_superseded() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(4);

        // Retry with nothing buffered passes straight through without stamping
        // `last_flushed`, so an immediate real update right after still gets 0ms.
        let retry = coalescer.submit(key, test_state(1, 32), true, false, false, t0);
        assert_eq!(retry.to_flush.len(), 1);
        assert!(retry.to_flush[0].is_retry);

        let fresh1 = coalescer.submit(
            key,
            test_state(2, 32),
            false,
            false,
            false,
            t0 + Duration::from_millis(5),
        );
        assert_eq!(fresh1.to_flush.len(), 1);

        // Buffer a second fresh update.
        let fresh2 = coalescer.submit(
            key,
            test_state(3, 32),
            false,
            false,
            false,
            t0 + Duration::from_millis(10),
        );
        assert!(fresh2.to_flush.is_empty());

        // Stale retry and reemit arriving while `fresh2` is buffered are dropped.
        let stale_retry = coalescer.submit(
            key,
            test_state(1, 32),
            true,
            false,
            false,
            t0 + Duration::from_millis(20),
        );
        assert!(stale_retry.to_flush.is_empty());
        let stale_reemit = coalescer.submit(
            key,
            test_state(1, 32),
            false,
            true,
            false,
            t0 + Duration::from_millis(25),
        );
        assert!(stale_reemit.to_flush.is_empty());

        let drained = coalescer.drain_due(t0 + Duration::from_millis(200));
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].new_state.as_ref(), &[3; 32][..]);
        assert!(!drained[0].is_retry && !drained[0].is_reemit);
    }

    #[test]
    fn banned_contract_drops_buffered_entry_and_passes_through() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        let key = test_key(5);

        let _ = coalescer.submit(key, test_state(1, 100), false, false, false, t0);
        let _ = coalescer.submit(
            key,
            test_state(2, 100),
            false,
            false,
            false,
            t0 + Duration::from_millis(10),
        );
        assert_eq!(coalescer.pending_bytes, 100);

        let banned = coalescer.submit(
            key,
            test_state(3, 100),
            false,
            false,
            true,
            t0 + Duration::from_millis(20),
        );
        assert_eq!(banned.to_flush.len(), 1);
        assert_eq!(coalescer.pending_bytes, 0);
        assert!(coalescer.next_deadline().is_none());
    }

    #[test]
    fn contract_cap_evicts_earliest_deadline() {
        let mut coalescer = BroadcastCoalescer::with_limits(BROADCAST_COALESCE_WINDOW, 2, 1024);
        let t0 = Instant::now();
        let k1 = test_key(10);
        let k2 = test_key(11);
        let k3 = test_key(12);

        // Prime leading edge at staggered timestamps so deadlines differ.
        let _ = coalescer.submit(k1, test_state(1, 16), false, false, false, t0);
        let _ = coalescer.submit(
            k2,
            test_state(2, 16),
            false,
            false,
            false,
            t0 + Duration::from_millis(5),
        );
        let _ = coalescer.submit(
            k3,
            test_state(3, 16),
            false,
            false,
            false,
            t0 + Duration::from_millis(10),
        );

        // Buffer k1 and k2 (fills cap = 2).
        let o1 = coalescer.submit(
            k1,
            test_state(11, 16),
            false,
            false,
            false,
            t0 + Duration::from_millis(20),
        );
        assert!(o1.to_flush.is_empty());
        let o2 = coalescer.submit(
            k2,
            test_state(22, 16),
            false,
            false,
            false,
            t0 + Duration::from_millis(20),
        );
        assert!(o2.to_flush.is_empty());

        // Buffering k3 must evict k1 (earliest deadline t0 + 100ms).
        let o3 = coalescer.submit(
            k3,
            test_state(33, 16),
            false,
            false,
            false,
            t0 + Duration::from_millis(20),
        );
        assert_eq!(o3.to_flush.len(), 1);
        assert_eq!(o3.to_flush[0].key, k1);
        assert_eq!(coalescer.pending.len(), 2);
        assert_eq!(coalescer.pending_bytes, 32);
    }

    #[test]
    fn byte_cap_evicts_earliest_and_oversized_state_flushes_immediately() {
        let mut coalescer = BroadcastCoalescer::with_limits(BROADCAST_COALESCE_WINDOW, 16, 100);
        let t0 = Instant::now();
        let k1 = test_key(20);
        let k2 = test_key(21);

        let _ = coalescer.submit(k1, test_state(1, 60), false, false, false, t0);
        let _ = coalescer.submit(
            k2,
            test_state(2, 60),
            false,
            false,
            false,
            t0 + Duration::from_millis(5),
        );

        // Buffer k1 (60 bytes <= 100).
        let o1 = coalescer.submit(
            k1,
            test_state(11, 60),
            false,
            false,
            false,
            t0 + Duration::from_millis(10),
        );
        assert!(o1.to_flush.is_empty());
        assert_eq!(coalescer.pending_bytes, 60);

        // Buffering k2 (60 bytes) would hit 120 > 100 -> evicts k1 first.
        let o2 = coalescer.submit(
            k2,
            test_state(22, 60),
            false,
            false,
            false,
            t0 + Duration::from_millis(15),
        );
        assert_eq!(o2.to_flush.len(), 1);
        assert_eq!(o2.to_flush[0].key, k1);
        assert_eq!(coalescer.pending_bytes, 60);

        // Replacing k2 with an oversized 150-byte state flushes k2 immediately
        // and reports `replaced_buffered = true`.
        let o3 = coalescer.submit(
            k2,
            test_state(23, 150),
            false,
            false,
            false,
            t0 + Duration::from_millis(20),
        );
        assert!(o3.replaced_buffered);
        assert_eq!(o3.to_flush.len(), 1);
        assert_eq!(o3.to_flush[0].key, k2);
        assert_eq!(o3.to_flush[0].new_state.size(), 150);
        assert_eq!(coalescer.pending_bytes, 0);
    }

    #[test]
    fn last_flushed_table_stays_bounded() {
        let mut coalescer = BroadcastCoalescer::new();
        let t0 = Instant::now();
        for i in 0..(MAX_LAST_FLUSHED_ENTRIES + 128) {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            let key =
                ContractKey::from_id_and_code(ContractInstanceId::new(bytes), CodeHash::new(bytes));
            let _ = coalescer.submit(key, test_state(1, 8), false, false, false, t0);
        }
        assert!(coalescer.last_flushed.len() <= MAX_LAST_FLUSHED_ENTRIES);
    }
}
