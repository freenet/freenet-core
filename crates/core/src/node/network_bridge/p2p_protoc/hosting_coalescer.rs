//! Leading-edge coalescer for outbound `NodeEvent::BroadcastHostingUpdate`.
//!
//! When a node rapidly adds or evicts multiple contracts (startup catch-up,
//! subscription fan-in, or eviction sweeps), broadcasting one
//! `NeighborHostingMessage::HostingAnnounce` per contract multiplies
//! serialization and fan-out across every connected neighbor.
//!
//! This coalescer runs synchronously inside `P2pConnManager`'s event loop and
//! uses `tokio::time::Instant` via `zombie_sweep::next_wake` (zero extra tasks,
//! deterministic under `tokio::time::pause()`):
//!
//! - **Leading-edge (0 ms isolated latency)**: a non-response `HostingAnnounce`
//!   arriving when nothing is pending and at least
//!   [`HOSTING_BROADCAST_COALESCE_WINDOW`] has elapsed since the last flush is
//!   emitted immediately.
//! - **Fixed-window burst coalescing**: follow-up non-response announces
//!   arriving within [`HOSTING_BROADCAST_COALESCE_WINDOW`] of the last flush
//!   are merged into a single `BTreeMap<[u8; 32], HostingDelta>`
//!   until `last_flushed + HOSTING_BROADCAST_COALESCE_WINDOW`. The deadline is
//!   never extended on arrival, preventing starvation under continuous churn.
//! - **Last-write-wins (no cancel-out)**: each contract's latest delta
//!   (`Added` or `Removed`) is retained explicitly rather than cancelling
//!   `Added` against `Removed`. Cancelling out would drop retractions in a
//!   `Removed -> Added -> Removed` burst or lose a retraction following a
//!   leading-edge `Added`.
//! - **Bounded buffer threshold & causal ordering**: reaching
//!   [`HOSTING_BROADCAST_MAX_BATCH`] distinct buffered contracts flushes the
//!   pending batch immediately (this is a buffer flush threshold, not a wire
//!   size cap on a single oversized incoming announce), and any
//!   non-coalesceable message (`is_response: true`, `HostingStateRequest`,
//!   `HostingStateResponse`, `HostingStateDigestRequest`,
//!   `HostingStateUnchanged`) flushes any pending batch first so neighbors
//!   observe updates in causal order.

use std::collections::BTreeMap;

use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::{Duration, Instant};

use crate::message::NeighborHostingMessage;

/// Fixed coalescing window for rapid outbound `HostingAnnounce` bursts.
pub(super) const HOSTING_BROADCAST_COALESCE_WINDOW: Duration = Duration::from_millis(200);

/// Maximum distinct contracts buffered before flushing the batch immediately.
pub(super) const HOSTING_BROADCAST_MAX_BATCH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HostingDelta {
    Added,
    Removed,
}

pub(super) struct HostingBroadcastCoalescer {
    window: Duration,
    max_batch: usize,
    pending: BTreeMap<[u8; 32], HostingDelta>,
    deadline: Option<Instant>,
    last_flushed: Option<Instant>,
    coalesced_events: u64,
}

fn instance_id_bytes(id: ContractInstanceId) -> [u8; 32] {
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(id.as_bytes());
    bytes
}

impl HostingBroadcastCoalescer {
    pub(super) fn new() -> Self {
        Self::with_limits(
            HOSTING_BROADCAST_COALESCE_WINDOW,
            HOSTING_BROADCAST_MAX_BATCH,
        )
    }

    pub(super) fn with_limits(window: Duration, max_batch: usize) -> Self {
        Self {
            window,
            max_batch: max_batch.max(1),
            pending: BTreeMap::new(),
            deadline: None,
            last_flushed: None,
            coalesced_events: 0,
        }
    }

    /// Total `HostingAnnounce` broadcasts saved by merging into an already-pending batch.
    pub(super) fn coalesced_events(&self) -> u64 {
        self.coalesced_events
    }

    /// Deadline for flushing the current pending batch, if any. O(1).
    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Submit an outbound `NeighborHostingMessage` at `now`.
    ///
    /// Returns up to two messages to broadcast immediately, in causal order.
    pub(super) fn submit(
        &mut self,
        message: NeighborHostingMessage,
        now: Instant,
    ) -> [Option<NeighborHostingMessage>; 2] {
        match message {
            NeighborHostingMessage::HostingAnnounce {
                added,
                removed,
                is_response: false,
            } => {
                if added.is_empty() && removed.is_empty() {
                    return [None, None];
                }

                // Leading-edge fast path: emit isolated updates immediately.
                let outside_window = self
                    .last_flushed
                    .is_none_or(|last| now.saturating_duration_since(last) >= self.window);
                if self.pending.is_empty() && outside_window {
                    self.last_flushed = Some(now);
                    return [
                        Some(NeighborHostingMessage::HostingAnnounce {
                            added,
                            removed,
                            is_response: false,
                        }),
                        None,
                    ];
                }

                // Count broadcasts saved: merging into an already non-empty
                // pending batch eliminates one wire fan-out (mirrors
                // `BroadcastCoalescer::coalesced_updates`).
                if !self.pending.is_empty() {
                    self.coalesced_events = self.coalesced_events.saturating_add(1);
                }

                // Apply `added` then `removed` so an ID named in both lists
                // resolves to `Removed`, matching `NeighborHostingManager::handle_message_at`.
                for id in added {
                    self.pending
                        .insert(instance_id_bytes(id), HostingDelta::Added);
                }
                for id in removed {
                    self.pending
                        .insert(instance_id_bytes(id), HostingDelta::Removed);
                }

                if self.pending.len() >= self.max_batch {
                    return [self.take_pending(now), None];
                }

                if self.deadline.is_none() {
                    let fixed_deadline = self
                        .last_flushed
                        .map(|last| last + self.window)
                        .unwrap_or(now + self.window);
                    self.deadline = Some(fixed_deadline);
                }
                [None, None]
            }
            other @ (NeighborHostingMessage::HostingAnnounce {
                is_response: true, ..
            }
            | NeighborHostingMessage::HostingStateRequest
            | NeighborHostingMessage::HostingStateResponse { .. }
            | NeighborHostingMessage::HostingStateDigestRequest { .. }
            | NeighborHostingMessage::HostingStateUnchanged) => {
                let flushed = self.take_pending(now);
                [flushed, Some(other)]
            }
        }
    }

    /// Drain the pending batch if its deadline has arrived at or before `now`.
    pub(super) fn drain_due(&mut self, now: Instant) -> Option<NeighborHostingMessage> {
        if self.deadline.is_some_and(|d| d <= now) {
            self.take_pending(now)
        } else {
            None
        }
    }

    fn take_pending(&mut self, now: Instant) -> Option<NeighborHostingMessage> {
        self.deadline = None;
        if self.pending.is_empty() {
            return None;
        }
        let mut added = Vec::new();
        let mut removed = Vec::new();
        for (bytes, delta) in std::mem::take(&mut self.pending) {
            let id = ContractInstanceId::new(bytes);
            match delta {
                HostingDelta::Added => added.push(id),
                HostingDelta::Removed => removed.push(id),
            }
        }
        self.last_flushed = Some(now);
        Some(NeighborHostingMessage::HostingAnnounce {
            added,
            removed,
            is_response: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> ContractInstanceId {
        ContractInstanceId::new([byte; 32])
    }

    fn announce(
        added: Vec<ContractInstanceId>,
        removed: Vec<ContractInstanceId>,
    ) -> NeighborHostingMessage {
        NeighborHostingMessage::HostingAnnounce {
            added,
            removed,
            is_response: false,
        }
    }

    #[test]
    fn leading_edge_emits_immediately_and_burst_coalesces_on_fixed_window() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::new();

        // First isolated announce emits at 0 ms.
        let out = c.submit(announce(vec![id(1)], vec![]), t0);
        assert_eq!(out, [Some(announce(vec![id(1)], vec![])), None]);
        assert_eq!(c.next_deadline(), None);

        // Burst within 200 ms is buffered with fixed deadline t0 + 200 ms.
        let t1 = t0 + Duration::from_millis(50);
        assert_eq!(c.submit(announce(vec![id(3)], vec![]), t1), [None, None]);
        let deadline = t0 + HOSTING_BROADCAST_COALESCE_WINDOW;
        assert_eq!(c.next_deadline(), Some(deadline));

        // Second arrival at t0 + 150 ms does NOT extend the fixed deadline.
        let t2 = t0 + Duration::from_millis(150);
        assert_eq!(c.submit(announce(vec![id(2)], vec![]), t2), [None, None]);
        assert_eq!(c.next_deadline(), Some(deadline));
        assert_eq!(c.drain_due(t0 + Duration::from_millis(199)), None);

        // At deadline, single coalesced announce is emitted in deterministic BTreeMap order.
        assert_eq!(
            c.drain_due(deadline),
            Some(announce(vec![id(2), id(3)], vec![]))
        );
        assert_eq!(c.next_deadline(), None);
        // Two buffered events merged into one broadcast => 1 broadcast saved.
        assert_eq!(c.coalesced_events(), 1);

        // After another quiet window, leading edge fires immediately again.
        let t3 = deadline + HOSTING_BROADCAST_COALESCE_WINDOW;
        assert_eq!(
            c.submit(announce(vec![id(4)], vec![]), t3),
            [Some(announce(vec![id(4)], vec![])), None]
        );
        // A lone buffered event flushed alone saves 0 broadcasts.
        let t4 = t3 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![id(5)], vec![]), t4), [None, None]);
        assert_eq!(
            c.drain_due(t3 + HOSTING_BROADCAST_COALESCE_WINDOW),
            Some(announce(vec![id(5)], vec![]))
        );
        assert_eq!(c.coalesced_events(), 1);
    }

    #[test]
    fn last_write_wins_preserves_retractions_and_readditions() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::new();

        // Leading-edge add for contract 1.
        assert_eq!(
            c.submit(announce(vec![id(1)], vec![]), t0),
            [Some(announce(vec![id(1)], vec![])), None]
        );

        // Within window: remove 1 (must NOT cancel out; peers already saw add 1).
        let t1 = t0 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![], vec![id(1)]), t1), [None, None]);

        // Within window: remove -> add -> remove for contract 2 must end as Removed.
        assert_eq!(c.submit(announce(vec![], vec![id(2)]), t1), [None, None]);
        assert_eq!(c.submit(announce(vec![id(2)], vec![]), t1), [None, None]);
        assert_eq!(c.submit(announce(vec![], vec![id(2)]), t1), [None, None]);

        // Within window: remove -> add for contract 3 must end as Added.
        assert_eq!(c.submit(announce(vec![], vec![id(3)]), t1), [None, None]);
        assert_eq!(c.submit(announce(vec![id(3)], vec![]), t1), [None, None]);

        // Same message naming contract 4 in both added and removed resolves to Removed.
        assert_eq!(
            c.submit(announce(vec![id(4)], vec![id(4)]), t1),
            [None, None]
        );

        let flushed = c
            .drain_due(t0 + HOSTING_BROADCAST_COALESCE_WINDOW)
            .expect("coalesced batch must flush at deadline");
        assert_eq!(flushed, announce(vec![id(3)], vec![id(1), id(2), id(4)]));
    }

    #[test]
    fn max_batch_flushes_immediately() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::with_limits(Duration::from_millis(200), 3);

        // Leading-edge flush.
        assert!(c.submit(announce(vec![id(0)], vec![]), t0)[0].is_some());

        let t1 = t0 + Duration::from_millis(20);
        assert_eq!(c.submit(announce(vec![id(1)], vec![]), t1), [None, None]);
        assert_eq!(c.submit(announce(vec![id(2)], vec![]), t1), [None, None]);
        // Third distinct contract hits max_batch = 3 and flushes immediately.
        assert_eq!(
            c.submit(announce(vec![id(3)], vec![]), t1),
            [Some(announce(vec![id(1), id(2), id(3)], vec![])), None]
        );
        assert_eq!(c.next_deadline(), None);
    }

    #[test]
    fn non_coalesceable_messages_flush_pending_first_for_causal_order() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::new();

        // Prime window with leading-edge announce, then buffer id(2).
        assert!(c.submit(announce(vec![id(1)], vec![]), t0)[0].is_some());
        let t1 = t0 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![id(2)], vec![]), t1), [None, None]);

        // Response announce flushes buffered delta first, then emits itself.
        let resp = NeighborHostingMessage::HostingAnnounce {
            added: vec![id(9)],
            removed: vec![],
            is_response: true,
        };
        let out = c.submit(resp.clone(), t1 + Duration::from_millis(5));
        assert_eq!(out, [Some(announce(vec![id(2)], vec![])), Some(resp)]);
        assert_eq!(c.next_deadline(), None);

        // Empty non-response announce is a no-op.
        assert_eq!(
            c.submit(announce(vec![], vec![]), t1 + Duration::from_millis(10)),
            [None, None]
        );
    }

    #[test]
    fn non_coalesceable_variants_preserve_causal_order_and_empty_leading_edge() {
        let t0 = Instant::now();
        let variants = [
            NeighborHostingMessage::HostingStateRequest,
            NeighborHostingMessage::HostingStateResponse {
                contracts: vec![id(7)],
            },
            NeighborHostingMessage::HostingStateDigestRequest {
                digest: 42,
                count: 1,
            },
            NeighborHostingMessage::HostingStateUnchanged,
        ];

        for variant in variants {
            let mut c = HostingBroadcastCoalescer::new();
            // Submitting when pending is empty passes through and does NOT
            // suppress the next announce's leading edge.
            assert_eq!(c.submit(variant.clone(), t0), [None, Some(variant.clone())]);
            assert_eq!(
                c.submit(announce(vec![id(1)], vec![]), t0 + Duration::from_millis(5)),
                [Some(announce(vec![id(1)], vec![])), None]
            );

            // Submitting while pending is non-empty flushes pending first.
            let t1 = t0 + Duration::from_millis(20);
            assert_eq!(c.submit(announce(vec![id(2)], vec![]), t1), [None, None]);
            assert_eq!(
                c.submit(variant.clone(), t1 + Duration::from_millis(5)),
                [Some(announce(vec![id(2)], vec![])), Some(variant)]
            );
            assert_eq!(c.next_deadline(), None);
        }
    }

    #[test]
    fn edge_cases_past_deadline_submit_max_batch_followup_and_zero_limits() {
        let t0 = Instant::now();

        // Follow-up immediately after a max_batch flush must be buffered
        // (proving `last_flushed` updated on max_batch flush).
        let mut c = HostingBroadcastCoalescer::with_limits(Duration::from_millis(200), 2);
        assert!(c.submit(announce(vec![id(0)], vec![]), t0)[0].is_some());
        let t1 = t0 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![id(1)], vec![]), t1), [None, None]);
        assert_eq!(
            c.submit(announce(vec![id(2)], vec![]), t1),
            [Some(announce(vec![id(1), id(2)], vec![])), None]
        );
        let t2 = t1 + Duration::from_millis(5);
        assert_eq!(c.submit(announce(vec![id(3)], vec![]), t2), [None, None]);
        assert_eq!(c.next_deadline(), Some(t1 + Duration::from_millis(200)));

        // Submit arriving at now >= deadline while pending is non-empty (and
        // below max_batch) merges into pending and preserves the already-due
        // deadline for drain_due.
        let mut c2 = HostingBroadcastCoalescer::with_limits(Duration::from_millis(200), 4);
        assert!(c2.submit(announce(vec![id(0)], vec![]), t0)[0].is_some());
        assert_eq!(
            c2.submit(
                announce(vec![id(3)], vec![]),
                t0 + Duration::from_millis(10)
            ),
            [None, None]
        );
        let t_late = t0 + Duration::from_millis(250);
        assert_eq!(
            c2.submit(announce(vec![id(4)], vec![]), t_late),
            [None, None]
        );
        assert!(c2.next_deadline().unwrap() <= t_late);
        assert_eq!(
            c2.drain_due(t_late),
            Some(announce(vec![id(3), id(4)], vec![]))
        );

        // Zero window always emits on leading edge; max_batch=0 clamps to 1.
        let mut zero = HostingBroadcastCoalescer::with_limits(Duration::ZERO, 0);
        assert_eq!(
            zero.submit(announce(vec![id(1)], vec![]), t0),
            [Some(announce(vec![id(1)], vec![])), None]
        );
        assert_eq!(
            zero.submit(announce(vec![id(2)], vec![]), t0),
            [Some(announce(vec![id(2)], vec![])), None]
        );
        assert_eq!(zero.next_deadline(), None);
    }
}
