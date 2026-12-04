//! Leading-edge coalescer for outbound `NodeEvent::BroadcastHostingUpdate`.
//!
//! Cache eviction sweeps (`RuntimePool::remove_contract` -> `emit_hosting_retraction`)
//! can evict dozens of contracts back-to-back in microseconds, producing one
//! `HostingAnnounce { added: [], removed: [id] }` per evicted contract. Fanning
//! each individual retraction out across every connected neighbor multiplies
//! serialization and packet overhead.
//!
//! Conversely, hosting additions (`HostingAnnounce { added: [..], .. }`) are
//! latency-critical mesh-formation signals: delaying a newly hosted contract's
//! announcement creates a blind window where neighbors miss UPDATE fan-out or
//! later push stale state via overlap sync after newer updates have arrived.
//!
//! This coalescer runs synchronously inside `P2pConnManager`'s event loop and
//! uses `tokio::time::Instant` via `zombie_sweep::next_wake` (zero extra tasks,
//! deterministic under `tokio::time::pause()`):
//!
//! - **0 ms latency for additions (`added` non-empty)**: every non-response
//!   announce carrying additions is emitted immediately, piggybacking any
//!   pending retractions into the same wire message (with any ID present in
//!   both `pending` and `added` resolved to `added`, and any ID present in
//!   both `added` and `removed` of the incoming message resolved to `removed`
//!   to match `NeighborHostingManager::handle_message_at`).
//! - **Leading-edge 0 ms latency for isolated retractions**: a retraction-only
//!   announce arriving when nothing is pending and at least
//!   [`HOSTING_BROADCAST_COALESCE_WINDOW`] has elapsed since the last
//!   retraction flush is emitted immediately.
//! - **Fixed-window burst coalescing for retractions**: follow-up retractions
//!   arriving within [`HOSTING_BROADCAST_COALESCE_WINDOW`] of the last
//!   retraction flush are merged into a `BTreeSet<[u8; 32]>` until
//!   `last_retraction_flushed + HOSTING_BROADCAST_COALESCE_WINDOW`. The
//!   deadline is never extended on arrival, preventing starvation under
//!   continuous eviction churn.
//! - **Bounded buffer threshold & causal ordering**: reaching
//!   [`HOSTING_BROADCAST_MAX_BATCH`] distinct buffered retractions flushes the
//!   pending batch immediately (buffer flush threshold, not a wire ceiling for
//!   an oversized single incoming message), and any non-coalesceable message
//!   (`is_response: true`, `HostingStateRequest`, `HostingStateResponse`,
//!   `HostingStateDigestRequest`, `HostingStateUnchanged`) flushes any pending
//!   retractions first so neighbors observe updates in causal order.

use std::collections::BTreeSet;

use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::{Duration, Instant};

use crate::message::NeighborHostingMessage;

/// Fixed coalescing window for rapid outbound retraction (`removed`-only) bursts.
pub(super) const HOSTING_BROADCAST_COALESCE_WINDOW: Duration = Duration::from_millis(200);

/// Maximum distinct buffered retractions before flushing the batch immediately.
pub(super) const HOSTING_BROADCAST_MAX_BATCH: usize = 64;

pub(super) struct HostingBroadcastCoalescer {
    window: Duration,
    max_batch: usize,
    pending_removed: BTreeSet<[u8; 32]>,
    deadline: Option<Instant>,
    last_retraction_flushed: Option<Instant>,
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
            pending_removed: BTreeSet::new(),
            deadline: None,
            last_retraction_flushed: None,
            coalesced_events: 0,
        }
    }

    /// Total retraction broadcasts saved by merging into an already-pending batch
    /// or piggybacking onto an immediate addition announce.
    pub(super) fn coalesced_events(&self) -> u64 {
        self.coalesced_events
    }

    /// Deadline for flushing the current pending retraction batch, if any. O(1).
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

                // Additions always flush immediately (0 ms mesh-formation latency).
                // If retractions are pending, piggyback them into the same wire
                // message so causal order holds and one wire fan-out is saved.
                if !added.is_empty() {
                    if self.pending_removed.is_empty() {
                        return [
                            Some(NeighborHostingMessage::HostingAnnounce {
                                added,
                                removed,
                                is_response: false,
                            }),
                            None,
                        ];
                    }

                    // Incoming `added` supersedes any buffered retraction for the
                    // same contract; incoming `removed` wins over incoming `added`
                    // to match `NeighborHostingManager::handle_message_at`.
                    self.deadline = None;
                    self.coalesced_events = self.coalesced_events.saturating_add(1);
                    let mut merged_removed = std::mem::take(&mut self.pending_removed);
                    let mut incoming_removed = BTreeSet::new();
                    for id in removed {
                        let b = instance_id_bytes(id);
                        incoming_removed.insert(b);
                        merged_removed.insert(b);
                    }
                    let mut merged_added_set = BTreeSet::new();
                    for id in added {
                        let b = instance_id_bytes(id);
                        if !incoming_removed.contains(&b) {
                            merged_removed.remove(&b);
                            merged_added_set.insert(b);
                        }
                    }
                    self.last_retraction_flushed = Some(now);
                    return [
                        Some(NeighborHostingMessage::HostingAnnounce {
                            added: merged_added_set
                                .into_iter()
                                .map(ContractInstanceId::new)
                                .collect(),
                            removed: merged_removed
                                .into_iter()
                                .map(ContractInstanceId::new)
                                .collect(),
                            is_response: false,
                        }),
                        None,
                    ];
                }

                // Retraction-only (`added` is empty, `removed` is non-empty).
                // Leading-edge fast path: emit isolated retractions immediately.
                let outside_window = self
                    .last_retraction_flushed
                    .is_none_or(|last| now.saturating_duration_since(last) >= self.window);
                if self.pending_removed.is_empty() && outside_window {
                    self.last_retraction_flushed = Some(now);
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
                if !self.pending_removed.is_empty() {
                    self.coalesced_events = self.coalesced_events.saturating_add(1);
                }
                for id in removed {
                    self.pending_removed.insert(instance_id_bytes(id));
                }

                if self.pending_removed.len() >= self.max_batch {
                    return [self.take_pending(now), None];
                }

                if self.deadline.is_none() {
                    let fixed_deadline = self
                        .last_retraction_flushed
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

    /// Drain the pending retraction batch if its deadline has arrived at or before `now`.
    pub(super) fn drain_due(&mut self, now: Instant) -> Option<NeighborHostingMessage> {
        if self.deadline.is_some_and(|d| d <= now) {
            self.take_pending(now)
        } else {
            None
        }
    }

    fn take_pending(&mut self, now: Instant) -> Option<NeighborHostingMessage> {
        self.deadline = None;
        if self.pending_removed.is_empty() {
            return None;
        }
        let removed: Vec<ContractInstanceId> = std::mem::take(&mut self.pending_removed)
            .into_iter()
            .map(ContractInstanceId::new)
            .collect();
        self.last_retraction_flushed = Some(now);
        Some(NeighborHostingMessage::HostingAnnounce {
            added: Vec::new(),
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
    fn additions_always_emit_immediately_even_back_to_back() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::new();

        // Two additions 1 ms apart (e.g. related + gated contract during PUT)
        // must both emit at 0 ms so proximity mesh formation is never delayed.
        assert_eq!(
            c.submit(announce(vec![id(1)], vec![]), t0),
            [Some(announce(vec![id(1)], vec![])), None]
        );
        assert_eq!(
            c.submit(announce(vec![id(2)], vec![]), t0 + Duration::from_millis(1)),
            [Some(announce(vec![id(2)], vec![])), None]
        );
        assert_eq!(c.next_deadline(), None);
        assert_eq!(c.coalesced_events(), 0);
    }

    #[test]
    fn leading_edge_retraction_emits_immediately_and_burst_coalesces_on_fixed_window() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::new();

        // First isolated retraction emits at 0 ms.
        let out = c.submit(announce(vec![], vec![id(1)]), t0);
        assert_eq!(out, [Some(announce(vec![], vec![id(1)])), None]);
        assert_eq!(c.next_deadline(), None);

        // Burst of retractions within 200 ms is buffered with fixed deadline t0 + 200 ms.
        let t1 = t0 + Duration::from_millis(50);
        assert_eq!(c.submit(announce(vec![], vec![id(3)]), t1), [None, None]);
        let deadline = t0 + HOSTING_BROADCAST_COALESCE_WINDOW;
        assert_eq!(c.next_deadline(), Some(deadline));

        // Second arrival at t0 + 150 ms does NOT extend the fixed deadline.
        let t2 = t0 + Duration::from_millis(150);
        assert_eq!(c.submit(announce(vec![], vec![id(2)]), t2), [None, None]);
        assert_eq!(c.next_deadline(), Some(deadline));
        assert_eq!(c.drain_due(t0 + Duration::from_millis(199)), None);

        // At deadline, single coalesced retraction is emitted in deterministic BTreeSet order.
        assert_eq!(
            c.drain_due(deadline),
            Some(announce(vec![], vec![id(2), id(3)]))
        );
        assert_eq!(c.next_deadline(), None);
        // Two buffered retractions merged into one broadcast => 1 broadcast saved.
        assert_eq!(c.coalesced_events(), 1);

        // After another quiet window, leading edge fires immediately again.
        let t3 = deadline + HOSTING_BROADCAST_COALESCE_WINDOW;
        assert_eq!(
            c.submit(announce(vec![], vec![id(4)]), t3),
            [Some(announce(vec![], vec![id(4)])), None]
        );
        // A lone buffered retraction flushed alone saves 0 broadcasts.
        let t4 = t3 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![], vec![id(5)]), t4), [None, None]);
        assert_eq!(
            c.drain_due(t3 + HOSTING_BROADCAST_COALESCE_WINDOW),
            Some(announce(vec![], vec![id(5)]))
        );
        assert_eq!(c.coalesced_events(), 1);
    }

    #[test]
    fn addition_piggybacks_pending_retractions_and_preserves_causal_order() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::new();

        // Prime retraction window with leading-edge remove(0), then buffer remove(1) and remove(2).
        assert_eq!(
            c.submit(announce(vec![], vec![id(0)]), t0),
            [Some(announce(vec![], vec![id(0)])), None]
        );
        let t1 = t0 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![], vec![id(1)]), t1), [None, None]);
        assert_eq!(c.submit(announce(vec![], vec![id(2)]), t1), [None, None]);

        // Re-adding contract 1 + adding contract 3 (with contract 4 in both added & removed)
        // must flush immediately: 1 and 3 in `added`, 2 and 4 in `removed`.
        let out = c.submit(
            announce(vec![id(1), id(3), id(4)], vec![id(4)]),
            t1 + Duration::from_millis(5),
        );
        assert_eq!(
            out,
            [Some(announce(vec![id(1), id(3)], vec![id(2), id(4)])), None]
        );
        assert_eq!(c.next_deadline(), None);
        // 1 saved from merging remove(2) onto remove(1) + 1 saved from piggybacking onto add.
        assert_eq!(c.coalesced_events(), 2);

        // Subsequent remove(1) within the retraction window is buffered and NOT lost.
        let t2 = t1 + Duration::from_millis(20);
        assert_eq!(c.submit(announce(vec![], vec![id(1)]), t2), [None, None]);
        assert_eq!(
            c.drain_due(t1 + Duration::from_millis(5) + HOSTING_BROADCAST_COALESCE_WINDOW),
            Some(announce(vec![], vec![id(1)]))
        );
    }

    #[test]
    fn max_batch_flushes_immediately() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::with_limits(Duration::from_millis(200), 3);

        // Leading-edge flush.
        assert!(c.submit(announce(vec![], vec![id(0)]), t0)[0].is_some());

        let t1 = t0 + Duration::from_millis(20);
        assert_eq!(c.submit(announce(vec![], vec![id(1)]), t1), [None, None]);
        assert_eq!(c.submit(announce(vec![], vec![id(2)]), t1), [None, None]);
        // Third distinct contract hits max_batch = 3 and flushes immediately.
        assert_eq!(
            c.submit(announce(vec![], vec![id(3)]), t1),
            [Some(announce(vec![], vec![id(1), id(2), id(3)])), None]
        );
        assert_eq!(c.next_deadline(), None);
    }

    #[test]
    fn non_coalesceable_messages_flush_pending_first_for_causal_order() {
        let t0 = Instant::now();
        let mut c = HostingBroadcastCoalescer::new();

        // Prime window with leading-edge retraction, then buffer id(2).
        assert!(c.submit(announce(vec![], vec![id(1)]), t0)[0].is_some());
        let t1 = t0 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![], vec![id(2)]), t1), [None, None]);

        // Response announce flushes buffered retraction first, then emits itself.
        let resp = NeighborHostingMessage::HostingAnnounce {
            added: vec![id(9)],
            removed: vec![],
            is_response: true,
        };
        let out = c.submit(resp.clone(), t1 + Duration::from_millis(5));
        assert_eq!(out, [Some(announce(vec![], vec![id(2)])), Some(resp)]);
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
            // suppress the next retraction's leading edge.
            assert_eq!(c.submit(variant.clone(), t0), [None, Some(variant.clone())]);
            assert_eq!(
                c.submit(announce(vec![], vec![id(1)]), t0 + Duration::from_millis(5)),
                [Some(announce(vec![], vec![id(1)])), None]
            );

            // Submitting while pending is non-empty flushes pending first.
            let t1 = t0 + Duration::from_millis(20);
            assert_eq!(c.submit(announce(vec![], vec![id(2)]), t1), [None, None]);
            assert_eq!(
                c.submit(variant.clone(), t1 + Duration::from_millis(5)),
                [Some(announce(vec![], vec![id(2)])), Some(variant)]
            );
            assert_eq!(c.next_deadline(), None);
        }
    }

    #[test]
    fn edge_cases_past_deadline_submit_max_batch_followup_and_zero_limits() {
        let t0 = Instant::now();

        // Follow-up immediately after a max_batch flush must be buffered
        // (proving `last_retraction_flushed` updated on max_batch flush).
        let mut c = HostingBroadcastCoalescer::with_limits(Duration::from_millis(200), 2);
        assert!(c.submit(announce(vec![], vec![id(0)]), t0)[0].is_some());
        let t1 = t0 + Duration::from_millis(10);
        assert_eq!(c.submit(announce(vec![], vec![id(1)]), t1), [None, None]);
        assert_eq!(
            c.submit(announce(vec![], vec![id(2)]), t1),
            [Some(announce(vec![], vec![id(1), id(2)])), None]
        );
        let t2 = t1 + Duration::from_millis(5);
        assert_eq!(c.submit(announce(vec![], vec![id(3)]), t2), [None, None]);
        assert_eq!(c.next_deadline(), Some(t1 + Duration::from_millis(200)));

        // Submit arriving at now >= deadline while pending is non-empty (and
        // below max_batch) merges into pending and preserves the already-due
        // deadline for drain_due.
        let mut c2 = HostingBroadcastCoalescer::with_limits(Duration::from_millis(200), 4);
        assert!(c2.submit(announce(vec![], vec![id(0)]), t0)[0].is_some());
        assert_eq!(
            c2.submit(
                announce(vec![], vec![id(3)]),
                t0 + Duration::from_millis(10)
            ),
            [None, None]
        );
        let t_late = t0 + Duration::from_millis(250);
        assert_eq!(
            c2.submit(announce(vec![], vec![id(4)]), t_late),
            [None, None]
        );
        assert!(c2.next_deadline().unwrap() <= t_late);
        assert_eq!(
            c2.drain_due(t_late),
            Some(announce(vec![], vec![id(3), id(4)]))
        );

        // Zero window always emits on leading edge; max_batch=0 clamps to 1
        // (tested separately with a non-zero window).
        let mut zero_win = HostingBroadcastCoalescer::with_limits(Duration::ZERO, 4);
        assert_eq!(
            zero_win.submit(announce(vec![], vec![id(1)]), t0),
            [Some(announce(vec![], vec![id(1)])), None]
        );
        assert_eq!(
            zero_win.submit(announce(vec![], vec![id(2)]), t0),
            [Some(announce(vec![], vec![id(2)])), None]
        );
        assert_eq!(zero_win.next_deadline(), None);

        let mut zero_batch = HostingBroadcastCoalescer::with_limits(Duration::from_millis(200), 0);
        assert!(zero_batch.submit(announce(vec![], vec![id(1)]), t0)[0].is_some());
        // Clamped max_batch = 1 flushes immediately on the first buffered retraction.
        assert_eq!(
            zero_batch.submit(
                announce(vec![], vec![id(2)]),
                t0 + Duration::from_millis(10)
            ),
            [Some(announce(vec![], vec![id(2)])), None]
        );
        assert_eq!(zero_batch.next_deadline(), None);
    }
}
