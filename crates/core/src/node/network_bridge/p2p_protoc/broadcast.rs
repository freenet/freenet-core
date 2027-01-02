//! Outbound broadcast, interest-propagation, and state-sync helpers for
//! [`P2pConnManager`].
//!
//! Behavior-preserving extraction from `p2p_protoc.rs`.

use super::*;

impl P2pConnManager {
    /// Broadcast a message to a list of peers off the event loop.
    ///
    /// In production, the sends are spawned via `tokio::spawn` to prevent
    /// self-deadlock: the bridge channel is drained by the event loop, so
    /// inline fan-out of >capacity sends would block forever.
    /// In simulation tests, sends run inline for determinism.
    pub(super) async fn broadcast_to_peers(
        bridge: &P2pBridge,
        peers: Vec<SocketAddr>,
        msg: crate::message::NetMessage,
    ) {
        let bridge = bridge.clone();

        let send_all = async move {
            for peer_addr in peers {
                // channel-safety: ok — in production this future is detached via
                // `tokio::spawn(send_all)` below, so the blocking bridge.send cannot
                // stall the event loop; it is only awaited inline under
                // `simulation_tests` (single-threaded deterministic ordering).
                if let Err(e) = bridge.send(peer_addr, msg.clone()).await {
                    tracing::warn!(
                        peer_addr = %peer_addr,
                        error = %e,
                        "Failed to send broadcast message to peer"
                    );
                }
            }
        };

        #[cfg(not(feature = "simulation_tests"))]
        tokio::spawn(send_all);

        #[cfg(feature = "simulation_tests")]
        send_all.await;
    }

    /// Broadcast a hosting update message to all connected peers.
    pub(super) async fn handle_hosting_broadcast(
        &mut self,
        message: crate::message::NeighborHostingMessage,
    ) {
        self.handle_hosting_broadcast_batch([Some(message), None])
            .await;
    }

    /// Broadcast up to two hosting update messages to all connected peers in
    /// causal order (within a single spawned task in production so a flushed
    /// pending announce always precedes a subsequent non-coalesceable message).
    pub(super) async fn handle_hosting_broadcast_batch(
        &mut self,
        messages: [Option<crate::message::NeighborHostingMessage>; 2],
    ) {
        let net_msgs: Vec<crate::message::NetMessage> = messages
            .into_iter()
            .flatten()
            .map(|message| {
                tracing::debug!(
                    message = ?message,
                    peer_count = self.connections.len(),
                    phase = "broadcast",
                    "Broadcasting hosting update to connected peers"
                );
                crate::message::NetMessage::V1(crate::message::NetMessageV1::NeighborHosting {
                    message,
                })
            })
            .collect();
        if net_msgs.is_empty() || self.connections.is_empty() {
            return;
        }
        let peers: Vec<SocketAddr> = self.connections.keys().copied().collect();
        let bridge = self.bridge.clone();
        let send_all = async move {
            for msg in net_msgs {
                for &peer_addr in &peers {
                    // channel-safety: ok -- in production this future is detached via
                    // `tokio::spawn(send_all)` below, so the blocking bridge.send cannot
                    // stall the event loop; it is only awaited inline under
                    // `simulation_tests` (single-threaded deterministic ordering).
                    if let Err(e) = bridge.send(peer_addr, msg.clone()).await {
                        tracing::warn!(
                            peer_addr = %peer_addr,
                            error = %e,
                            "Failed to send broadcast message to peer"
                        );
                    }
                }
            }
        };

        #[cfg(not(feature = "simulation_tests"))]
        tokio::spawn(send_all);

        #[cfg(feature = "simulation_tests")]
        send_all.await;
    }

    /// Broadcast ChangeInterests message to all connected peers.
    pub(super) async fn handle_broadcast_change_interests(
        &mut self,
        added: Vec<u32>,
        removed: Vec<u32>,
    ) {
        tracing::debug!(
            added_count = added.len(),
            removed_count = removed.len(),
            peer_count = self.connections.len(),
            "Broadcasting ChangeInterests to connected peers"
        );

        let msg = crate::message::NetMessage::V1(crate::message::NetMessageV1::InterestSync {
            message: crate::message::InterestMessage::ChangeInterests { added, removed },
        });
        let peers: Vec<SocketAddr> = self.connections.keys().copied().collect();
        Self::broadcast_to_peers(&self.bridge, peers, msg).await;
    }

    /// Send an interest message to a specific peer.
    pub(super) async fn handle_send_interest_message(
        &mut self,
        target: SocketAddr,
        message: crate::message::InterestMessage,
    ) {
        tracing::debug!(
            target = %target,
            "Sending interest message to peer"
        );

        let msg =
            crate::message::NetMessage::V1(crate::message::NetMessageV1::InterestSync { message });

        // Direct non-blocking dispatch on `self.connections`: this handler runs
        // inline on the event loop, so looping back through `ev_listener_tx`
        // (which is drained at P5 below P1 Notification) caused bridge-full
        // drops under burst load. Disconnected peers are skipped at debug level
        // without warning or auto-dialing.
        match self.try_send_to_connected_peer(target, msg).await {
            DirectSendOutcome::Sent | DirectSendOutcome::NotConnected => {}
            outcome @ (DirectSendOutcome::ChannelFull | DirectSendOutcome::ChannelClosed) => {
                tracing::warn!(
                    peer_addr = %target,
                    ?outcome,
                    "Failed to send interest message to peer (will re-sync periodically)"
                );
            }
        }
    }

    /// Send an arbitrary `NetMessage` to a target peer without registering
    /// a `pending_op_results` callback for the message's transaction.
    ///
    /// Mirrors `handle_send_interest_message` but accepts a
    /// fully-formed `NetMessage`. Used by the CONNECT joiner to
    /// emit `ConnectFailed` upstream without disturbing its own
    /// multi-reply receiver slot.
    pub(super) async fn handle_send_net_message(
        &mut self,
        target: SocketAddr,
        msg: crate::message::NetMessage,
    ) {
        tracing::debug!(
            target = %target,
            tx = %msg.id(),
            "Sending net message to peer"
        );

        // Direct non-blocking dispatch on `self.connections`: this handler runs
        // inline on the event loop, so looping back through `ev_listener_tx`
        // caused bridge-full drops of Plumtree OfferState/BroadcastPrune/
        // OfferResponse and NeighborHosting messages. Disconnected peers are
        // skipped at debug level without warning or auto-dialing; if a peer's
        // own outbound channel is full/closed, upstream ops still recover via
        // OPERATION_TTL / periodic re-sync.
        match self.try_send_to_connected_peer(target, msg).await {
            DirectSendOutcome::Sent | DirectSendOutcome::NotConnected => {}
            outcome @ (DirectSendOutcome::ChannelFull | DirectSendOutcome::ChannelClosed) => {
                tracing::warn!(
                    peer_addr = %target,
                    ?outcome,
                    "Failed to send net message to peer (upstream op falls back to TTL)"
                );
            }
        }
    }

    /// Broadcast ReadyState to all connected ring peers.
    pub(super) async fn handle_broadcast_ready_state(&mut self, ready: bool) {
        let msg =
            crate::message::NetMessage::V1(crate::message::NetMessageV1::ReadyState { ready });

        tracing::info!(
            ready,
            peer_count = self.connections.len(),
            "Broadcasting ReadyState to connected peers"
        );

        let peers: Vec<SocketAddr> = self.connections.keys().copied().collect();
        Self::broadcast_to_peers(&self.bridge, peers, msg).await;
    }

    /// Maximum retry attempts when a broadcast finds no targets.
    const MAX_BROADCAST_RETRIES: u8 = 3;

    /// Base delay between broadcast retries (scaled by attempt number for linear backoff).
    const BROADCAST_RETRY_BASE_DELAY: Duration = Duration::from_secs(1);

    /// Maximum entries in the no-target streak tracker and `broadcast_retries`.
    /// Prevents unbounded growth from network-influenced contract keys.
    const MAX_BROADCAST_STREAK_ENTRIES: usize = 256;

    /// TTL after which a stale `broadcast_retries` entry (e.g. from a failed
    /// detached retry notification) is expired and reclaimed. Well past the
    /// 1s + 2s + 3s = 6s retry sequence.
    const BROADCAST_RETRY_TTL: Duration = Duration::from_secs(60);

    /// Sweep expired entries from `broadcast_retries`.
    pub(super) fn sweep_expired_broadcast_retries(&mut self, now: Instant) {
        Self::sweep_expired_broadcast_retries_map(&mut self.broadcast_retries, now);
    }

    fn sweep_expired_broadcast_retries_map(
        retries: &mut HashMap<freenet_stdlib::prelude::ContractKey, (u8, Instant)>,
        now: Instant,
    ) {
        retries.retain(|_, (_, last_retry_at)| {
            now.saturating_duration_since(*last_retry_at) < Self::BROADCAST_RETRY_TTL
        });
    }

    /// Enforce `MAX_BROADCAST_STREAK_ENTRIES` on `broadcast_retries` before
    /// inserting a new key: sweep expired entries first, then deterministically
    /// evict the oldest timestamp (tie-broken by contract ID bytes).
    fn bound_broadcast_retries_map(
        retries: &mut HashMap<freenet_stdlib::prelude::ContractKey, (u8, Instant)>,
        incoming: &freenet_stdlib::prelude::ContractKey,
        now: Instant,
    ) {
        static BROADCAST_RETRY_EVICTIONS: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(0);
        if retries.contains_key(incoming) || retries.len() < Self::MAX_BROADCAST_STREAK_ENTRIES {
            return;
        }
        Self::sweep_expired_broadcast_retries_map(retries, now);
        if retries.len() >= Self::MAX_BROADCAST_STREAK_ENTRIES {
            if let Some(evict_key) = retries
                .iter()
                .min_by(|(ka, (_, ta)), (kb, (_, tb))| {
                    ta.cmp(tb)
                        .then_with(|| ka.id().as_bytes().cmp(kb.id().as_bytes()))
                })
                .map(|(k, _)| *k)
            {
                retries.remove(&evict_key);
                let total = BROADCAST_RETRY_EVICTIONS
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    + 1;
                if total == 1 || total.is_power_of_two() {
                    tracing::info!(
                        evictions_at_cap = total,
                        cap = Self::MAX_BROADCAST_STREAK_ENTRIES,
                        "broadcast_retries hit contract cap; evicted oldest entry"
                    );
                }
            }
        }
    }

    /// Returns `true` when an `is_retry` event arrives for a contract that was
    /// already evicted under cap saturation or whose retry entry has expired
    /// past `BROADCAST_RETRY_TTL`. Treating it as exhausted prevents an infinite
    /// ~1 Hz retry loop under `>= MAX_BROADCAST_STREAK_ENTRIES + 1` saturation.
    fn should_abort_stale_or_evicted_retry(
        retries: &HashMap<freenet_stdlib::prelude::ContractKey, (u8, Instant)>,
        key: &freenet_stdlib::prelude::ContractKey,
        is_retry: bool,
        now: Instant,
    ) -> bool {
        if !is_retry {
            return false;
        }
        retries
            .get(key)
            .is_none_or(|(_, ts)| now.saturating_duration_since(*ts) >= Self::BROADCAST_RETRY_TTL)
    }

    /// Advance a per-contract retry counter if it has not reached
    /// `MAX_BROADCAST_RETRIES`, resetting stale counters older than
    /// `BROADCAST_RETRY_TTL`. Returns `Some(attempt)` to schedule, or `None`
    /// when retries are exhausted.
    fn advance_broadcast_retry_entry(
        retry_count: &mut u8,
        last_retry_at: &mut Instant,
        now: Instant,
    ) -> Option<u8> {
        if now.saturating_duration_since(*last_retry_at) >= Self::BROADCAST_RETRY_TTL {
            *retry_count = 0;
        }
        *last_retry_at = now;
        if *retry_count < Self::MAX_BROADCAST_RETRIES {
            *retry_count += 1;
            Some(*retry_count)
        } else {
            None
        }
    }

    /// Notify interested network peers about a state change.
    ///
    /// Echo-back is prevented by summary comparison: we skip peers whose cached
    /// summary matches ours (they already have our state).
    ///
    /// When no targets are found (race between contract updates and subscription
    /// establishment), the broadcast is retried with linear backoff up to
    /// [`Self::MAX_BROADCAST_RETRIES`] times.
    pub(super) async fn handle_broadcast_state_change(
        &mut self,
        op_manager: &Arc<OpManager>,
        key: freenet_stdlib::prelude::ContractKey,
        new_state: freenet_stdlib::prelude::WrappedState,
        // `false` for a fresh executor-emitted broadcast, `true` for a
        // no-target retry re-emission this handler scheduled. Used only to
        // count fresh logical broadcasts once for the #4281 summary.
        is_retry: bool,
        // `true` when this is a deferred re-emission of a stashed fresh-contract
        // broadcast (issue #4359). Suppresses re-recording a `no_targets`
        // propagation-summary event on give-up (the originating PUT already
        // counted one when it first gave up) so a flush per interested peer
        // does not inflate the #4281 stats.
        is_reemit: bool,
        // Pre-captured `#5147` coverage provenance from `BroadcastCoalescer`
        // (or `None` for direct callers, which take from `broadcast_coverage`).
        origin_override: Option<crate::ring::broadcast_coverage::BroadcastOrigin>,
    ) {
        tracing::debug!(
            contract = %key,
            state_size = new_state.size(),
            "BroadcastStateChange event received"
        );

        // Phase 7 egress self-block (#4300). A locally-applied UPDATE
        // (e.g. delegate-driven) drives this fan-out to subscribers who
        // don't know about our ban. If we have banned the contract, skip
        // the fan-out entirely — and the no-target retry re-emission with
        // it — rather than push state for a contract we have decided is
        // harmful. There is no client to notify here (this is the
        // fire-and-forget broadcast path), so we skip with a debug log
        // instead of returning a typed error. Complements the
        // client-originated UPDATE gate in `start_client_update` and the
        // receive-side `UpdateMsg::*` drop in node.rs (PR #4299).
        if op_manager.ring.contract_ban_list.is_banned(key.id()) {
            tracing::debug!(
                contract = %key,
                phase = "broadcast_state_change_banned_skip",
                "skipping state-change broadcast for banned contract"
            );
            // Drop any in-flight retry/streak bookkeeping for this
            // contract: if it was banned mid-retry-cycle, a previously
            // scheduled re-emission would otherwise leave a stale entry
            // here that nothing clears until the contract is unbanned and
            // broadcast again. Mirrors the cleanup the targets-found and
            // retries-exhausted paths perform.
            self.broadcast_retries.remove(&key);
            self.broadcast_no_target_streak.remove(&key);
            return;
        }

        let self_addr = op_manager.ring.connection_manager.get_own_addr();
        let Some(self_addr) = self_addr else {
            tracing::warn!(
                contract = %key,
                "Cannot broadcast state change - no own address"
            );
            return;
        };

        // #5147. Take the provenance of the apply that caused this fan-out:
        // who delivered it to us, and who they say they already delivered it
        // to. `BroadcastStateChange` carries none of that — the executor emits
        // it on any committed write and has no idea whether the write came from
        // a local client or an inbound broadcast — so it is parked on
        // `broadcast_coverage` by whoever started the write (`update_contract`,
        // or `register_local_write` for the rest) and collected here. Absent
        // or expired yields `BroadcastOrigin::local()`, which suppresses
        // nothing and is exactly today's behaviour.
        //
        // Taken ONCE and reused by the stash recheck below: taking it again
        // there would find it already consumed and silently drop the
        // suppression on the re-emitted path.
        let origin =
            origin_override.unwrap_or_else(|| op_manager.broadcast_coverage.take(key.id()));

        let target_result = op_manager.get_broadcast_targets_update(&key, &origin);
        tracing::debug!(
            contract = %key,
            target_count = target_result.targets.len(),
            skipped_covered = target_result.skipped_covered,
            skipped_sender = target_result.skipped_sender,
            covered_named = origin.covered_len(),
            self_addr = %self_addr,
            "BroadcastStateChange: found targets"
        );

        // #5147: an empty target set is not always a failure any more.
        //
        // The branch below exists for the case where a state change has NOBODY
        // to propagate to — a race between an update and subscription
        // establishment — and it responds by retrying three times with backoff
        // and then stashing the state for a later interest flush. That is
        // exactly wrong when the set is empty because every eligible peer was
        // already served: in the clique regime this design targets, a relayer's
        // co-hosts are frequently ALL on the originator's list, so the correct
        // fan-out is the empty one and it is COMPLETE.
        //
        // Without this the mechanism defeats itself, and does so invisibly.
        // Each retry re-resolves targets, by which time the coverage entry has
        // been consumed (it is taken once, by design), so the retry sees no
        // claim, suppresses nothing, and re-broadcasts to the whole co-host set
        // one backoff later — the suppressed traffic comes back, delayed, with
        // staler summaries than if it had been sent immediately.
        //
        // Two conditions beyond "empty and something was skipped", both from
        // review:
        //
        // * `proximity_resolve_failed == 0`. A co-host whose `get_peer_by_pub_key`
        //   lookup FAILED was not served — it is gone. Counting a fan-out as
        //   complete when the only reason it is empty is that we could not
        //   resolve anyone would swallow a genuine unreachability and skip the
        //   retry that heals it.
        // * The stash is only dropped when we actually sent something. See the
        //   drop site below.
        let fully_covered = target_result.targets.is_empty()
            && target_result.proximity_resolve_failed == 0
            && (target_result.skipped_covered > 0 || target_result.skipped_sender > 0);
        if fully_covered {
            tracing::debug!(
                contract = %key,
                skipped_covered = target_result.skipped_covered,
                skipped_sender = target_result.skipped_sender,
                phase = "broadcast_fully_covered",
                "BroadcastStateChange: every eligible peer already has this \
                 update; fan-out complete with nothing to send"
            );
            // The retry cycle is correctly cancelled: retrying is actively
            // harmful here, because the coverage claim is taken once and a
            // retry would re-resolve without it and re-broadcast the whole
            // co-host set (the regression this branch exists to fix).
            self.broadcast_retries.remove(&key);
            self.broadcast_no_target_streak.remove(&key);

            // The #4359 stash is a DIFFERENT matter, and the targets-found
            // path's justification for dropping it — "this fan-out is reaching
            // targets now, so a previously-abandoned state is superseded" —
            // does not transfer to a branch that reached nobody. Discarding it
            // here destroyed an earlier give-up's stash with no replacement, so
            // a peer that subscribes later lost its only non-heartbeat path to
            // that contract.
            //
            // Refresh rather than either extreme. Leaving the old stash intact
            // would keep STALE state queued for re-emission (this apply's state
            // is newer). Stashing unconditionally would add a stash write to
            // every fully-covered fan-out — the COMMON outcome in the clique
            // regime this design targets — and re-emit on every new subscriber.
            // So: only if something was already stashed (meaning an earlier
            // broadcast genuinely gave up on this contract) do we refresh its
            // stash (the store holds only the id and time; the flush reads the
            // CURRENT state).
            if op_manager.pending_broadcasts.take(key.id()) {
                op_manager.pending_broadcasts.stash(*key.id());
                tracing::debug!(
                    contract = %key,
                    phase = "fully_covered_stash_refresh",
                    "fan-out fully covered; refreshed the deferred broadcast with \
                     current state rather than discarding it (#4359 + #5147)"
                );
            }
            // Recorded through a DEDICATED entry point, not `record_broadcast`
            // with a zero target count: that would land in the `no_targets`
            // bucket, which is the operator-facing propagation-FAILURE counter.
            // A fully-covered fan-out is a success, and in the clique regime
            // this design targets it is the EXPECTED outcome — so counting it
            // as a failure would report one in direct proportion to how well
            // the feature works. The #4281 summary still sees one broadcast per
            // apply. Pinned by `a_fully_covered_fanout_is_not_counted_as_a_propagation_failure`.
            op_manager
                .update_propagation_stats
                .record_fully_covered_broadcast(*key.id(), target_result.interest_resolve_failed);
            return;
        }

        if target_result.targets.is_empty() {
            // Record the NO_TARGETS outcome once per *fresh* no-target broadcast
            // for the #4281 summary, but NOT for retry re-emissions. Gating on
            // `is_retry` (carried on the event) rather than the per-contract
            // `broadcast_retries` counter is what makes the count accurate:
            // retries and fresh broadcasts share that counter, so a fresh
            // broadcast arriving mid-retry-cycle would otherwise be absorbed
            // and uncounted (Codex P2). With the explicit flag, every fresh
            // no-target broadcast is counted exactly once and retries never
            // double-count. If a later retry heals (finds targets), the
            // targets-found path below additionally records that success — both
            // the initial miss and the eventual propagation are surfaced.
            //
            // `is_reemit` (issue #4359) is also excluded: a deferred re-emission
            // of a stashed fresh-contract broadcast that STILL finds no targets
            // must not re-record a `no_targets` event — the originating PUT
            // already counted one when it first gave up, and counting again per
            // interested-peer flush would inflate the #4281 no_targets/targets_avg
            // stats.
            if !is_retry && !is_reemit {
                op_manager.update_propagation_stats.record_broadcast(
                    *key.id(),
                    0,
                    target_result.interest_resolve_failed,
                );
            }

            let now = Instant::now();
            // If this is a retry for a contract that was already evicted under
            // cap saturation or expired past BROADCAST_RETRY_TTL, treat retries
            // as exhausted instead of re-inserting at attempt 1 (which would
            // loop indefinitely at ~1 Hz when >= 257 contracts saturate the map).
            let next_attempt = if Self::should_abort_stale_or_evicted_retry(
                &self.broadcast_retries,
                &key,
                is_retry,
                now,
            ) {
                None
            } else {
                Self::bound_broadcast_retries_map(&mut self.broadcast_retries, &key, now);
                let (retry_count, last_retry_at) =
                    self.broadcast_retries.entry(key).or_insert((0, now));
                Self::advance_broadcast_retry_entry(retry_count, last_retry_at, now)
            };
            if let Some(attempt) = next_attempt {
                tracing::info!(
                    contract = %key,
                    self_addr = %self_addr,
                    attempt,
                    max_retries = Self::MAX_BROADCAST_RETRIES,
                    "BROADCAST_NO_TARGETS: scheduling retry - subscriptions may still be in-flight"
                );
                // Schedule a delayed re-emission of BroadcastStateChange.
                // DELIBERATELY blocking — this whole block runs inside a
                // `tokio::spawn`, so the blocking await cannot wedge the
                // event loop, only its own detached task. Switching to
                // `try_notify_node_event` here would silently drop the
                // retry in the exact recovery path the executor-side
                // try_notify sites depend on for healing.
                //
                // Spawn-task accumulation is bounded per-contract by
                // `MAX_BROADCAST_RETRIES = 3` and
                // `BROADCAST_RETRY_BASE_DELAY = 1s`. Worst-case under
                // simultaneous wedges is
                // `MAX_BROADCAST_RETRIES × concurrent_contracts_in_flight`
                // spawn tasks blocked up to 30 s each on the same
                // saturated channel — bounded by the small per-tick
                // contract-touch count, so soft memory pressure only.
                // (Per PR #4231 re-review.)
                let op_mgr = op_manager.clone();
                let delay = Self::BROADCAST_RETRY_BASE_DELAY * u32::from(attempt);
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    if let Err(e) = op_mgr
                        .notify_node_event(crate::message::NodeEvent::BroadcastStateChange {
                            key,
                            new_state,
                            is_retry: true,
                            is_reemit: false,
                        })
                        .await
                    {
                        tracing::warn!(
                            contract = %key,
                            error = %e,
                            "Failed to re-emit BroadcastStateChange for retry"
                        );
                    }
                });
            } else {
                // Retries exhausted. Track consecutive no-target cycles to
                // suppress repetitive WARN logging after the first occurrence.
                self.broadcast_retries.remove(&key);

                // Issue #4359: a fresh contract id loses the race between this
                // broadcast give-up (~6 s) and the much slower interest/
                // subscription resolve for a never-before-seen key. Instead of
                // permanently abandoning the state — which silently leaves it
                // locally-hosted only while every other node GETs NotFound —
                // stash it. When the first interested peer/subscriber for this
                // contract appears later, the interest path drains the stash
                // and re-emits a single BroadcastStateChange, which then finds
                // the freshly-registered target and propagates. The store is
                // bounded by size and TTL so a churn of fresh ids that never
                // gain a subscriber cannot pin memory.
                op_manager.pending_broadcasts.stash(*key.id());

                // Lost-wakeup guard (#4359 re-review): stash() runs here on the
                // event-loop task while the interest-resolve flush runs on the
                // subscribe/op driver task — they are concurrent with no
                // happens-before. An interested peer could have registered (and
                // already flushed → found nothing to take) in the window between
                // `get_broadcast_targets_update` above and this stash. That would
                // leave the state stashed with the only interested peer already
                // past its flush, draining nothing until the NEXT subscriber or
                // the TTL. Re-resolve targets now that the stash is in place: if a
                // target has appeared, take the stash back and re-emit
                // immediately rather than waiting on a future flush.
                // Probe with a LOCAL origin, not the claim this fan-out already
                // consumed. Two reasons, and the second is the one that bites:
                //
                //  * this is a "did a target appear while we were giving up"
                //    question, not a fan-out decision, so the unfiltered set is
                //    the right one to ask about — and it is the safe direction
                //    for the #4359 recovery, since finding a target re-emits
                //    rather than abandoning state;
                //  * re-passing `origin` re-runs the suppression filters over
                //    the same offered legs, so `record_broadcast_target_suppressed`
                //    and `record_broadcast_sender_skipped` fire twice for one
                //    fan-out while `sends` counts once. That inflates only the
                //    treatment arm (both counters are 0 in control), which
                //    would put a one-sided bias into the very leg-accounting
                //    comparison that exists to detect arm asymmetry.
                let recheck = op_manager.get_broadcast_targets_update(
                    &key,
                    &crate::ring::broadcast_coverage::BroadcastOrigin::local(),
                );
                if !recheck.targets.is_empty() && op_manager.pending_broadcasts.take(key.id()) {
                    tracing::debug!(
                        contract = %key,
                        target_count = recheck.targets.len(),
                        phase = "pending_broadcast_stash_recheck",
                        "A target appeared while giving up; re-emitting the deferred \
                         fresh-contract broadcast immediately instead of leaving it \
                         stashed for a future flush (#4359)"
                    );
                    if let Err(e) = op_manager.try_notify_node_event(
                        crate::message::NodeEvent::BroadcastStateChange {
                            key,
                            new_state: new_state.clone(),
                            is_retry: false,
                            is_reemit: true,
                        },
                    ) {
                        // Channel full/closed: re-stash so the next interest
                        // flush still recovers it. Losing it would re-open the
                        // locally-hosted-only failure this fix closes.
                        op_manager.pending_broadcasts.stash(*key.id());
                        tracing::debug!(
                            contract = %key,
                            error = %e,
                            "pending_broadcast_stash_recheck: immediate re-emit dropped; \
                             re-stashed for the next interest signal"
                        );
                    }
                }

                // Evict oldest entry if at capacity to prevent unbounded growth.
                if !self.broadcast_no_target_streak.contains_key(&key)
                    && self.broadcast_no_target_streak.len() >= Self::MAX_BROADCAST_STREAK_ENTRIES
                {
                    if let Some(evict_key) = self.broadcast_no_target_streak.keys().next().cloned()
                    {
                        self.broadcast_no_target_streak.remove(&evict_key);
                    }
                }
                let streak = self.broadcast_no_target_streak.entry(key).or_insert(0);
                *streak = streak.saturating_add(1);
                let current_streak = *streak;

                if current_streak <= 1 {
                    tracing::warn!(
                        contract = %key,
                        self_addr = %self_addr,
                        "BROADCAST_NO_TARGETS: no targets found after {} retries, giving up",
                        Self::MAX_BROADCAST_RETRIES
                    );
                } else {
                    tracing::debug!(
                        contract = %key,
                        self_addr = %self_addr,
                        consecutive_misses = current_streak,
                        "BROADCAST_NO_TARGETS: still no targets (suppressing repeated warns)"
                    );
                }

                // Emit delivery summary for diagnostics (only on first miss per streak)
                if current_streak <= 1 {
                    let update_tx =
                        crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
                    if let Some(log) = NetEventLog::broadcast_delivery_summary(
                        &update_tx,
                        &op_manager.ring,
                        key,
                        &target_result,
                        0,
                        0,
                        0,
                    ) {
                        self.bridge
                            .log_register
                            .register_events(Either::Left(log))
                            .await;
                    }
                }
                // The NO_TARGETS outcome was already recorded for the #4281
                // summary at the start of this retry cycle (retry_count == 0
                // above); retry exhaustion does not record again, so a stuck
                // contract counts as one no_targets per fresh broadcast, not
                // once per retry.
            }
            return;
        }

        // Targets found - clear any pending retry and streak state for this contract
        self.broadcast_retries.remove(&key);
        self.broadcast_no_target_streak.remove(&key);
        // Also drop any deferred re-broadcast stash (#4359): this fan-out is
        // reaching targets now, so a previously-abandoned state for this
        // contract is superseded and must not be re-emitted later as stale.
        let _ = op_manager.pending_broadcasts.take(key.id());

        // Record a successful fan-out for the #4281 propagation summary. Fires
        // whether targets were found on the initial attempt or on a healing
        // retry, so a recovered in-flight-subscription race is surfaced as a
        // propagated update (with its real target count). A fresh broadcast
        // that found targets on the first try has no `broadcast_retries` entry,
        // so it is recorded exactly once here.
        op_manager.update_propagation_stats.record_broadcast(
            *key.id(),
            target_result.targets.len(),
            target_result.interest_resolve_failed,
        );

        // Cost telemetry (cost-aware eviction, #4861): attribute the message
        // COUNT — one per fan-out target — to the contract at this dispatch
        // point, where the resolved target count is known (shared by the
        // production broadcast-queue and simulation inline branches below).
        // The count axis is the load-bearing storm signal: the #4861 profile
        // (121-byte payload × ~58 targets at storm frequency) reads as a
        // negligible byte rate while its per-message syscall/encryption/queue
        // overhead dominates the node's real broadcast capacity. ONE report
        // per dispatch (not per target) keeps this axis flood-free.
        //
        // The fan-out BYTES are NOT charged here: this pre-dispatch point
        // predates per-peer delta selection, so charging `payload × targets`
        // would over-attribute a large-state contract that actually sends
        // tiny deltas (the #4903 review P1 phantom-MB/s). The actual payload
        // bytes are charged per-send in `broadcast_to_single_peer` once the
        // delta/full-state choice is made. Deadlock-safe:
        // `report_contract_resource_usage` takes a brief sync lock, no
        // channels (see its rustdoc).
        // Plumtree `(eager_peers, lazy_peers)` partition: push eagerly to eager
        // targets (and all pre-floor peers) and schedule delayed `OfferState`
        // (`IHAVE`) announcements for lazy co-hosts. Runs above the production
        // vs simulation split so both builds share the same tree semantics.
        let now = op_manager.ring.time_source.now();
        let (mut eager_targets, lazy_targets) = op_manager.broadcast_tree.partition_targets(
            key.id(),
            &target_result.targets,
            &op_manager.ring.connection_manager,
            now,
        );
        if !lazy_targets.is_empty() {
            let total_size = new_state.as_ref().len() as u64;
            let write_gen = op_manager.broadcast_tree.alloc_write_gen();
            let scheduled_lazy_count = if new_state.as_ref().len()
                <= crate::operations::update::stream_offer::ASYNC_HASH_OFFLOAD_THRESHOLD
            {
                let state_hash =
                    crate::operations::update::stream_offer::state_blake3_hash(new_state.as_ref());
                let outcome = op_manager.broadcast_tree.schedule_lazy_offers(
                    key,
                    state_hash,
                    total_size,
                    write_gen,
                    &lazy_targets,
                    now,
                );
                eager_targets.extend(outcome.overflow);
                outcome.scheduled
            } else {
                #[cfg(feature = "simulation_tests")]
                {
                    let state_hash = crate::operations::update::stream_offer::state_blake3_hash(
                        new_state.as_ref(),
                    );
                    let outcome = op_manager.broadcast_tree.schedule_lazy_offers(
                        key,
                        state_hash,
                        total_size,
                        write_gen,
                        &lazy_targets,
                        now,
                    );
                    eager_targets.extend(outcome.overflow);
                    outcome.scheduled
                }
                #[cfg(not(feature = "simulation_tests"))]
                {
                    if op_manager
                        .broadcast_tree
                        .can_schedule_lazy_offers(key.id(), &lazy_targets)
                        && let Some(hash_permit) =
                            op_manager.broadcast_tree.try_acquire_hash_permit()
                    {
                        let op_mgr = op_manager.clone();
                        let state_for_hash = new_state.clone();
                        drop(crate::config::GlobalExecutor::spawn(async move {
                            let _permit = hash_permit;
                            let hash_opt =
                                crate::operations::update::stream_offer::hash_wrapped_state_async(
                                    state_for_hash.clone(),
                                )
                                .await;
                            let now = op_mgr.ring.time_source.now();
                            let fallback_targets = match hash_opt {
                                Some(state_hash) => {
                                    let outcome = op_mgr.broadcast_tree.schedule_lazy_offers(
                                        key,
                                        state_hash,
                                        total_size,
                                        write_gen,
                                        &lazy_targets,
                                        now,
                                    );
                                    for _ in 0..outcome.scheduled {
                                        crate::operations::update::propagation_stats::record_propagation_event(
                                            &op_mgr,
                                            key.id(),
                                            crate::operations::update::propagation_stats::PropagationEvent::SkipLazyOffered,
                                        );
                                    }
                                    // Only an async hash can finish after a
                                    // newer write, so only this caller counts
                                    // superseded offers.
                                    for _ in 0..outcome.superseded {
                                        crate::operations::update::propagation_stats::record_propagation_event(
                                            &op_mgr,
                                            key.id(),
                                            crate::operations::update::propagation_stats::PropagationEvent::SkipSuperseded,
                                        );
                                    }
                                    outcome.overflow
                                }
                                None => lazy_targets,
                            };
                            // Fail open for any targets that hit scheduler cap
                            // or failed hashing: promote to eager and emit
                            // targeted SyncStateToPeer (re-checking ban and
                            // peer identity) so updates are never dropped.
                            if !fallback_targets.is_empty()
                                && !op_mgr.ring.contract_ban_list.is_banned(key.id())
                            {
                                for target in fallback_targets {
                                    op_mgr.broadcast_tree.promote_to_eager_with_heal(
                                        key.id(),
                                        target.pub_key(),
                                        now,
                                    );
                                    if let Some(addr) = target.socket_addr()
                                        && op_mgr
                                            .ring
                                            .connection_manager
                                            .get_peer_by_addr(addr)
                                            .is_some_and(|pkl| pkl.pub_key() == target.pub_key())
                                        && let Err(err) = op_mgr.try_notify_node_event(
                                            crate::message::NodeEvent::SyncStateToPeer {
                                                key,
                                                new_state: state_for_hash.clone(),
                                                target: addr,
                                            },
                                        )
                                    {
                                        tracing::debug!(
                                            contract = %key,
                                            peer = %addr,
                                            error = %err,
                                            "Plumtree async-hash fallback SyncStateToPeer dropped: event channel full or closed"
                                        );
                                    }
                                }
                            }
                        }));
                    } else {
                        // Fail-safe under scheduler/hash saturation: deliver
                        // eagerly through the normal BroadcastQueue path.
                        eager_targets.extend(lazy_targets);
                    }
                    0
                }
            };
            for _ in 0..scheduled_lazy_count {
                crate::operations::update::propagation_stats::record_propagation_event(
                    op_manager,
                    key.id(),
                    crate::operations::update::propagation_stats::PropagationEvent::SkipLazyOffered,
                );
            }
        }

        // #5147: the originator target list, computed ONCE for the whole eager
        // fan-out BEFORE `filter_converged_eager_targets` and shared by `Arc`
        // across its remaining legs. Lazy targets are excluded because they
        // only receive a delayed `OfferState`, not the payload itself. Eager
        // peers dropped below by `filter_converged_eager_targets` STAY in
        // `CoveredPeers` because they are already proven to hold `new_state`'s
        // summary: omitting them would cause remaining recipients to relay
        // `new_state` right back to those already-converged peers.
        let fanout: super::super::broadcast_queue::FanoutTargets = std::sync::Arc::new(
            eager_targets
                .iter()
                .map(|target| target.pub_key().clone())
                .collect(),
        );

        // Pre-enqueue convergence filter: drop eager targets already known to
        // hold `new_state`'s summary using only the shared summary cache and
        // `InterestManager`, avoiding wasted `BroadcastQueue` entries and
        // `GetSummaryQuery` trips through the serialized contract loop.
        if !eager_targets.is_empty() {
            let _ = Self::filter_converged_eager_targets(
                op_manager,
                &key,
                &new_state,
                &mut eager_targets,
                now,
            );
        }

        // Cost telemetry (cost-aware eviction, #4861): attribute eager fan-out
        // message COUNT here; lazy OfferState messages are attributed when
        // actually flushed by `broadcast_tree::flush_due_lazy_offers_once`.
        if !eager_targets.is_empty() {
            op_manager.ring.report_contract_resource_usage(
                *key.id(),
                crate::topology::meter::ResourceType::BroadcastMessagesSent,
                eager_targets.len() as f64,
            );
        }

        // In production, enqueue each eager target into the broadcast queue.
        // The queue worker handles delta computation and streaming with bounded
        // concurrency (default: 2 concurrent streams) to prevent uplink saturation.
        //
        // In simulation tests, call inline to preserve deterministic message
        // ordering — tokio::spawn in start_paused(true) changes broadcast
        // delivery order and breaks convergence.
        #[cfg(not(feature = "simulation_tests"))]
        {
            for target in &eager_targets {
                self.broadcast_queue
                    .enqueue(
                        op_manager,
                        key,
                        target.clone(),
                        new_state.clone(),
                        fanout.clone(),
                    )
                    .await;
            }
            // Emit broadcast emitted telemetry (issue #3622)
            //
            // Production path limitations:
            // - Transaction ID is synthetic (not from the original update operation).
            //   BroadcastQueue creates its own TX per target, so this ID cannot be
            //   correlated with downstream BroadcastReceived/BroadcastApplied events.
            // - `broadcasted_to` = number of targets enqueued, not actual delivery
            //   count. Actual sends are async via BroadcastQueue.
            // - `broadcast_to` is empty to avoid cloning up to 512 PeerKeyLocations
            //   purely for telemetry. The peer list can be reconstructed from
            //   BroadcastReceived events on the receiving end.
            if !eager_targets.is_empty() {
                let update_tx =
                    crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();
                let enqueued_count = eager_targets.len();
                if let Some(log) = NetEventLog::update_broadcast_emitted(
                    &update_tx,
                    &op_manager.ring,
                    key,
                    Vec::new(),
                    enqueued_count,
                    new_state,
                ) {
                    self.bridge
                        .log_register
                        .register_events(Either::Left(log))
                        .await;
                }
            }
        }
        #[cfg(feature = "simulation_tests")]
        {
            if !eager_targets.is_empty() {
                let mut eager_result = target_result;
                eager_result.targets = eager_targets;
                Self::broadcast_state_to_peers(
                    self.bridge.clone(),
                    op_manager,
                    key,
                    new_state,
                    eager_result,
                    fanout,
                )
                .await;
            }
        }
    }

    /// Pre-enqueue convergence filter for eager broadcast targets.
    ///
    /// Drops peers already known to be converged with `new_state` (byte-equal
    /// cached summary or cached empty-delta verdict) without touching the
    /// serialized contract loop.
    ///
    /// Scope and guards:
    /// - Skips immediately if `new_state.as_ref().len() > ASYNC_HASH_OFFLOAD_THRESHOLD`
    ///   so large states are never hashed synchronously on the network event loop.
    /// - Checks whether any non-forced target has a cached peer summary before
    ///   checking hosting status, locking `summary_cache`, or hashing `new_state`.
    /// - Checks `should_broadcast_contract(op_manager, key)` after the in-memory
    ///   summary-cache probe (so cold-cache mutations avoid a redb lookup) but
    ///   before any skip, so unhosted/non-broadcastable contracts never refresh
    ///   peer interest TTLs or emit convergence skip counters from a stale
    ///   summary-cache entry.
    /// - Hits only when `shared_summary_cache` already holds a summary matching
    ///   `state_hash(new_state)`, which the commit normally puts there. A miss
    ///   falls through to `BroadcastQueue` without invoking WASM.
    /// - `CoveredPeers` (`fanout`) is built BEFORE this filter runs so remaining
    ///   recipients know already-converged eager peers have `new_state` and do
    ///   not relay it back to them.
    /// - Conservative on every miss: if `verify_soon` holds a live forced mark
    ///   for `(key, peer)`, the peer stays in `eager_targets` so `take_forced`
    ///   runs in `broadcast_to_single_peer`.
    /// - Skips only while `new_state` is still the stored state
    ///   (`cached_summary_for_state` checks its hash). When a newer commit has
    ///   replaced it, that commit's best-effort event may have been dropped, and
    ///   the queued leg for this one reads and sends the newer state. A commit
    ///   that lands after this check and loses its event is left to
    ///   `InterestSync`.
    pub(super) fn filter_converged_eager_targets(
        op_manager: &Arc<OpManager>,
        key: &freenet_stdlib::prelude::ContractKey,
        new_state: &freenet_stdlib::prelude::WrappedState,
        eager_targets: &mut Vec<crate::ring::PeerKeyLocation>,
        now: tokio::time::Instant,
    ) -> usize {
        if new_state.as_ref().len()
            > crate::operations::update::stream_offer::ASYNC_HASH_OFFLOAD_THRESHOLD
        {
            return 0;
        }
        let has_candidate = eager_targets.iter().any(|target| {
            let peer_key = crate::ring::PeerKey::from(target.pub_key().clone());
            !op_manager.verify_soon.has_forced(key, &peer_key, now)
                && op_manager.interest_manager.has_peer_summary(key, &peer_key)
        });
        if !has_candidate {
            return 0;
        }
        // Probe the in-memory summary cache before the disk-backed hosting
        // gate so cold-cache mutations avoid a redb lookup on the event loop;
        // `should_broadcast_contract` still gates every skip and TTL refresh.
        let Some(our_summary) = op_manager.cached_summary_for_state(key, new_state) else {
            return 0;
        };
        if !super::super::broadcast_queue::should_broadcast_contract(op_manager, key) {
            return 0;
        }
        let mut skipped = 0usize;
        eager_targets.retain(|target| {
            let peer_key = crate::ring::PeerKey::from(target.pub_key().clone());
            // #6143 verify-soon escalation: a live forced mark must reach
            // `broadcast_to_single_peer` so `take_forced` consumes it and sends
            // full state regardless of cached summaries.
            if op_manager.verify_soon.has_forced(key, &peer_key, now) {
                return true;
            }
            if !op_manager.interest_manager.peer_known_converged_with_summary(
                key,
                &peer_key,
                our_summary.as_ref(),
            ) {
                return true;
            }
            crate::config::GlobalTestMetrics::record_fanout_summary_skip();
            crate::operations::update::propagation_stats::record_propagation_event(
                op_manager,
                key.id(),
                crate::operations::update::propagation_stats::PropagationEvent::SkipPreEnqueueConverged,
            );
            #[cfg(any(test, feature = "testing"))]
            crate::node::stale_peer_heal_observations::record_pre_enqueue_skip(key);
            // Refresh interest TTL just like `broadcast_to_single_peer` does
            // on a converged skip (#3046, #3093), so skipping an unchanged
            // peer never ages its interest entry past `INTEREST_TTL`.
            op_manager
                .interest_manager
                .refresh_peer_interest(key, &peer_key);
            skipped += 1;
            false
        });
        if skipped > 0 {
            tracing::trace!(
                contract = %key,
                skipped,
                remaining = eager_targets.len(),
                "Pre-enqueue broadcast filter skipped converged eager targets"
            );
        }
        skipped
    }

    /// Send state to a specific peer that reported a stale summary.
    ///
    /// Unlike `handle_broadcast_state_change` which fans out to ALL subscribers,
    /// this targets only the peer that needs catching up. Used by the interest
    /// sync summary-mismatch handler to avoid O(peers^2) broadcast storms.
    pub(super) async fn handle_sync_state_to_peer(
        &mut self,
        op_manager: &Arc<OpManager>,
        key: freenet_stdlib::prelude::ContractKey,
        new_state: freenet_stdlib::prelude::WrappedState,
        target_addr: std::net::SocketAddr,
    ) {
        // Counts the heal's leg as `heal_target` (#6143), on both the
        // production and the simulation path below.
        let Some(target) =
            super::super::broadcast_queue::resolve_heal_target(op_manager, &key, target_addr)
        else {
            tracing::debug!(
                contract = %key,
                peer = %target_addr,
                "SyncStateToPeer: peer not found in connection manager, skipping"
            );
            return;
        };

        tracing::debug!(
            contract = %key,
            peer = %target_addr,
            "SyncStateToPeer: sending state to stale peer"
        );

        // Cost telemetry (cost-aware eviction, #4861): a targeted stale-peer
        // heal burns the same broadcast capacity as one fan-out leg, so
        // attribute one message (count) to the contract. A contract whose
        // churning state drives constant resync heals (#4861's non-converging
        // junk contract) accrues its real cost here even when the
        // all-subscriber fan-out path is quiet. The heal's actual payload
        // bytes are charged per-send in `broadcast_to_single_peer` (the
        // #4903 review P1 fix), not full-state here.
        op_manager.ring.report_contract_resource_usage(
            *key.id(),
            crate::topology::meter::ResourceType::BroadcastMessagesSent,
            1.0,
        );

        #[cfg(not(feature = "simulation_tests"))]
        {
            // A targeted single-peer sync, not a mesh fan-out: there are no
            // sibling recipients to name, so the list is empty.
            self.broadcast_queue
                .enqueue(
                    op_manager,
                    key,
                    target,
                    new_state,
                    super::super::broadcast_queue::no_fanout(),
                )
                .await;
        }
        #[cfg(feature = "simulation_tests")]
        {
            // #5842: the same per-pair spacing as the fan-out. Production gets
            // it from the shared queue; here a heal that would land inside the
            // interval is handed to the held-legs timer instead.
            let peer_key = crate::ring::PeerKey::from(target.pub_key().clone());
            match op_manager.broadcast_spacing.try_begin(key.id(), &peer_key) {
                Ok(claim) => {
                    // Detached, as production's queue worker is: the send waits
                    // for its stream's completion (up to
                    // `stream_completion_timeout`), and that stream is handed to
                    // the event loop through the bridge, so awaiting it here, on
                    // the event loop, would hold both until the timeout. Unlike
                    // production's queue lanes, nothing limits how many heals run
                    // at once.
                    Self::spawn_leg(
                        self.bridge.clone(),
                        op_manager.clone(),
                        key,
                        new_state,
                        target,
                        claim,
                    );
                }
                Err(wait) => {
                    crate::config::GlobalTestMetrics::record_broadcast_leg_spaced();
                    let held = crate::operations::update::BroadcastTargetResult {
                        targets: vec![target],
                        proximity_found: 0,
                        proximity_resolve_failed: 0,
                        interest_found: 0,
                        interest_resolve_failed: 0,
                        skipped_self: 0,
                        skipped_sender: 0,
                        skipped_covered: 0,
                    };
                    GlobalExecutor::spawn(Self::broadcast_held_legs(
                        self.bridge.clone(),
                        op_manager.clone(),
                        key,
                        new_state,
                        held,
                        wait,
                        // One recipient, so nobody else to name, as above.
                        super::super::broadcast_queue::no_fanout(),
                    ));
                }
            }
        }
    }

    /// Send one full-state leg (a stale-peer heal, or a verify-soon forced leg,
    /// #6143) on its own task.
    ///
    /// Simulation only. Production sends every leg from the broadcast queue's
    /// tasks; a stream leg awaits its completion signal, which the node's event
    /// loop has to drive, so awaiting the send on the event loop would stall the
    /// node until `stream_completion_timeout`. The task holds the pair's
    /// spacing `claim` until the send ends, as an inline send would.
    #[cfg(feature = "simulation_tests")]
    fn spawn_leg(
        bridge: P2pBridge,
        op_manager: Arc<OpManager>,
        key: freenet_stdlib::prelude::ContractKey,
        new_state: freenet_stdlib::prelude::WrappedState,
        target: crate::ring::PeerKeyLocation,
        claim: super::super::broadcast_spacing::SendClaim,
    ) {
        // A sim-only, single-send task that ends when the stream does.
        drop(crate::config::GlobalExecutor::spawn(async move {
            let _claim = claim;
            super::super::broadcast_queue::broadcast_to_single_peer(
                &bridge,
                &op_manager,
                key,
                new_state,
                target,
                None,
                super::super::broadcast_queue::no_fanout(),
            )
            .await;
        }));
    }

    #[cfg(feature = "simulation_tests")]
    /// The timer half of the simulation fan-out's #5842 spacing: wait, then
    /// run the fan-out for the legs it held back.
    ///
    /// A plain `fn` returning a boxed `Send` future on purpose. Spawning
    /// `broadcast_state_to_peers` from inside itself would make its own future
    /// type part of its body, and the compiler cannot then prove it `Send`;
    /// this concrete boxed type breaks that cycle.
    fn broadcast_held_legs(
        bridge: P2pBridge,
        op_manager: Arc<OpManager>,
        key: freenet_stdlib::prelude::ContractKey,
        new_state: freenet_stdlib::prelude::WrappedState,
        held: crate::operations::update::BroadcastTargetResult,
        wait: Duration,
        fanout: super::super::broadcast_queue::FanoutTargets,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(async move {
            tokio::time::sleep(wait).await;
            Self::broadcast_state_to_peers(bridge, &op_manager, key, new_state, held, fanout).await;
        })
    }

    /// Send state change broadcasts to interested peers.
    ///
    /// Used only in simulation tests for inline (deterministic) broadcast ordering.
    /// In production, the `BroadcastQueue` handles per-target sends with bounded
    /// concurrency.
    ///
    /// `fanout` is the #5147 originator target list. The caller builds it before
    /// the pre-enqueue filter, so it also names converged peers that are not in
    /// `target_result`; do not rebuild it here from the remaining targets.
    #[cfg(feature = "simulation_tests")]
    async fn broadcast_state_to_peers(
        bridge: P2pBridge,
        op_manager: &Arc<OpManager>,
        key: freenet_stdlib::prelude::ContractKey,
        new_state: freenet_stdlib::prelude::WrappedState,
        target_result: crate::operations::update::BroadcastTargetResult,
        fanout: super::super::broadcast_queue::FanoutTargets,
    ) {
        // Each leg's outcome is counted like the production queue's (#6143),
        // so simulation builds report the same counts.
        use crate::operations::update::propagation_stats::{
            PropagationEvent, record_propagation_event,
        };
        let count = |ev| record_propagation_event(op_manager, key.id(), ev);

        // Skip the whole fan-out when we hold no local state for `key`: there is
        // nothing to broadcast, and the per-target `get_contract_summary` calls
        // below are the residual #4473 summarize storm on this path. Mirrors the
        // production `broadcast_to_single_peer` gate. See
        // `broadcast_queue::should_broadcast_contract`.
        if !super::super::broadcast_queue::should_broadcast_contract(op_manager, &key) {
            tracing::trace!(
                contract = %key,
                "Skipping broadcast fan-out - contract not hosted or in use"
            );
            // Production counts this per leg.
            for _ in &target_result.targets {
                count(PropagationEvent::SkipNotHosted);
            }
            return;
        }

        // Get our summary once for all targets
        let our_summary = op_manager
            .interest_manager
            .try_get_contract_summary(op_manager, &key)
            .await;
        // Mirrors production: no large full state because the handler is busy.
        let full_state_allowed_when_busy =
            crate::operations::update::stream_offer::full_state_allowed_when_handler_busy(
                super::super::broadcast_queue::leg_state_size(op_manager, &key, &new_state),
            );
        let summary_busy = matches!(
            our_summary,
            Err(crate::ring::interest::SummaryUnavailable::HandlerBusy)
        );
        let our_summary = our_summary.ok();

        let update_tx = crate::message::Transaction::new::<crate::operations::update::UpdateMsg>();

        tracing::debug!(
            tx = %update_tx,
            contract = %key,
            target_count = target_result.targets.len(),
            "Broadcasting state change to network peers"
        );

        let mut skipped_summary_match: usize = 0;
        let mut send_success: usize = 0;
        let mut send_failed: usize = 0;

        // The state+summary snapshot full-state legs send (#5842), read at most
        // once per fan-out and only if some leg needs it.
        let mut full_state_snapshot: Option<
            Result<
                (
                    freenet_stdlib::prelude::WrappedState,
                    freenet_stdlib::prelude::StateSummary<'static>,
                ),
                crate::ring::interest::SummaryUnavailable,
            >,
        > = None;
        // Targets this contract was broadcast to too recently (#5842), and the
        // longest any of them must still wait. Sent by a timer below.
        let mut held: Vec<crate::ring::PeerKeyLocation> = Vec::new();
        let mut held_for = Duration::ZERO;

        for target in &target_result.targets {
            let Some(peer_addr) = target.socket_addr() else {
                count(PropagationEvent::SkipNoAddress);
                continue;
            };

            let peer_key = PeerKey::from(target.pub_key().clone());

            // #5842: the same per-(contract, peer) spacing the production queue
            // applies in `drain_lane`. Sending inside it gets the second
            // broadcast dropped by the receiver's rate limiter.
            //
            // The claim is held across the awaits below (snapshot, delta, send)
            // and released at the end of this iteration, which stamps the pair:
            // a held-legs task or another fan-out cannot start a second send to
            // it meanwhile, and the interval runs from the end of this one. Like
            // production, a converged skip still counts as a send.
            let _claim = match op_manager.broadcast_spacing.try_begin(key.id(), &peer_key) {
                Ok(claim) => claim,
                Err(wait) => {
                    crate::config::GlobalTestMetrics::record_broadcast_leg_spaced();
                    held.push(target.clone());
                    held_for = held_for.max(wait);
                    continue;
                }
            };

            // #6143 verify-soon: a pair marked for a forced full-state stream
            // goes through the production single-peer path, which owns that
            // choice, so this simulation copy does not have to duplicate it.
            if op_manager
                .verify_soon
                .has_forced(&key, &peer_key, op_manager.ring.time_source.now())
            {
                Self::spawn_leg(
                    bridge.clone(),
                    op_manager.clone(),
                    key,
                    new_state.clone(),
                    target.clone(),
                    _claim,
                );
                continue;
            }

            if summary_busy && !full_state_allowed_when_busy {
                op_manager
                    .interest_manager
                    .refresh_peer_interest(&key, &peer_key);
                count(PropagationEvent::SkipHandlerBusy);
                continue;
            }

            // Get peer's cached summary
            let their_summary = op_manager
                .interest_manager
                .get_peer_summary(&key, &peer_key);

            // Semantic skip (#4894's fan-out counterpart): byte-equal
            // summaries skip as before; byte-differing summaries consult the
            // shared delta cache (and then `compute_delta`) so a
            // converged-but-nondeterministic-summary pair does not re-flood
            // full state. Mirrors production `broadcast_to_single_peer`.
            if let (Some(ours), Some(theirs)) = (&our_summary, &their_summary) {
                if let super::super::broadcast_queue::FanoutDecision::Skip(skip) =
                    super::super::broadcast_queue::fanout_send_needed(
                        op_manager,
                        &key,
                        super::super::broadcast_queue::SummaryPair { ours, theirs },
                        // `compute_delta` below decides: this path ignores suppression.
                        false,
                    )
                    .await
                {
                    count(skip);
                    tracing::trace!(
                        contract = %key,
                        peer = %peer_addr,
                        "Skipping broadcast - peer already has our state \
                         (byte-equal or logically converged summaries)"
                    );
                    // Mirror production's converged-skip TTL refresh (#3046,
                    // #3093). Without it the sim path ages the interest entry
                    // toward `INTEREST_TTL` on every skip and the peer stops
                    // receiving anything at all — and because
                    // `simulation_integration.rs` is `#![cfg(feature =
                    // "simulation_tests")]`, THIS is the body those tests
                    // exercise, so a fix applied only to `broadcast_queue.rs`
                    // is untested. See the rationale and the
                    // belief-vs-evidence tradeoff at
                    // `broadcast_queue::broadcast_to_single_peer`'s skip.
                    op_manager
                        .interest_manager
                        .refresh_peer_interest(&key, &peer_key);
                    skipped_summary_match += 1;
                    continue;
                }
            }

            // Compute delta if we have their summary (uses memoization cache).
            // Track whether we successfully computed a delta vs sent full state
            // and whether the peer supports streamed deltas as sampled AFTER
            // `compute_delta.await` (no further `.await` occurs on the delta
            // branch before `bridge.send`, eliminating any mid-leg downgrade window).
            let (payload, sent_delta, peer_supports_stream_delta) =
                match (&our_summary, &their_summary) {
                    (Some(ours), Some(theirs)) => {
                        let delta_res = op_manager
                            .interest_manager
                            .compute_delta(op_manager, &key, theirs, ours, new_state.size())
                            .await;
                        let peer_supports_stream_delta = op_manager
                            .ring
                            .connection_manager
                            .supports_stream_delta(peer_addr);
                        let state_is_large = new_state.size()
                            >= super::super::broadcast_queue::LARGE_STATE_LANE_THRESHOLD
                            && crate::operations::should_use_streaming(
                                op_manager.streaming_threshold,
                                new_state.size(),
                            );
                        match delta_res {
                            Ok(Some(delta))
                                if crate::operations::should_use_streaming(
                                    op_manager.streaming_threshold,
                                    delta.as_ref().len(),
                                ) && ((peer_supports_stream_delta
                                    && delta.as_ref().len() >= new_state.size())
                                    || (state_is_large
                                        && (!peer_supports_stream_delta
                                            || delta.as_ref().len() >= new_state.size() / 2))) =>
                            {
                                // Fall back BEFORE the #5842 `full_state_snapshot` block
                                // below so the full-state leg gets a paired (state, summary)
                                // snapshot.
                                (
                                    crate::message::DeltaOrFullState::FullState(
                                        new_state.as_ref().to_vec(),
                                    ),
                                    false,
                                    peer_supports_stream_delta,
                                )
                            }
                            Ok(Some(delta)) => (
                                crate::message::DeltaOrFullState::Delta(delta.as_ref().to_vec()),
                                true,
                                peer_supports_stream_delta,
                            ),
                            Ok(None) => {
                                // Empty delta = the peer is logically converged
                                // despite byte-differing summaries. The pre-fix
                                // arm sent FULL STATE here (the
                                // nondeterministic-summary heal storm). Mirrors
                                // production `broadcast_to_single_peer`: skip.
                                tracing::trace!(
                                    contract = %key,
                                    peer = %peer_addr,
                                    "Skipping broadcast - contract reported empty \
                                     delta (peer converged)"
                                );
                                // Same converged outcome as the skip above, so the
                                // same TTL refresh. Mirrors production's
                                // `Ok(None)` arm in `broadcast_to_single_peer`.
                                op_manager
                                    .interest_manager
                                    .refresh_peer_interest(&key, &peer_key);
                                count(PropagationEvent::SkipEmptyDelta);
                                skipped_summary_match += 1;
                                continue;
                            }
                            Err(crate::ring::interest::DeltaUnavailable::HandlerBusy(_))
                                if !full_state_allowed_when_busy =>
                            {
                                op_manager
                                    .interest_manager
                                    .refresh_peer_interest(&key, &peer_key);
                                count(PropagationEvent::SkipHandlerBusy);
                                continue;
                            }
                            Err(err) => {
                                tracing::debug!(
                                    contract = %key,
                                    error = %err,
                                    "Delta computation failed, falling back to full state"
                                );
                                (
                                    crate::message::DeltaOrFullState::FullState(
                                        new_state.as_ref().to_vec(),
                                    ),
                                    false,
                                    peer_supports_stream_delta,
                                )
                            }
                        }
                    }
                    _ => (
                        crate::message::DeltaOrFullState::FullState(new_state.as_ref().to_vec()),
                        false,
                        false,
                    ),
                };

            // #5842: a full-state payload and the summary sent and cached with
            // it must describe the same state. See the production twin in
            // `broadcast_queue::broadcast_to_single_peer` for why `new_state`
            // plus the summary read above can disagree. One snapshot serves
            // every full-state leg of this fan-out.
            let (payload, sent_summary) = match payload {
                crate::message::DeltaOrFullState::FullState(_) => {
                    if full_state_snapshot.is_none() {
                        full_state_snapshot = Some(
                            super::super::broadcast_queue::get_contract_snapshot(
                                op_manager, &key, &new_state,
                            )
                            .await,
                        );
                    }
                    match full_state_snapshot.as_ref() {
                        Some(Err(crate::ring::interest::SummaryUnavailable::HandlerBusy))
                            if !full_state_allowed_when_busy =>
                        {
                            op_manager
                                .interest_manager
                                .refresh_peer_interest(&key, &peer_key);
                            count(PropagationEvent::SkipHandlerBusy);
                            continue;
                        }
                        Some(Ok((state, summary))) => (
                            crate::message::DeltaOrFullState::FullState(state.as_ref().to_vec()),
                            Some(summary.clone()),
                        ),
                        Some(Err(_)) | None => (
                            crate::message::DeltaOrFullState::FullState(
                                new_state.as_ref().to_vec(),
                            ),
                            None,
                        ),
                    }
                }
                delta @ crate::message::DeltaOrFullState::Delta(_) => (delta, our_summary.clone()),
            };

            // Save payload size before moving it into the message
            let payload_size = payload.size();

            // Check if we should use streaming for large full-state or delta broadcasts
            let use_streaming = match &payload {
                crate::message::DeltaOrFullState::FullState(_) => {
                    crate::operations::should_use_streaming(
                        op_manager.streaming_threshold,
                        payload_size,
                    )
                }
                crate::message::DeltaOrFullState::Delta(_) => {
                    peer_supports_stream_delta
                        && crate::operations::should_use_streaming(
                            op_manager.streaming_threshold,
                            payload_size,
                        )
                }
            };

            let send_result = if use_streaming {
                let sender_summary_bytes = sent_summary
                    .as_ref()
                    .map(|s| s.as_ref().to_vec())
                    .unwrap_or_default();
                let (state_bytes, is_delta_stream) = match payload {
                    crate::message::DeltaOrFullState::FullState(data) => (data, false),
                    crate::message::DeltaOrFullState::Delta(data) => (data, true),
                };
                let streaming_payload = crate::operations::update::BroadcastStreamingPayload {
                    state_bytes,
                    sender_summary_bytes,
                };
                let payload_bytes = match bincode::serialize(&streaming_payload) {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::warn!(
                            tx = %update_tx,
                            error = %e,
                            "Failed to serialize BroadcastStreamingPayload, skipping"
                        );
                        count(PropagationEvent::SendFailed);
                        continue;
                    }
                };
                let sid = StreamId::next();
                tracing::debug!(
                    tx = %update_tx,
                    contract = %key,
                    peer = %peer_addr,
                    stream_id = %sid,
                    payload_size,
                    is_delta_stream,
                    "Using streaming for BroadcastTo"
                );
                let covered = super::super::broadcast_queue::target_list_for(
                    op_manager, &update_tx, peer_addr, &peer_key, &fanout,
                );
                let msg = if is_delta_stream {
                    crate::operations::update::UpdateMsg::BroadcastToDeltaStreaming {
                        id: update_tx,
                        stream_id: sid,
                        key,
                        total_size: payload_bytes.len() as u64,
                        covered: covered
                            .unwrap_or_else(crate::ring::broadcast_coverage::CoveredPeers::empty),
                    }
                } else {
                    match covered {
                        Some(covered) => {
                            crate::operations::update::UpdateMsg::BroadcastToStreamingV2 {
                                id: update_tx,
                                stream_id: sid,
                                key,
                                total_size: payload_bytes.len() as u64,
                                covered,
                            }
                        }
                        None => crate::operations::update::UpdateMsg::BroadcastToStreaming {
                            id: update_tx,
                            stream_id: sid,
                            key,
                            total_size: payload_bytes.len() as u64,
                        },
                    }
                };
                let net_msg: NetMessage = msg.into();
                // Serialize metadata for embedding in fragment #1 (fix #2757)
                let metadata = match bincode::serialize(&net_msg) {
                    Ok(bytes) => Some(bytes::Bytes::from(bytes)),
                    Err(e) => {
                        tracing::warn!(
                            ?peer_addr,
                            error = %e,
                            "Failed to serialize BroadcastTo metadata for embedding"
                        );
                        None
                    }
                };
                // channel-safety: ok — broadcast_state_to_peers is
                // `#[cfg(feature = "simulation_tests")]` only and never compiled into
                // the production binary; the sim runner drives inline deterministic
                // broadcast ordering. Production uses the BroadcastQueue path.
                let send_res = bridge.send(peer_addr, net_msg).await;
                match send_res {
                    Ok(()) => {
                        // The metadata message went out; the streamed full state is
                        // the actual payload. The success arm below caches
                        // `sent_summary` for this peer (FIX 1 of #4145), which is only
                        // correct if the STATE was sent — so this branch's result must
                        // reflect the stream send, not just the metadata send. If
                        // `send_stream` fails, a streamed full state that never landed
                        // would otherwise be marked as delivered, recreating the
                        // #2763/#4235 divergence hazard (a wrongly-cached summary makes
                        // the next delta unappliable). Propagate the stream-send error.
                        // channel-safety: ok — sim-only path (see the
                        // `#[cfg(feature = "simulation_tests")]` gate on this fn);
                        // never compiled into the production binary.
                        bridge
                            .send_stream(
                                peer_addr,
                                sid,
                                bytes::Bytes::from(payload_bytes),
                                metadata,
                                crate::node::network_bridge::outbound_message_mix::OutboundStreamKind::Update,
                            )
                            .await
                            .inspect_err(|err| {
                                tracing::warn!(
                                    tx = %update_tx,
                                    peer = %peer_addr,
                                    error = %err,
                                    "Failed to send broadcast stream data"
                                );
                            })
                    }
                    // Metadata send failed; nothing was streamed. Propagate the error.
                    Err(err) => Err(err),
                }
            } else {
                let covered = super::super::broadcast_queue::target_list_for(
                    op_manager, &update_tx, peer_addr, &peer_key, &fanout,
                );
                // Simulated contracts have summaries of a few dozen bytes, so
                // any summary longer than its digest is sent as one.
                let digest = if matches!(&payload, crate::message::DeltaOrFullState::Delta(_)) {
                    super::super::broadcast_queue::delta_summary_digest_for(
                        op_manager,
                        peer_addr,
                        sent_summary.as_ref(),
                        crate::ring::interest::SUMMARY_DIGEST_LEN + 1,
                    )
                } else {
                    None
                };
                let msg = match (covered, digest, payload) {
                    (covered, Some(digest), crate::message::DeltaOrFullState::Delta(delta)) => {
                        crate::config::GlobalTestMetrics::record_delta_digest_send();
                        crate::operations::update::UpdateMsg::BroadcastDeltaDigest {
                            id: update_tx,
                            key,
                            delta,
                            sender_summary_digest: digest,
                            // Naming nobody is what the legacy `BroadcastTo` says.
                            covered: covered.unwrap_or_else(
                                crate::ring::broadcast_coverage::CoveredPeers::empty,
                            ),
                        }
                    }
                    (Some(covered), _, payload) => {
                        crate::operations::update::UpdateMsg::BroadcastToV2 {
                            id: update_tx,
                            key,
                            payload,
                            sender_summary_bytes: sent_summary
                                .as_ref()
                                .map(|s| s.as_ref().to_vec())
                                .unwrap_or_default(),
                            covered,
                        }
                    }
                    (None, _, payload) => crate::operations::update::UpdateMsg::BroadcastTo {
                        id: update_tx,
                        key,
                        payload,
                        // Include our summary so peer doesn't echo back
                        sender_summary_bytes: sent_summary
                            .as_ref()
                            .map(|s| s.as_ref().to_vec())
                            .unwrap_or_default(),
                    },
                };
                // Test seam for the #6143 failure class: the bridge "accepts"
                // the leg and it never arrives, or arrives late.
                use crate::operations::update::inline_leg_fault_injection::{
                    LegFate, inline_leg_fate,
                };
                match inline_leg_fate(op_manager, &key) {
                    // channel-safety: ok — sim-only path (see the
                    // `#[cfg(feature = "simulation_tests")]` gate on this fn); never
                    // compiled into the production binary.
                    LegFate::Send => bridge.send(peer_addr, msg.into()).await,
                    LegFate::Swallow => Ok(()),
                    LegFate::Delay(delay) => {
                        let bridge = bridge.clone();
                        let msg: crate::message::NetMessage = msg.into();
                        // Fire-and-forget on purpose: a test-only late delivery that
                        // ends after one send; nothing needs its handle.
                        drop(crate::config::GlobalExecutor::spawn(async move {
                            tokio::time::sleep(delay).await;
                            // channel-safety: ok — test-only delayed leg on its
                            // own detached task; nothing waits on it.
                            if let Err(e) = bridge.send(peer_addr, msg).await {
                                tracing::debug!(error = %e, "delayed test leg not sent");
                            }
                        }));
                        Ok(())
                    }
                }
            };

            if let Err(err) = send_result {
                send_failed += 1;
                count(PropagationEvent::SendFailed);
                tracing::warn!(
                    tx = %update_tx,
                    peer = %peer_addr,
                    error = %err,
                    "Failed to send state change broadcast"
                );
            } else {
                send_success += 1;
                // #6574: same hook as the production queue's dispatch sites.
                op_manager
                    .interest_manager
                    .record_state_delivered(&key, &peer_key);
                // Unlike production, a streamed full state here counts only
                // `SentFull`, no `wire_stream` or stream fate: `send_stream`
                // gives no completion signal. Inline sends still get their
                // `wire_*` count from the connection task, as in production.
                count(if sent_delta {
                    PropagationEvent::SentDelta
                } else {
                    PropagationEvent::SentFull
                });
                // Track delta vs full state sends for testing (PR #2763)
                #[cfg(any(test, feature = "testing"))]
                crate::node::stale_peer_heal_observations::record_state_send(&key);
                if sent_delta {
                    op_manager
                        .interest_manager
                        .record_delta_send(new_state.size(), payload_size);
                    crate::config::GlobalTestMetrics::record_delta_send(payload_size);
                } else {
                    op_manager.interest_manager.record_full_state_send();
                    crate::config::GlobalTestMetrics::record_full_state_send(payload_size);
                }

                // Issue #3046: Refresh the peer's interest TTL on every successful
                // broadcast send. Without this, interest entries for peers who only
                // receive full-state broadcasts (no delta → no update_peer_summary
                // call) expire after INTEREST_TTL, even though broadcasts
                // are being successfully delivered. This caused ~49% of River room
                // subscribers to miss updates.
                op_manager
                    .interest_manager
                    .refresh_peer_interest(&key, &peer_key);

                // Issue #4145: Cache the peer summary on ANY successful broadcast
                // send — delta OR full state — not just deltas. Separate from the
                // TTL refresh above: update_peer_summary sets the cached summary
                // (used for delta computation), refresh_peer_interest only extends
                // the TTL.
                //
                // PR #2763 originally gated this on `sent_delta`, which created a
                // chicken-and-egg: a delta needs the peer's cached summary, but the
                // summary was only cached after a delta — so every NEW subscriber
                // (or a peer whose summary was cleared) starts on full state and is
                // trapped sending full state forever. Under sustained fan-out that
                // is the #4233 full-state broadcast storm.
                //
                // Safe now because this runs only inside the send-success (`else`)
                // arm. This is the inline non-streaming `BroadcastTo` path: a
                // successful `bridge.send` is the terminal state we can observe
                // (the same assumption the delta path already made). Caching on a
                // delivered broadcast is safe even when the cache is momentarily
                // wrong: a wrongly-cached summary is corrected by the periodic
                // InterestSync summary exchange (~5 min, node.rs) and by the
                // delta-apply-failure → ResyncRequest path that clears the
                // sender's cached summary (node.rs ~2119). Caching here lets the
                // NEXT broadcast to this peer be a small delta. The streaming
                // (full-state) path is gated more strictly on a `Delivered`
                // completion (#4235) in `broadcast_queue.rs` — note that signal is
                // sender-side completion, not a receiver ack, so a lost stream
                // tail is covered by the same two backstops.
                // (Telemetry above still records delta-vs-full-state separately.)
                // #4952: upsert so the sim path mirrors production
                // (`record_delivery_to_interest`) — an untracked co-host must
                // escape full state after one delivered broadcast in sims too.
                if let Some(summary) = &sent_summary {
                    op_manager.interest_manager.upsert_peer_summary_from(
                        &key,
                        &peer_key,
                        summary.clone(),
                        crate::ring::interest::SummaryPopulationSource::Delivery,
                    );
                }
            }
        }

        // #5842: send the held legs once their spacing has passed, whether or
        // not anything else happens in the meantime. The re-run reads the
        // CURRENT state (the delta arm diffs the store, the full-state arm takes
        // a snapshot), so a held leg carries the newest state when it goes, and
        // it re-checks the spacing in case another fan-out sent to the peer
        // first.
        if !held.is_empty() {
            let deferred = crate::operations::update::BroadcastTargetResult {
                targets: held,
                proximity_found: 0,
                proximity_resolve_failed: 0,
                interest_found: 0,
                interest_resolve_failed: 0,
                skipped_self: 0,
                skipped_sender: 0,
                skipped_covered: 0,
            };
            // A short-lived timer task, like the no-target retry above; it
            // ends after one fan-out, so it is not registered with a monitor.
            GlobalExecutor::spawn(Self::broadcast_held_legs(
                bridge.clone(),
                op_manager.clone(),
                key,
                new_state.clone(),
                deferred,
                held_for,
                fanout.clone(),
            ));
        }

        // Emit broadcast emitted telemetry (issue #3622)
        if let Some(log) = NetEventLog::update_broadcast_emitted(
            &update_tx,
            &op_manager.ring,
            key,
            target_result.targets.clone(),
            send_success,
            new_state,
        ) {
            bridge.log_register.register_events(Either::Left(log)).await;
        }

        // Emit broadcast delivery summary telemetry (issue #3046)
        if let Some(log) = NetEventLog::broadcast_delivery_summary(
            &update_tx,
            &op_manager.ring,
            key,
            &target_result,
            skipped_summary_match,
            send_success,
            send_failed,
        ) {
            bridge.log_register.register_events(Either::Left(log)).await;
        }
    }
}

#[cfg(test)]
mod broadcast_fanout_cost_pin_tests {
    //! Source-scrape pin for the `BroadcastFanoutCost` reporter (cost-aware
    //! eviction, #4861). The "Manually-mirrored telemetry counters" row in
    //! `.claude/rules/bug-prevention-patterns.md` is the precedent: a refactor
    //! of the broadcast dispatch that drops the cost report silently blinds
    //! the cost-pressure eviction trigger — the exact cost-blind gap this
    //! change closes — and no behavioral test catches it because the fan-out
    //! still works. Pin the report at the source level so the drop trips CI.

    const BROADCAST_SRC: &str = include_str!("broadcast.rs");

    /// Both dispatch sites — the all-subscriber fan-out
    /// (`handle_broadcast_state_change`) and the targeted stale-peer heal
    /// (`handle_sync_state_to_peer`) — report the message COUNT (per-send
    /// overhead — the load-bearing #4861 storm signal, since a tiny-payload
    /// storm is invisible to the byte axis), ONE report per dispatch. They
    /// must NOT report fan-out BYTES here: the pre-dispatch site predates
    /// per-peer delta selection, so charging `full-state × targets` would
    /// phantom-inflate a large-state contract that sends tiny deltas (#4903
    /// review P1). Actual payload bytes are charged per-send in
    /// `broadcast_queue::broadcast_to_single_peer`. If a site is added or
    /// removed, update these counts WITH a comment explaining where the cost
    /// of that path is now attributed.
    #[test]
    fn broadcast_dispatch_sites_report_message_count_not_bytes() {
        // Split needles so this test's own source lines never contain the
        // contiguous tokens and cannot self-count.
        let count_sites = |needle: &str| {
            BROADCAST_SRC
                .lines()
                .filter(|line| {
                    let trimmed = line.trim_start();
                    !trimmed.starts_with("//") && trimmed.contains(needle)
                })
                .count()
        };
        let bytes_needle = concat!("ResourceType::", "Broadcast", "FanoutCost");
        let msgs_needle = concat!("ResourceType::", "Broadcast", "MessagesSent");
        assert_eq!(
            count_sites(bytes_needle),
            0,
            "broadcast.rs dispatch sites must NOT charge BroadcastFanoutCost \
             (bytes): the pre-delta-selection full-state size over-attributes \
             a delta-sending contract (#4903 review P1). Bytes are charged \
             per-send in broadcast_queue::broadcast_to_single_peer."
        );
        assert_eq!(
            count_sites(msgs_needle),
            2,
            "expected exactly 2 BroadcastMessagesSent report sites in broadcast.rs \
             (fan-out dispatch + targeted stale-peer heal); dropping the message-\
             COUNT report re-opens the exact #4861 blind spot — a tiny-payload \
             storm that the byte axis cannot see"
        );
    }

    #[test]
    fn broadcast_retries_map_bounds_capacity_and_sweeps_expired() {
        use super::P2pConnManager;
        use std::collections::HashMap;
        use std::time::Duration;
        use tokio::time::Instant;

        let mut retries = HashMap::new();
        let t0 = Instant::now();
        let make_key = |i: usize| {
            let mut id_bytes = [0u8; 32];
            id_bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            freenet_stdlib::prelude::ContractKey::from_id_and_code(
                freenet_stdlib::prelude::ContractInstanceId::new(id_bytes),
                freenet_stdlib::prelude::CodeHash::new([0x77; 32]),
            )
        };

        // Fill past MAX_BROADCAST_STREAK_ENTRIES with staggered timestamps:
        // oldest entries must be evicted deterministically.
        for i in 0..(P2pConnManager::MAX_BROADCAST_STREAK_ENTRIES + 20) {
            let key = make_key(i);
            let ts = t0 + Duration::from_millis(i as u64);
            P2pConnManager::bound_broadcast_retries_map(&mut retries, &key, ts);
            retries.insert(key, (1, ts));
        }
        assert_eq!(retries.len(), P2pConnManager::MAX_BROADCAST_STREAK_ENTRIES);
        assert!(
            !retries.contains_key(&make_key(0)),
            "oldest entry must be evicted at capacity"
        );
        let newest_key = make_key(P2pConnManager::MAX_BROADCAST_STREAK_ENTRIES + 19);
        assert!(
            retries.contains_key(&newest_key),
            "newest entry must be retained"
        );

        // Updating an already-present key at capacity must not evict another key.
        let before_len = retries.len();
        let next_oldest = make_key(20);
        P2pConnManager::bound_broadcast_retries_map(&mut retries, &newest_key, t0);
        assert_eq!(retries.len(), before_len);
        assert!(retries.contains_key(&next_oldest));

        // Just before BROADCAST_RETRY_TTL elapses, fresh entries remain retained.
        let t_just_before = t0 + Duration::from_millis(20) + P2pConnManager::BROADCAST_RETRY_TTL
            - Duration::from_secs(1);
        P2pConnManager::sweep_expired_broadcast_retries_map(&mut retries, t_just_before);
        assert_eq!(retries.len(), P2pConnManager::MAX_BROADCAST_STREAK_ENTRIES);

        // Once BROADCAST_RETRY_TTL elapses, bound_broadcast_retries_map sweeps
        // expired entries first instead of keeping stale keys.
        let t_after = t0
            + Duration::from_millis((P2pConnManager::MAX_BROADCAST_STREAK_ENTRIES + 20) as u64)
            + P2pConnManager::BROADCAST_RETRY_TTL;
        let fresh_key = make_key(9999);
        P2pConnManager::bound_broadcast_retries_map(&mut retries, &fresh_key, t_after);
        assert_eq!(retries.len(), 0);

        // Inline stale-counter reset: an exhausted entry aged past BROADCAST_RETRY_TTL
        // resets to attempt 1 instead of staying permanently exhausted.
        let mut count = P2pConnManager::MAX_BROADCAST_RETRIES;
        let mut last_ts = t0;
        assert_eq!(
            P2pConnManager::advance_broadcast_retry_entry(
                &mut count,
                &mut last_ts,
                t0 + Duration::from_secs(5),
            ),
            None,
            "unexpired exhausted entry must return None"
        );
        assert_eq!(
            P2pConnManager::advance_broadcast_retry_entry(
                &mut count,
                &mut last_ts,
                t0 + Duration::from_secs(5) + P2pConnManager::BROADCAST_RETRY_TTL,
            ),
            Some(1),
            "stale entry past BROADCAST_RETRY_TTL must reset counter to 1"
        );
        assert_eq!(count, 1);

        // Stale or evicted `is_retry` must abort (return true -> fall through to stash)
        // rather than re-inserting at attempt 1 and looping at 1 Hz under saturation.
        let evicted_k = make_key(777);
        assert!(
            P2pConnManager::should_abort_stale_or_evicted_retry(&retries, &evicted_k, true, t0),
            "evicted key on is_retry=true must abort retry loop"
        );
        assert!(
            !P2pConnManager::should_abort_stale_or_evicted_retry(&retries, &evicted_k, false, t0),
            "fresh non-retry broadcast must proceed"
        );
        retries.insert(evicted_k, (1, t0));
        assert!(
            !P2pConnManager::should_abort_stale_or_evicted_retry(
                &retries,
                &evicted_k,
                true,
                t0 + Duration::from_secs(5),
            ),
            "in-flight unexpired retry must continue"
        );
        assert!(
            P2pConnManager::should_abort_stale_or_evicted_retry(
                &retries,
                &evicted_k,
                true,
                t0 + P2pConnManager::BROADCAST_RETRY_TTL,
            ),
            "expired-but-unswept entry on is_retry=true must abort instead of resetting"
        );
    }

    async fn make_broadcast_filter_test_op_manager(
        id: &str,
    ) -> std::sync::Arc<crate::node::OpManager> {
        let config_args = crate::config::ConfigArgs {
            id: Some(id.to_string()),
            mode: Some(crate::contract::OperationMode::Local),
            ..Default::default()
        };
        let node_config =
            crate::node::NodeConfig::new(config_args.build().await.expect("build Config"))
                .await
                .expect("build NodeConfig");
        let (_notifications, notification_tx) = crate::node::event_loop_notification_channel();
        let (ops_ch_channel, _ch_channel, _wait_for_event) =
            crate::contract::contract_handler_channel();
        let connection_manager = crate::ring::ConnectionManager::new(&node_config);
        let (result_router_tx, _result_router_rx) = tokio::sync::mpsc::channel(16);
        let task_monitor = crate::node::background_task_monitor::BackgroundTaskMonitor::new();
        let op_manager = std::sync::Arc::new(
            crate::node::OpManager::new(
                notification_tx,
                ops_ch_channel,
                &node_config,
                crate::tracing::DynamicRegister::new(vec![]),
                connection_manager,
                result_router_tx,
                &task_monitor,
            )
            .expect("build OpManager"),
        );
        op_manager.ring.attach_op_manager(&op_manager);
        op_manager
    }

    fn install_test_summary(
        op_manager: &crate::node::OpManager,
        key: freenet_stdlib::prelude::ContractKey,
        state: &freenet_stdlib::prelude::WrappedState,
        summary: freenet_stdlib::prelude::StateSummary<'static>,
    ) {
        let cache = crate::contract::executor::new_summary_cache(1024 * 1024, 1024 * 1024, None);
        let hash = crate::wasm_runtime::state_hash(state);
        {
            let mut guard = crate::contract::executor::lock_fast_path_cache(&cache);
            guard.put(key, (hash, summary));
        }
        op_manager.set_summary_cache(
            cache,
            crate::wasm_runtime::StoredStateHashes::for_test(key, hash),
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn filter_converged_eager_targets_skips_warm_converged_peers_and_refreshes_ttl() {
        use super::P2pConnManager;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateDelta, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;
        use std::time::Duration;

        let op_manager = make_broadcast_filter_test_op_manager("filter-warm").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xA1; 32]),
            CodeHash::new([0xB2; 32]),
        );
        let state = WrappedState::new(b"current-state-v1".to_vec());
        let our_summary = StateSummary::from(b"summary-v1".to_vec());
        let alt_converged_summary = StateSummary::from(b"summary-v1-nondet".to_vec());
        let stale_summary = StateSummary::from(b"summary-v0-stale".to_vec());
        let divergent_summary = StateSummary::from(b"summary-v0-divergent".to_vec());

        op_manager.ring.host_contract(
            key,
            state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        install_test_summary(&op_manager, key, &state, our_summary.clone());

        let p_equal = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([1u8; 32]),
            "127.0.0.1:48101".parse::<SocketAddr>().unwrap(),
        );
        let p_cached = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([2u8; 32]),
            "127.0.0.1:48102".parse::<SocketAddr>().unwrap(),
        );
        let p_stale = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([3u8; 32]),
            "127.0.0.1:48103".parse::<SocketAddr>().unwrap(),
        );
        let p_divergent = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([4u8; 32]),
            "127.0.0.1:48104".parse::<SocketAddr>().unwrap(),
        );

        let pk_equal = PeerKey::from(p_equal.pub_key().clone());
        let pk_cached = PeerKey::from(p_cached.pub_key().clone());
        let pk_stale = PeerKey::from(p_stale.pub_key().clone());
        let pk_divergent = PeerKey::from(p_divergent.pub_key().clone());

        op_manager.interest_manager.register_peer_interest(
            &key,
            pk_equal.clone(),
            Some(our_summary.clone()),
            false,
        );

        op_manager.interest_manager.register_peer_interest(
            &key,
            pk_cached.clone(),
            Some(alt_converged_summary.clone()),
            false,
        );
        op_manager.interest_manager.cache_delta(
            &key,
            alt_converged_summary.as_ref(),
            our_summary.as_ref(),
            StateDelta::from(Vec::<u8>::new()),
        );

        op_manager.interest_manager.register_peer_interest(
            &key,
            pk_stale.clone(),
            Some(stale_summary),
            false,
        );

        op_manager.interest_manager.register_peer_interest(
            &key,
            pk_divergent.clone(),
            Some(divergent_summary.clone()),
            false,
        );
        op_manager.interest_manager.cache_delta(
            &key,
            divergent_summary.as_ref(),
            our_summary.as_ref(),
            StateDelta::from(b"non-empty-delta".to_vec()),
        );

        // Advance more than half of INTEREST_TTL (20 min) so only refreshed
        // peers survive a subsequent half-TTL advance.
        tokio::time::advance(Duration::from_secs(12 * 60)).await;

        let mut eager = vec![
            p_equal.clone(),
            p_cached.clone(),
            p_stale.clone(),
            p_divergent.clone(),
        ];
        let now = op_manager.ring.time_source.now();
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_manager,
            &key,
            &state,
            &mut eager,
            now,
        );

        assert_eq!(
            skipped, 2,
            "byte-equal and cached-converged peers must be skipped"
        );
        assert_eq!(
            eager.len(),
            2,
            "stale and cached-divergent peers must remain in eager_targets"
        );
        assert_eq!(eager[0].pub_key(), p_stale.pub_key());
        assert_eq!(eager[1].pub_key(), p_divergent.pub_key());

        let counts = op_manager
            .update_propagation_stats
            .events_for_test(key.id());
        assert_eq!(counts.get(Ev::SkipPreEnqueueConverged), 2);
        assert_eq!(counts.get(Ev::SkipSummaryEqual), 0);
        assert_eq!(counts.get(Ev::SkipCachedConverged), 0);

        // Advance another 10 minutes (total 22 min > 20 min INTEREST_TTL):
        // p_stale (not refreshed by filter) expires, while p_equal and p_cached
        // (refreshed at t=12m) must still be live!
        tokio::time::advance(Duration::from_secs(10 * 60)).await;
        let expired = op_manager.interest_manager.sweep_expired_interests();
        assert!(
            expired.iter().any(|(k, p)| k == &key && p == &pk_stale),
            "unrefreshed stale peer should expire past INTEREST_TTL"
        );
        assert!(
            !expired.iter().any(|(k, p)| k == &key && p == &pk_equal),
            "skipped byte-equal peer must have its interest TTL refreshed"
        );
        assert!(
            !expired.iter().any(|(k, p)| k == &key && p == &pk_cached),
            "skipped cached-converged peer must have its interest TTL refreshed"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn filter_converged_eager_targets_falls_back_when_cache_cold_or_mismatched() {
        use super::P2pConnManager;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xC3; 32]),
            CodeHash::new([0xD4; 32]),
        );
        let state_v1 = WrappedState::new(b"state-v1".to_vec());
        let state_v2 = WrappedState::new(b"state-v2".to_vec());
        let summary_v1 = StateSummary::from(b"summary-v1".to_vec());

        let peer = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([4u8; 32]),
            "127.0.0.1:48104".parse::<SocketAddr>().unwrap(),
        );
        let peer_key = PeerKey::from(peer.pub_key().clone());

        // Case A: no summary_cache installed on OpManager -> keep all targets.
        let op_cold = make_broadcast_filter_test_op_manager("filter-cold").await;
        op_cold.ring.host_contract(
            key,
            state_v1.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        op_cold.interest_manager.register_peer_interest(
            &key,
            peer_key.clone(),
            Some(summary_v1.clone()),
            false,
        );
        let mut eager = vec![peer.clone()];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_cold,
            &key,
            &state_v1,
            &mut eager,
            op_cold.ring.time_source.now(),
        );
        assert_eq!(skipped, 0);
        assert_eq!(eager.len(), 1);

        // Case B: summary_cache holds state_v1, broadcast is for state_v2 -> hash mismatch, keep.
        install_test_summary(&op_cold, key, &state_v1, summary_v1.clone());
        let mut eager = vec![peer.clone()];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_cold,
            &key,
            &state_v2,
            &mut eager,
            op_cold.ring.time_source.now(),
        );
        assert_eq!(
            skipped, 0,
            "stale summary cache entry must not suppress newer state"
        );
        assert_eq!(eager.len(), 1);

        // Case C: summary_cache matches state_v1, but peer has no cached summary -> keep.
        let peer_no_sum = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([5u8; 32]),
            "127.0.0.1:48105".parse::<SocketAddr>().unwrap(),
        );
        op_cold.interest_manager.register_peer_interest(
            &key,
            PeerKey::from(peer_no_sum.pub_key().clone()),
            None,
            false,
        );
        let mut eager = vec![peer_no_sum];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_cold,
            &key,
            &state_v1,
            &mut eager,
            op_cold.ring.time_source.now(),
        );
        assert_eq!(skipped, 0);
        assert_eq!(eager.len(), 1);

        // Case D: state_v2 is stored and its hash known, but the cached summary is
        // still state_v1's (computing a delta records the hash without replacing
        // the summary) -> a peer that only holds state_v1 is kept.
        let op_old_summary = make_broadcast_filter_test_op_manager("filter-old-summary").await;
        op_old_summary.ring.host_contract(
            key,
            state_v2.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        op_old_summary.interest_manager.register_peer_interest(
            &key,
            peer_key.clone(),
            Some(summary_v1.clone()),
            false,
        );
        let cache = crate::contract::executor::new_summary_cache(1024 * 1024, 1024 * 1024, None);
        crate::contract::executor::lock_fast_path_cache(&cache).put(
            key,
            (crate::wasm_runtime::state_hash(&state_v1), summary_v1),
        );
        op_old_summary.set_summary_cache(
            cache,
            crate::wasm_runtime::StoredStateHashes::for_test(
                key,
                crate::wasm_runtime::state_hash(&state_v2),
            ),
        );
        let mut eager = vec![peer];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_old_summary,
            &key,
            &state_v2,
            &mut eager,
            op_old_summary.ring.time_source.now(),
        );
        assert_eq!(
            skipped, 0,
            "an older state's summary must not be used for state_v2"
        );
        assert_eq!(eager.len(), 1);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn filter_converged_eager_targets_preserves_peer_with_live_verify_soon_forced_mark() {
        use super::P2pConnManager;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;

        let op_manager = make_broadcast_filter_test_op_manager("filter-forced").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0xE5; 32]),
            CodeHash::new([0xF6; 32]),
        );
        let state = WrappedState::new(b"forced-state".to_vec());
        let summary = StateSummary::from(b"forced-summary".to_vec());
        op_manager.ring.host_contract(
            key,
            state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        install_test_summary(&op_manager, key, &state, summary.clone());

        let forced_peer = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([6u8; 32]),
            "127.0.0.1:48106".parse::<SocketAddr>().unwrap(),
        );
        let forced_key = PeerKey::from(forced_peer.pub_key().clone());
        let unforced_peer = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([66u8; 32]),
            "127.0.0.1:48166".parse::<SocketAddr>().unwrap(),
        );
        let unforced_key = PeerKey::from(unforced_peer.pub_key().clone());
        op_manager.interest_manager.register_peer_interest(
            &key,
            forced_key.clone(),
            Some(summary.clone()),
            false,
        );
        op_manager.interest_manager.register_peer_interest(
            &key,
            unforced_key,
            Some(summary),
            false,
        );

        let now = op_manager.ring.time_source.now();
        op_manager
            .verify_soon
            .arm_forced_for_test(key, forced_key, now);

        // 1. Single forced peer: bypassed completely.
        let mut eager_single = vec![forced_peer.clone()];
        assert_eq!(
            P2pConnManager::filter_converged_eager_targets(
                &op_manager,
                &key,
                &state,
                &mut eager_single,
                now,
            ),
            0,
            "peer with live verify_soon forced mark must bypass pre-enqueue convergence skip"
        );
        assert_eq!(eager_single.len(), 1);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipPreEnqueueConverged),
            0
        );

        // 2. Mixed 2-peer fan-out: unforced converged peer IS skipped while forced peer stays.
        let mut eager_two = vec![forced_peer.clone(), unforced_peer.clone()];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_manager,
            &key,
            &state,
            &mut eager_two,
            now,
        );
        assert_eq!(skipped, 1, "unforced converged peer must still be skipped");
        assert_eq!(eager_two.len(), 1);
        assert_eq!(eager_two[0].pub_key(), forced_peer.pub_key());
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipPreEnqueueConverged),
            1
        );

        // 3. After FORCE_TTL elapses, the expired mark no longer exempts forced_peer.
        let after_ttl = now
            + crate::operations::update::verify_soon::FORCE_TTL
            + std::time::Duration::from_secs(1);
        let skipped_expired = P2pConnManager::filter_converged_eager_targets(
            &op_manager,
            &key,
            &state,
            &mut eager_two,
            after_ttl,
        );
        assert_eq!(
            skipped_expired, 1,
            "peer whose verify_soon forced mark expired must be filtered as converged"
        );
        assert!(eager_two.is_empty());
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipPreEnqueueConverged),
            2
        );
    }

    #[test]
    fn handle_broadcast_state_change_filters_converged_eager_targets_before_enqueue_pin() {
        let fn_start = BROADCAST_SRC
            .find("pub(super) async fn handle_broadcast_state_change(")
            .expect("handle_broadcast_state_change");
        let heal_start = BROADCAST_SRC
            .find("pub(super) async fn handle_sync_state_to_peer(")
            .expect("handle_sync_state_to_peer");
        let heal_end = BROADCAST_SRC[heal_start..]
            .find("async fn broadcast_state_to_peers(")
            .map(|offset| heal_start + offset)
            .expect("broadcast_state_to_peers after handle_sync_state_to_peer");

        let fanout_body = &BROADCAST_SRC[fn_start..heal_start];
        let heal_body = &BROADCAST_SRC[heal_start..heal_end];

        let partition_at = fanout_body
            .find("partition_targets(")
            .expect("partition_targets call");
        let fanout_at = fanout_body
            .find("let fanout: super::super::broadcast_queue::FanoutTargets =")
            .expect("CoveredPeers fanout construction");
        let filter_needle = concat!("filter_converged_", "eager_targets(");
        let filter_at = fanout_body
            .find(filter_needle)
            .expect("filter_converged_eager_targets call");
        let meter_at = fanout_body
            .find(concat!("ResourceType::", "Broadcast", "MessagesSent"))
            .expect("BroadcastMessagesSent meter report");
        let enqueue_at = fanout_body
            .find("self.broadcast_queue\n                    .enqueue(")
            .expect("broadcast_queue.enqueue call");

        assert!(
            partition_at < fanout_at
                && fanout_at < filter_at
                && filter_at < meter_at
                && meter_at < enqueue_at,
            "CoveredPeers fanout must be built after partition_targets and BEFORE filter_converged_eager_targets, which must run before BroadcastMessagesSent and broadcast_queue.enqueue"
        );
        // The simulation fan-out must use this same list. A list rebuilt from
        // the targets left after the filter would omit the converged peers, and
        // the recipients would relay the state back to them.
        let before_fanout = fanout_body[..fanout_at].trim_end();
        assert!(
            !before_fanout.ends_with(']'),
            "the CoveredPeers fanout must be built in every build, not behind a cfg attribute"
        );
        let sim_call = fanout_body
            .split_once(concat!("Self::broadcast_state_", "to_peers("))
            .and_then(|(_, rest)| rest.split_once(")\n"))
            .map(|(args, _)| args)
            .expect("simulation fan-out call");
        assert!(
            sim_call.contains("fanout,"),
            "the simulation fan-out must be given the pre-filter list: {sim_call}"
        );
        let sim_body = BROADCAST_SRC[heal_end..]
            .split_once("\n    }\n}\n")
            .map(|(body, _)| body)
            .expect("end of the simulation fan-out");
        assert!(
            !sim_body.contains("let fanout"),
            "the simulation fan-out must not rebuild the list from its remaining targets"
        );
        assert!(
            !heal_body.contains(filter_needle),
            "handle_sync_state_to_peer must NOT pre-filter converged targets (targeted heals and verify_soon forced legs must reach broadcast_to_single_peer)"
        );
    }

    /// Two commits, v1 then v2, where v2's broadcast event is lost (the event
    /// channel was full) while v1's still waits to be handled. The peer holds v1.
    ///
    /// Handling v1's event must keep that peer: the leg reads the stored state
    /// when it runs, so it sends v2. Skipping the peer because it already holds
    /// v1 would leave it on v1 until the next interest heartbeat.
    async fn assert_lost_newer_event_keeps_the_peer(
        op_manager: std::sync::Arc<crate::node::OpManager>,
        executor: &mut impl crate::contract::executor::ContractExecutor,
    ) {
        use super::P2pConnManager;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use freenet_stdlib::prelude::{
            ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, RelatedContracts,
            WrappedContract, WrappedState,
        };

        let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(WrappedContract::new(
            std::sync::Arc::new(ContractCode::from(vec![0x99; 16])),
            Parameters::from(vec![0x90]),
        )));
        let key = contract.key();
        // The mock merge keeps the state with the larger hash.
        let mut states = [b"state-a".to_vec(), b"state-b".to_vec()];
        states.sort_by_key(|s| *blake3::hash(s).as_bytes());
        let [v1, v2] = states.map(WrappedState::new);

        executor
            .upsert_contract_state(
                key,
                either::Either::Left(v1.clone()),
                RelatedContracts::default(),
                Some(contract),
            )
            .await
            .expect("store v1");
        op_manager.ring.host_contract(
            key,
            v1.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        let v1_summary = executor
            .summarize_contract_state(key)
            .await
            .expect("summarize v1");
        let peer = PeerKeyLocation::new(
            crate::transport::TransportPublicKey::from_bytes([0x19; 32]),
            "127.0.0.1:48119".parse().unwrap(),
        );
        op_manager.interest_manager.register_peer_interest(
            &key,
            PeerKey::from(peer.pub_key().clone()),
            Some(v1_summary),
            false,
        );
        let handle_v1_event = || {
            let mut eager = vec![peer.clone()];
            P2pConnManager::filter_converged_eager_targets(
                &op_manager,
                &key,
                &v1,
                &mut eager,
                op_manager.ring.time_source.now(),
            )
        };
        assert_eq!(
            handle_v1_event(),
            1,
            "control: while v1 is stored, a peer holding v1 is skipped"
        );

        let updated = executor
            .upsert_contract_state(
                key,
                either::Either::Left(v2.clone()),
                RelatedContracts::default(),
                None,
            )
            .await
            .expect("store v2");
        assert!(
            matches!(updated, crate::contract::executor::UpsertResult::Updated(ref s) if *s == v2),
            "precondition: v2 must replace v1"
        );
        assert_eq!(
            handle_v1_event(),
            0,
            "v2 is stored and its own event was lost, so v1's event must keep the peer"
        );
        // Summarizing v2 moves the cache on; v1's event still must not match.
        executor
            .summarize_contract_state(key)
            .await
            .expect("summarize v2");
        assert_eq!(handle_v1_event(), 0, "v1 is not the stored state");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn older_event_keeps_the_peer_when_the_newer_event_was_lost() {
        let op_manager = make_broadcast_filter_test_op_manager("filter-lost-event").await;
        let mut executor = crate::contract::executor::Executor::new_mock_wasm(
            "filter-lost-event",
            crate::wasm_runtime::MockStateStorage::new(),
            None,
            Some(op_manager.clone()),
        )
        .await
        .expect("executor");
        assert_lost_newer_event_keeps_the_peer(op_manager, &mut executor).await;
    }

    /// The simulation executor has its own summarize and store paths.
    #[tokio::test(flavor = "current_thread")]
    async fn older_event_keeps_the_peer_when_the_newer_event_was_lost_in_simulation() {
        let op_manager = make_broadcast_filter_test_op_manager("filter-lost-event-sim").await;
        let mut executor = crate::contract::executor::Executor::new_mock_in_memory(
            "filter-lost-event-sim",
            crate::wasm_runtime::MockStateStorage::new(),
            Some(op_manager.clone()),
        )
        .await
        .expect("executor");
        assert_lost_newer_event_keeps_the_peer(op_manager, &mut executor).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn filter_converged_eager_targets_skips_unbroadcastable_contract_without_refreshing_ttl()
    {
        use super::P2pConnManager;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;
        use std::time::Duration;

        let op_manager = make_broadcast_filter_test_op_manager("filter-unhosted").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x71; 32]),
            CodeHash::new([0x72; 32]),
        );
        let state = WrappedState::new(b"unhosted-state".to_vec());
        let summary = StateSummary::from(b"unhosted-summary".to_vec());
        // Deliberately do NOT host `key` on `op_manager.ring`.
        assert!(
            !crate::node::network_bridge::broadcast_queue::should_broadcast_contract(
                &op_manager,
                &key
            ),
            "precondition: contract must not be broadcastable"
        );
        install_test_summary(&op_manager, key, &state, summary.clone());

        let peer = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([7u8; 32]),
            "127.0.0.1:48107".parse::<SocketAddr>().unwrap(),
        );
        let peer_key = PeerKey::from(peer.pub_key().clone());
        op_manager.interest_manager.register_peer_interest(
            &key,
            peer_key.clone(),
            Some(summary),
            false,
        );

        tokio::time::advance(Duration::from_secs(12 * 60)).await;
        let mut eager = vec![peer];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_manager,
            &key,
            &state,
            &mut eager,
            op_manager.ring.time_source.now(),
        );
        assert_eq!(skipped, 0, "unbroadcastable contract must not skip");
        assert_eq!(eager.len(), 1);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipPreEnqueueConverged),
            0,
            "unbroadcastable contract must not record SkipPreEnqueueConverged"
        );

        // Advance another 10 min (> 20 min INTEREST_TTL): peer interest must expire
        // because the filter did NOT refresh its TTL.
        tokio::time::advance(Duration::from_secs(10 * 60)).await;
        let expired = op_manager.interest_manager.sweep_expired_interests();
        assert!(
            expired.iter().any(|(k, p)| k == &key && p == &peer_key),
            "unbroadcastable contract must not refresh peer interest TTL"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn filter_converged_eager_targets_bypasses_states_above_async_hash_threshold() {
        use super::P2pConnManager;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::operations::update::stream_offer::ASYNC_HASH_OFFLOAD_THRESHOLD;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;

        let op_manager = make_broadcast_filter_test_op_manager("filter-oversized").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x81; 32]),
            CodeHash::new([0x82; 32]),
        );
        let big_state = WrappedState::new(vec![0x5Au8; ASYNC_HASH_OFFLOAD_THRESHOLD + 1]);
        let summary = StateSummary::from(b"big-summary".to_vec());
        op_manager.ring.host_contract(
            key,
            big_state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        install_test_summary(&op_manager, key, &big_state, summary.clone());

        let peer = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([8u8; 32]),
            "127.0.0.1:48108".parse::<SocketAddr>().unwrap(),
        );
        let peer_key = PeerKey::from(peer.pub_key().clone());
        op_manager
            .interest_manager
            .register_peer_interest(&key, peer_key, Some(summary), false);

        let mut eager = vec![peer];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_manager,
            &key,
            &big_state,
            &mut eager,
            op_manager.ring.time_source.now(),
        );
        assert_eq!(
            skipped, 0,
            "states above ASYNC_HASH_OFFLOAD_THRESHOLD must bypass inline event-loop hashing"
        );
        assert_eq!(eager.len(), 1);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipPreEnqueueConverged),
            0
        );

        // Exact threshold boundary (== ASYNC_HASH_OFFLOAD_THRESHOLD) IS eligible.
        let op_exact = make_broadcast_filter_test_op_manager("filter-exact-threshold").await;
        let exact_state = WrappedState::new(vec![
            0x22u8;
            crate::operations::update::stream_offer::ASYNC_HASH_OFFLOAD_THRESHOLD
        ]);
        let exact_summary = StateSummary::from(b"exact-summary".to_vec());
        op_exact.ring.host_contract(
            key,
            exact_state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        install_test_summary(&op_exact, key, &exact_state, exact_summary.clone());
        op_exact.interest_manager.register_peer_interest(
            &key,
            PeerKey::from(eager[0].pub_key().clone()),
            Some(exact_summary),
            false,
        );
        let skipped_exact = P2pConnManager::filter_converged_eager_targets(
            &op_exact,
            &key,
            &exact_state,
            &mut eager,
            op_exact.ring.time_source.now(),
        );
        assert_eq!(
            skipped_exact, 1,
            "states at exact ASYNC_HASH_OFFLOAD_THRESHOLD must be filtered"
        );
        assert!(eager.is_empty());
        assert_eq!(
            op_exact
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipPreEnqueueConverged),
            1
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn filter_converged_eager_targets_bypasses_oversized_cached_summary() {
        use super::P2pConnManager;
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;

        let op_manager = make_broadcast_filter_test_op_manager("filter-big-summary").await;
        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x83; 32]),
            CodeHash::new([0x84; 32]),
        );
        let small_state = WrappedState::new(b"small-state".to_vec());
        let huge_summary = StateSummary::from(vec![
            0x5Au8;
            crate::operations::update::stream_offer::ASYNC_HASH_OFFLOAD_THRESHOLD
                + 1
        ]);
        op_manager.ring.host_contract(
            key,
            small_state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        install_test_summary(&op_manager, key, &small_state, huge_summary.clone());

        assert!(
            op_manager
                .cached_summary_for_state(&key, &small_state)
                .is_none(),
            "cached_summary_for_state must refuse summaries above ASYNC_HASH_OFFLOAD_THRESHOLD"
        );

        let peer = PeerKeyLocation::new(
            TransportPublicKey::from_bytes([88u8; 32]),
            "127.0.0.1:48188".parse::<SocketAddr>().unwrap(),
        );
        op_manager.interest_manager.register_peer_interest(
            &key,
            PeerKey::from(peer.pub_key().clone()),
            Some(huge_summary),
            false,
        );

        let mut eager = vec![peer];
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_manager,
            &key,
            &small_state,
            &mut eager,
            op_manager.ring.time_source.now(),
        );
        assert_eq!(skipped, 0);
        assert_eq!(eager.len(), 1);
        assert_eq!(
            op_manager
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipPreEnqueueConverged),
            0
        );
    }

    // `BroadcastQueue` is compiled out under `simulation_tests`.
    #[cfg(not(feature = "simulation_tests"))]
    #[tokio::test(flavor = "current_thread")]
    async fn filter_converged_eager_targets_prevents_broadcast_queue_overflow_evictions() {
        use super::P2pConnManager;
        use crate::node::network_bridge::broadcast_queue::{BroadcastQueue, no_fanout};
        use crate::operations::update::propagation_stats::PropagationEvent as Ev;
        use crate::ring::{PeerKey, PeerKeyLocation};
        use crate::transport::TransportPublicKey;
        use freenet_stdlib::prelude::{
            CodeHash, ContractInstanceId, ContractKey, StateSummary, WrappedState,
        };
        use std::net::SocketAddr;

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([0x91; 32]),
            CodeHash::new([0x92; 32]),
        );
        let state = WrappedState::new(b"burst-state-v1".to_vec());
        let summary_cur = StateSummary::from(b"summary-cur".to_vec());
        let summary_stale = StateSummary::from(b"summary-stale".to_vec());

        // 10 already-converged peers + 2 genuinely stale peers competing for a
        // capacity-4 BroadcastQueue.
        let mut converged_peers = Vec::new();
        for i in 0u8..10 {
            converged_peers.push(PeerKeyLocation::new(
                TransportPublicKey::from_bytes([10 + i; 32]),
                format!("127.0.0.1:{}", 48200 + i as u16)
                    .parse::<SocketAddr>()
                    .unwrap(),
            ));
        }
        let stale_peers: Vec<PeerKeyLocation> = (0u8..2)
            .map(|i| {
                PeerKeyLocation::new(
                    TransportPublicKey::from_bytes([40 + i; 32]),
                    format!("127.0.0.1:{}", 48300 + i as u16)
                        .parse::<SocketAddr>()
                        .unwrap(),
                )
            })
            .collect();

        // Baseline WITHOUT pre-enqueue filtering: stale peers enqueued first are
        // evicted from the depth-4 queue by the 10 converged peers behind them.
        let op_unfiltered = make_broadcast_filter_test_op_manager("filter-q-unfiltered").await;
        op_unfiltered.ring.host_contract(
            key,
            state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        install_test_summary(&op_unfiltered, key, &state, summary_cur.clone());
        let q_unfiltered = BroadcastQueue::new().with_max_queue_depth(4);
        let all_targets: Vec<PeerKeyLocation> = stale_peers
            .iter()
            .chain(converged_peers.iter())
            .cloned()
            .collect();
        for target in &all_targets {
            q_unfiltered
                .enqueue(
                    &op_unfiltered,
                    key,
                    target.clone(),
                    state.clone(),
                    no_fanout(),
                )
                .await;
        }
        assert_eq!(
            op_unfiltered
                .update_propagation_stats
                .events_for_test(key.id())
                .get(Ev::SkipEvicted),
            8,
            "baseline: 12 targets into depth-4 queue must evict 8 entries (including stale peers)"
        );
        for p in &stale_peers {
            assert!(
                !q_unfiltered.has_pending_for(&key, &PeerKey::from(p.pub_key().clone())),
                "baseline: stale peer must actually be evicted when converged peers flood the queue"
            );
        }

        // With `filter_converged_eager_targets` before enqueue: the 10 converged
        // peers never enter the depth-4 queue, so 0 evictions occur and both stale
        // peers remain queued.
        let op_filtered = make_broadcast_filter_test_op_manager("filter-q-filtered").await;
        op_filtered.ring.host_contract(
            key,
            state.size() as u64,
            crate::ring::AccessType::Get,
            crate::ring::HostingCause::ClientGet,
        );
        install_test_summary(&op_filtered, key, &state, summary_cur.clone());
        for p in &converged_peers {
            op_filtered.interest_manager.register_peer_interest(
                &key,
                PeerKey::from(p.pub_key().clone()),
                Some(summary_cur.clone()),
                false,
            );
        }
        for p in &stale_peers {
            op_filtered.interest_manager.register_peer_interest(
                &key,
                PeerKey::from(p.pub_key().clone()),
                Some(summary_stale.clone()),
                false,
            );
        }

        let mut eager = all_targets;
        let skipped = P2pConnManager::filter_converged_eager_targets(
            &op_filtered,
            &key,
            &state,
            &mut eager,
            op_filtered.ring.time_source.now(),
        );
        assert_eq!(skipped, 10);
        assert_eq!(eager.len(), 2);

        let q_filtered = BroadcastQueue::new().with_max_queue_depth(4);
        for target in &eager {
            q_filtered
                .enqueue(
                    &op_filtered,
                    key,
                    target.clone(),
                    state.clone(),
                    no_fanout(),
                )
                .await;
        }
        let counts = op_filtered
            .update_propagation_stats
            .events_for_test(key.id());
        assert_eq!(
            counts.get(Ev::SkipEvicted),
            0,
            "filtered burst must cause zero BroadcastQueue overflow evictions"
        );
        assert_eq!(counts.get(Ev::SkipPreEnqueueConverged), 10);
        for p in &stale_peers {
            assert!(
                q_filtered.has_pending_for(&key, &PeerKey::from(p.pub_key().clone())),
                "genuinely stale peer must remain queued"
            );
        }
    }
}
