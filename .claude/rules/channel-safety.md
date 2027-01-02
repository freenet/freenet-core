---
description: Prevent bounded channel deadlocks — cascading backpressure from .send().await in event loops has caused 6+ production incidents
paths:
  - "crates/core/src/node/**"
  - "crates/core/src/transport/**"
  - "crates/core/src/client_events/**"
  - "crates/core/src/contract/**"
---

# Bounded Channel Safety

## The Pattern That Keeps Killing Us

`.send().await` on a bounded channel inside an event loop or recv loop.
When the receiver is slow or blocked on another channel, the sender blocks,
stalling the entire event loop. This has caused 6+ production deadlocks:

- **StreamRegistry** (Mar 2026): `mpsc::channel(64)` whose receiver was never
  consumed. After 64 streams, `.send().await` blocked forever, deadlocking
  `PeerConnection::recv()`, causing 100% GET failure rate for hours.
- **Broadcast fan-out** (#3309, #3285): Inline `.send().await` to peers from
  the event loop exceeded bridge channel capacity, deadlocking the node.
- **Result router chain**: `result_router_tx.send().await` in the event loop
  could cascade if `SessionActor` was slow → router blocked → event loop blocked.
- **Listener forwarding family** (#3959 → #3960 → #3961, Apr 2026):
  the UDP listener task in `transport::connection_handler` calls
  `try_send_*` synchronously to route every inbound packet to the right
  per-peer channel. The original `fast_channel` wrapper used
  `crossbeam::channel`, whose internal `Backoff::snooze` could spin in
  `sched_yield` indefinitely on a wedged slot — taking the entire node
  offline (#3959). #3960 replaced it with `tokio::sync::mpsc` so
  `try_send` is guaranteed non-blocking. #3961 closed the remaining
  `.send().await` site on the listener path (`send_nat_traversal`).
  `new_connection_notifier` in `UdpPacketsListener::listen` also uses
  non-blocking `try_reserve()` (with capacity 64, matching `NATIVE_JOIN_HANDOFF`)
  before `complete_gateway_handshake`, calling `fail_gateway_handshake` on
  `Full` or `Closed` so a slow inbound acceptor cannot stall the UDP/QUIC
  listener loop.
  The recv-loop forwarding from `PeerConnection::recv` into the
  per-stream `inbound_streams` channel was investigated and *kept* as
  `.send().await`: the receiver there is the freenet-spawned
  `recv_stream` reassembly task, internal and same-runtime, so the
  cascading-backpressure pattern this rule prevents cannot form.
- **Event-loop notification channel back-pressure deadlock** (#4145, #4231,
  May 2026): both production gateways (nova, vega) wedged simultaneously
  with `channel_pending=2048` on senders and `notification_channel_pending=0`
  on the receiver — a self-feeding cycle. The executor's WASM commit
  path called `notify_node_event(BroadcastStateChange{…}).await` (30 s
  timeout) on every contract UPDATE. Under sustained UPDATE fan-out
  (50–80 broadcast targets per popular River contract), the
  `event_loop_notification` channel filled up faster than the event
  loop could drain it, and the drainers themselves were blocked
  downstream — every drained notification spawned per-peer dispatch
  work that re-entered the same backpressure surface. Compounding:
  `ConnEvent::StreamSend` / `PipeStream` in `p2p_protoc.rs` did
  `peer_connection.sender.send(...).await` with no timeout, so a single
  congested peer could stall the event loop indefinitely. Fix
  (#4231): (a) added `OpManager::try_notify_node_event` and switched
  the four best-effort Broadcast emission sites to it, breaking the
  cycle at the executor side; (b) wrapped per-peer dispatch in
  `tokio::time::timeout(500ms, peer_connection.sender.reserve())` so
  ownership of `completion_tx` is retained on the timeout path,
  releasing the broadcast queue's permit immediately instead of
  waiting out the stream completion wait (then a flat 120 s; since
  #6127 the permit is held for at most `STREAM_PERMIT_HOLD`, 120 s,
  of a size-scaled wait). The timeout in (b) was itself a stall: the one
  event loop serves every peer, so each send to a peer with a full queue
  held all other peers' traffic back for 500 ms. The loop now
  hands over messages, streams and pipes from its bridge queue through
  `P2pConnManager::queue_for_peer`, which never waits: a full queue (`PEER_OUTBOUND_CHANNEL_CAPACITY`) drops the send.
  One emission site
  (`announce_contract_hosted`) intentionally kept the blocking variant
  because it carries a one-shot transition — see its inline
  `DELIBERATELY blocking` comment for the rationale.

  The same #4145/#4231 investigation surfaced a SECOND, separate
  degradation under the same fan-out — not a deadlock but a full-state
  broadcast STORM (#4442). A peer's summary was cached only after a
  *delta* send (PR #2763's `if sent_delta`), but a delta needs the
  peer's cached summary to compute against — a chicken-and-egg that
  trapped every summary-less subscriber (any new subscriber, or one
  whose summary was cleared) on full state forever. Under sustained
  fan-out that meant every update re-sent full state to every
  subscriber, swamping the event loop. Fixed (#4442) by caching the
  summary on any *delivered* broadcast (delta OR full state): #4235's
  real-delivery signal (`StreamSendOutcome::Delivered`; `Dropped` and,
  since #6143, `EgressAbandoned` both mean not delivered) makes
  caching on a full-state delivery safe, so the next broadcast to that
  peer collapses to a small delta. A wrongly-cached summary (e.g. a
  lost stream tail — `Delivered` is sender-side completion, not a
  receiver ack) is corrected by the periodic InterestSync summary
  exchange and by the delta-apply-failure → ResyncRequest path that
  clears the sender's cached summary.

- **Event-log channel send** (#4466, Jun 2026): `EventRegister::register_events`
  and `notify_of_time_out` (`tracing.rs`) did an untimed `.send().await` on the
  bounded event-log `mpsc::channel(1000)`, awaited from the network event loop's
  hot outbound path (`p2p_protoc.rs` `OutboundMessageWithTarget` and disconnect
  handlers). The sole consumer `record_logs` blocks on its metrics-server
  WebSocket send (`ws://127.0.0.1:55010`, present on peers running the fdev
  metrics server) and its AOF write; when that sink stalled, the channel filled
  and the event loop blocked forever, parking every runtime thread on a futex at
  0% CPU — a silent freeze (process alive, API port open, logging frozen
  mid-activity, no crash so systemd never restarts). This is the sibling send
  the #4145/#4231 fix missed, three lines above the peer-send it *did* wrap.
  Fixed (#4467) by switching both sends to `try_send` with drop-on-full
  (best-effort telemetry) plus a `DROPPED_EVENT_LOGS` counter; the `trace-ot`
  `OTEventRegister` siblings were converted too. Observed on a 0.2.75 peer and
  corroborated by a real-user diagnostic report on 0.2.74.

## Two queues waited on in a cycle, with a timeout on one side

A timeout on one side bounds each wait, so this shape stalls rather than
deadlocks, but it does not remove the cycle.

- **Listener <-> event loop queue cycle** (Dec 2026): two bounded channels
  whose end tasks each wait to send into the other's form a cycle.
  `peer_connection_listener` waited on `conn_events.send().await` and took
  nothing off its outbound queue meanwhile; the event loop then waited up
  to 500 ms for room in that queue on every send to the peer. With
  `conn_events` full, each waited on the other, and each send to that peer
  then waited for the full timeout. Fix: a task that waits to
  send must keep servicing the queue it receives from while it waits
  (`hand_over_conn_event`: one pinned `reserve()` in a biased select with
  `rx.recv()`). The event loop no longer waits on that queue at all.

## Exception: same-runtime internal consumers

`.send().await` on a bounded channel is acceptable when **all** of the
following hold:

1. The receiver task is freenet-internal (we spawned it; it is not an
   external client or peer).
2. The consumer has no upstream dependency on the producer (no cycle
   through which a stalled producer could starve its own consumer).
3. Blocking is scoped to a single per-peer or per-connection event loop
   (so it cannot starve other peers).
4. Per-message consumer work is bounded and small (microseconds, not
   "I might call into a slow external API").

Document the exception inline at the call site, citing this section.
Existing exception: `peer_connection.rs::process_inbound` legacy stream
fragment forwarding into `inbound_streams[stream_id]`.

## Rules

### WHEN sending to a bounded channel

```
Is this inside an event loop, recv loop, or select! loop?
  → NEVER use .send().await
  → USE: try_send() and drop/log on Full
  → OR: wrap in tokio::time::timeout(), but only in a loop that serves one
    peer. In the node's event loop a timeout still stalls every other peer.

Is this in a spawned task where blocking is acceptable?
  → .send().await is OK, but prefer timeout protection

Is the receiver actually consumed in production?
  → If #[allow(dead_code)] on receiver: DO NOT create the channel
  → .send().await on a channel with no consumer blocks forever
    once the buffer fills
```

### Quick Audit

```bash
# Find .send().await in production code (potential deadlocks)
grep -rn "\.send(.*).await" crates/core/src/ | grep -v "try_send\|#\[test\]\|#\[cfg(test)\]\|/tests/"
```

Each hit must be justified: is the caller a critical loop? Can the receiver block?

## CI Enforcement (#4145 follow-up)

The `rule_lint` job in `.github/workflows/ci.yml` (rule #6) fails the
build when a PR *adds* a blocking `.send(...).await` on an
event-loop-reachable sender. The matcher lives in
`.github/scripts/check_blocking_sends.py` (with a `--self-test` run as
its own CI step). The check is **diff-scoped to added lines only**, so
the grandfathered sites it does not yet cover do not fail CI; it only
guards against *new* offenders.

Watched senders (the identifier allowlist): `ev_listener_tx`,
`bridge_sender`, `handshake_cmd_sender`, `handshake_commands`,
`events_tx`, `result_router_tx`, `new_connection_notifier`. It also matches the **wrapper form**
`bridge.send(...).await` (`P2pBridge::send`, which enqueues onto the
bounded `ev_listener_tx` — the most common way an on-loop caller hits
the channel). These are the senders that are drained by — or feed — the
network event loop / handshake driver, so a blocking send on one of
them can self-stall the loop under fan-out back-pressure (the #4145 /
#4231 / #4466 incident class).

What the matcher handles (beyond a naive line grep):

- **Multi-line statements** — `sender\n    .send(x)\n    .await` is
  joined into one logical statement before matching.
- **Split statements (added + unchanged lines)** — on CI it
  reconstructs each statement from the full file content (read at HEAD),
  then reports only statements that touch a diff-added line, so a
  blocking send split across an added `.send(` and an unchanged
  receiver / `.await` is caught.
- **String literals and comments** — their *contents* are blanked
  before matching, so prose or an assertion message that merely
  mentions `foo.send(...).await` does not trip the lint.
- **Wrapper stream methods** — besides `bridge.send(`, it also matches
  `bridge.send_stream(`, `bridge.pipe_stream(`,
  `bridge.send_stream_with_completion(`, `bridge.send_stream_with_progress(`
  and `bridge.pipe_stream_with_progress(` (each blocks on `ev_listener_tx`
  internally; forward-looking — no on-loop caller today).
- **Non-blocking / bounded variants** — a statement that uses
  `try_send`, `send_timeout`, or `reserve` on the send itself is not a
  violation (it does not blanket-exempt a line just for containing the
  token `try_send` elsewhere).

The matcher's own "Known limits" (split-statement diff-only fallback,
the soft `// channel-safety: ok` gate, raw-strings/macros, wrapper
binding names) are documented in the script's module docstring.

Escape hatch: when a blocking send on one of these is provably safe
(e.g. a per-connection spawned task that cannot stall the loop, like
`spawn_outbound` in `handshake.rs`, or a bounded `send_timeout` on a
task that is NOT the event loop), annotate it with:

```rust
// channel-safety: ok — <reason>
```

on the **call-site line OR the line immediately above it** (the linter
checks both). Use this only with a real justification that satisfies
the "Exception: same-runtime internal consumers" criteria above; a bare
annotation with no reason is a review red flag.

The non-blocking conversions of the original #4145 sites (ConnectPeer
enqueue, six `HandshakeCommand` sends, the four inline-on-loop
`P2pBridge::send` fan-out / unicast callers, and the `run_driver`
inbound-accept send) are the canonical precedents. The in-tree
`try_send` template is `drop_zombie_connection` in `p2p_protoc.rs`
(`if !handshake_cmd_sender.try_send(DropConnection{..}) { debug!(...) }`).
Site 8 (`run_driver` accept loop) uses a bounded `events_tx.send_timeout`
instead of an unconditional drop because it runs on the handshake driver
task (NOT the event loop), so a bounded block there cannot reintroduce
the event-loop wedge — and a bounded wait preserves the inbound
connection across a transient backlog.
