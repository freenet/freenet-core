---
paths:
  - "crates/core/src/operations/**"
  - "crates/core/src/node/op_state_manager.rs"
---

# Operations Module Rules

> **Originator side effects after a task-per-tx migration.** A driver that
> replaces a legacy terminal-reply handler must run the FULL side-effect
> sequence, not a hand-inlined subset — the omitted call is silent (the op
> reports success and every test stays green). #3851 and #4223 are the
> precedents, the second costing ~37% of GETs through subscriber peers for
> months. The pattern, the fix shape (`finalize_*` helper plus a
> mutation-verified source pin) and the audit grep are in
> `.claude/rules/bug-prevention-patterns.md` — read that row before migrating
> an op.

## Execution Model

Every operation runs as a task-per-transaction driver: each `Transaction`
is owned and driven by a single spawned task; state lives in task
locals. Drivers publish their own `HostResult` via `result_router_tx`
and own routing/retry state in task locals. `OpManager` carries no
per-op state DashMaps; the only `Transaction`-keyed registries are the
RAII-guarded handoffs between a client retry loop and its own
originator-loopback relay (`stream_progress_registry`, `attempt_hop_registry`)
and the RAII-guarded `outbound_target_peers` handoff (`register_target_peer` /
`peek_target_peer` / `unregister_target_peer`) used by `ClientConnectKind::Bootstrap`
so unconnected cached-peer fast-reconnects resolve their target key,
whose entries are removed by the guard on every exit (and by `completed`).

Driver entry points:

| Op | Entry points |
|----|--------------|
| CONNECT | `connect/op_ctx_task.rs::start_client_connect` (`ClientConnectKind::{Standard, LatticeProbe, Bootstrap}`), `start_client_connect_counted`, `start_relay_connect`; `connect.rs::gateway_version_probe` uses `NodeEvent::ProbeGatewayVersion` (handshake-only transient dial) |
| GET | `get/op_ctx_task.rs::start_client_get`, `start_relay_get`, `start_sub_op_get`, `start_delegate_sub_op_get`, `start_targeted_sub_op_get`, `start_relay_subscribe_get`, `start_targeted_sub_op_get_with_outcome`, `start_pinned_sub_op_get` |
| PUT | `put/op_ctx_task.rs::start_client_put`, `start_relay_put`, `start_relay_put_streaming`; `put/delegate_put.rs::start_delegate_put` (bounded queue in front of the client driver, #6409) |
| UPDATE | `update/op_ctx_task.rs::start_client_update`, `start_relay_request_update`, `start_relay_broadcast_to`, `start_relay_request_update_streaming`, `start_relay_broadcast_to_streaming` |
| SUBSCRIBE | `subscribe/op_ctx_task.rs::start_client_subscribe`, `run_executor_subscribe`, `run_renewal_subscribe`, `start_relay_subscribe`; `subscribe.rs::handle_unsubscribe_inbound` for `Unsubscribe` |

The shared retry-loop driver lives in `op_ctx.rs` (`RetryDriver` trait
+ `drive_retry_loop`). UPDATE is fire-and-forget (no retry loop, no
upstream reply), except that a client UPDATE on a node missing the
contract waits up to `ORIGINATOR_AUTO_FETCH_WAIT` for the originator
auto-fetch and re-applies (#5809); GET/PUT/SUBSCRIBE share the retry driver. GET's
client and sub-op drivers enter the loop via
`get/op_ctx_task.rs::drive_get_with_assembly_retry`, which treats a
post-terminal stream-assembly failure as a retryable attempt failure
(#4345) and grants a bounded stream-recovery budget
(`MAX_STREAM_ASSEMBLY_RETRIES`, `STREAM_RECOVERY_ROUTING_BUDGET`) plus
first-hop exclusion for failed streams (#6756): post-terminal side effects
that can fail retryably belong in such a wrapper, never inside the loop's
Terminal arm (pinned by `drive_retry_loop_terminal_arm_does_not_call_advance`).

## Route-outcome labelling (#5657)

The router's failure model is only as good as its labels. Before #5657 a
relay recorded a downstream `NotFound` as a success and originators recorded
only their final success, so production routers saw ~0.5 % failures.

```
WHEN adding or changing a site where a GET/PUT/SUBSCRIBE attempt resolves
(reply classified, timeout, send failure) on an originator or relay driver:
  → Label non-success outcomes through the op's
    `operations::route_attempt::RouteAttemptRecorder` (one per operation),
    never a hand-inlined RouteEvent. Timeout / send failure / disconnect of
    the attempted peer → Failure now; NotFound → Failure ONLY with existence
    proof in the same op (`contract_exists()`), which requires state for the
    requested contract, from a REMOTE contacted peer, that this node stored.
    A SUBSCRIBE reply carries no state, so SUBSCRIBE NotFounds are never
    trained. Without proof, `ambiguous_not_found_policy()` (default
    Untrained: dropped).
    A peer is labelled at most once per operation.
  → A timeout is blamed on the recorded hop only if the hop had at least
    half of the attempt (`route_attempt::hop_had_budget_share`), counted
    from when the loopback relay's dispatch returned (`touch_hop`): a hop
    reached near the deadline did not stall it, and an attempt whose
    dispatch had not returned by the deadline blames nobody.
  → A failed GET stream is labelled per `stream_failure_is_peer_caused`,
    used by the client (claim and assembly), the relay's claim arm and the
    test hook: every assembly failure (a cancellation does not record which
    side ended it) and peer-caused claim failures (`Timeout`, `Refused`,
    `Disconnected`) blame the hop; a claim waiter dropped on this node
    (`WaiterCancelled`) or already claimed (`AlreadyClaimed`) does not. Exception on GET relays (#5829): GET relays bound
    their forward and post-header resolution by an HTL-scaled `relay_deadline`
    (`relay_get_round_trip_timeout`, 12 s..=57 s, 5 s per hop, 3 s below
    `OPERATION_TTL`, with `GET_RELAY_MIN_FORWARD_BUDGET = 5 s` and
    `FETCH_CODE_TIMEOUT = 10 s`). When a relay claim or `FetchCode` wait was
    shortened below `GET_RELAY_MIN_FORWARD_BUDGET` or capped by
    `relay_deadline`, skipped because the relay budget expired, or cancelled
    by `relay_deadline` during relay-side assembly, the peer is not blamed.
    After a successful claim, a relay labels a downstream `WrongReply` when
    the streamed body it piped or assembled is unusable (undecodable, for
    another contract, or failing verification); its other failures after the
    claim label nothing, as before #5657.
  → A GET relay whose peer is silent for `hedge_delay` (3 s, plus 0.5 s per
    remaining hop, at most half its budget) also asks a second peer, on the
    SAME transaction and waiter (`await_either_peer`). The first reply that is
    not a NotFound wins; a NotFound or disconnect of one peer only shortens
    the wait for the other (the event loop reports only the second peer's
    disconnect, so a first one that drops later just looks silent). Attribute by the reply's sender
    (`WaiterReply::ReplyFrom`, `OpCtx::reply_source`), never by "the peer last
    sent to". At most one second peer per forward, and only within the node's
    `HedgeAllowance` (a tenth of its forwards): without that bound, slow
    relays would multiply a request by 2^HTL. Terminal consults are not
    hedged. The second peer is not blamed for silence when the first answered:
    it may have dropped the request as a duplicate.
  → A GET originator's loopback relay hedges a client attempt the same way
    (`hedge_originator_attempt`), but the client's waiter takes ONE reply, so
    a NotFound from either peer, or the second's disconnect, ends the attempt. A first hop that had not
    answered by then is "passed over": it is blamed for a `Timeout` without the
    `hop_had_budget_share` check, excluded from later picks, and (one peer per
    GET) given an
    attempt of its own before the GET ends (`reask_passed_over_hop`), then,
    if silent again, a last one until `passed_over_patience` (the full
    attempts it could get without the hedge, at most two) after it was first
    asked, so that a
    GET never gives up on a slow or recovering only host sooner than it did
    without the hedge (#6637). Pinned first hops are not hedged.
  → A relay that fully assembled a piped GET stream records a TIMED
    `Success` for the downstream peer (`relay_stream_route_outcome`, #6643)
    when the stream has at least `RELAY_SAMPLE_MIN_PAYLOAD` bytes and a
    measurable arrival span (the stream buffer's `arrival_span`, never
    claim-to-assembled). Anything smaller, unassembled or unmeasurable keeps
    `SuccessUntimed`; one sample's rate is capped at `RELAY_SAMPLE_MAX_RATE`.
  → Never treat local evidence or later evidence as proof. This node's own
    (possibly stale) copy, a local completion, or a terminal with no recorded
    hop proves nothing about a remote peer. "The contract exists now" is not
    "it existed when the NotFound was returned": a GET before a PUT gets
    correct NotFounds from exactly the peers the PUT then stores at, so
    labelling them from later evidence would train on correct answers. Naive
    training on ambiguous NotFounds measurably degraded the model
    (exp/estimator-bakeoff e26a92c1d).
  → Blame or credit only the peer the request ACTUALLY went to. GET/PUT
    originators send to their own loopback relay, which picks the real hop;
    read it from the per-attempt `AttemptHopRegistry` slot (the loopback relay
    fills it). No recorded hop → no event, success or failure. The driver's
    `current_target` is a guess.
  → A local callback drop (`NotificationError`) and a disconnect of some other
    peer blame nobody, on originators AND relays. An unexpected reply (no
    answer to the request, e.g. a `Found` without state) counts as a failed
    attempt: the originator labels the recorded hop `WrongReply` and tries
    the next peer. It can blame the hop because `dispatch::waiter_for_message`
    passes a driver only messages of its own operation from peers this node
    asked. A relay and a `FetchCode` wait still blame nobody for one.
  → SUBSCRIBE renewals: the originator labels neither its timeouts (its
    clamped renewal budget, not the peer) nor NotFounds (structural: the
    renewer hosts the contract and sits in the visited bloom). A RELAY
    forwarding a renewal still labels a timeout: it waited the full
    OPERATION_TTL for its hop.
  → Router labels are router-only (`Ring::record_route_failure`): a NotFound
    or an end-to-end timeout is not a reason to evict a connection.
  → Originator peer_health, topology and `NetEventLog::route_event` inputs are
    EXACTLY main's: the same event against `current_target`, at the same sites
    and conditions, hop-less successes included, in both label modes
    (`route_attempt::report_originator_route_outcome`). Only the router label
    uses the recorded hop. Never move a health input to the hop.
  → The GET stream claim uses the recorded hop, falling back to
    `current_target` only when none was recorded. This is delivery, not
    labelling, so it does not follow the kill switch: with retry diversity
    (#5660) the loopback relay's pick often differs from `current_target`, and
    the stream is registered under the hop it actually came from.
  → GET retry diversity (#5660, #6756): the peers that answered NotFound in
    this operation, as well as first hops whose streamed reply failed assembly
    or code resolution (`failed_stream_hops`), are included in
    `first_hop_exclusions()` (omitting an intentionally pinned fallback hop so
    the relay's pin-not-excluded invariant holds) and handed to the
    originator-loopback relay through `AttemptHopRegistry`; they are never
    carried in the forwarded visited bloom. A relay also answers NotFound when
    its own downstream send fails or its connection drops, so a whole-path
    exclusion could cut a single-host contract off behind one flapping peer.
    If the exclusions leave no candidate, the relay ignores them. Once the
    driver's own guesses run out (rings of `retry_limit` peers or fewer: up to
    3 for normal GETs, and up to 9 during bounded stream-assembly recovery),
    `advance` chooses each remaining attempt's first hop itself and pins it
    for the loopback relay (`fallback_target`), so the router's ranking cannot
    reorder the choice. `fallback_target` picks in three tiers: (1) connected
    peers that failed once without answering NotFound and without failing a
    stream (earliest-asked first), (2) never-asked ring peers (excluding
    `asked_hops` and `failed_stream_hops`), and (3) transient
    `failed_stream_hops` (excluding `PayloadInvalid` and `Deserialize`) with
    fewer than `FALLBACK_MAX_ASKS_PER_PEER` attempts as a last resort. The
    relay honours the pin only while the peer passes `first_hop_candidate`
    (connected and not transient; readiness is not enforced). A peer given
    `FALLBACK_MAX_ASKS_PER_PEER` attempts is not chosen again and is excluded
    from the relay's own pick, so after the guesses run out the fallback
    re-asks each peer at most once. A local infra retry (a callback dropped on
    this node, within `MAX_INFRA_RETRIES`) does not count as an attempt on the
    peer; one beyond that budget does.
  → A client GET whose first hop's connection was closed for silence while
    it held an attempt (#6637) does not end when its retries run out.
    "Closed for silence" is recorded at the prune sites in `ring.rs`
    (`Ring::prune_connection` / `Ring::prune_replaced_ghost` via
    `prune_connection_inner`, and `Ring::prune_unpromoted_transport`), from
    `DisconnectReason::is_peer_silence` (the
    native dark-path and stall closes, the UDP idle timeout) and read back
    with `ConnectionManager::closed_for_silence` (or, for a passed-over first
    hop, `closed_for_silence_since` the GET began); a peer that closed the
    connection itself or that this node dropped is not waited for.
    `GetRetryDriver::await_lost_route` waits once, sending nothing, until
    that peer (matched by public key, so a NAT rebinding still matches) is a
    `first_hop_candidate` again and pins one more attempt to it, unless at
    its current address it is a first-hop exclusion or has had
    `FALLBACK_MAX_ASKS_PER_PEER` attempts, in which case it stops waiting
    for it. If it is not back `LOST_ROUTE_ATTEMPT_RESERVE` before
    `LOST_ROUTE_WAIT_BUDGET` (four `OPERATION_TTL`s from the GET's start),
    one attempt goes to the peer `fallback_target` picks (never a peer's
    third attempt), or the GET ends if there is none. Attempts after the
    wait time out by the budget (`attempt_timeout`); such a cut-short
    timeout is not blamed on its hop (`blames_timed_out_hop`), and `advance`
    (as well as `advance_after_stream_failure`) ends the GET once less than
    `LOST_ROUTE_MIN_ATTEMPT` is left. Sub-op
    GETs never wait. This is what lets a GET survive the native dark-path
    rule closing the path to a silent single host: its other retries go to
    peers whose paths to that host are closing too, and each answers
    NotFound once its forward is cut.
  → A client GET on a node with NO connection answers "not connected"
    (`ErrorKind::EmptyRing`), never NotFound (#4166). It ends early only when
    `bootstrap::ConnectionWatch::until_not_connected` resolves: no connection
    of any kind, and a dial to EVERY address of EVERY configured gateway
    failed since both the GET's start and the last connection, with no gateway
    dial running
    (`OpManager::gateway_dials`, written by the event loop, cleared by any
    established connection). Keep it failing open: a node that is only slow to
    connect must go on retrying until one fresh round of dials has failed, so
    an old failure, or a gateway in backoff, is not evidence. A node with no gateway but itself still answers NotFound,
    and sub-op GETs are not cut short.
  → Every router label carries its routing-dataset source (#5648): the
    recorder passes its `AttemptOrigin` to the sink, and relay-observed
    events (recorder relay labels, legacy relay `SuccessUntimed`,
    `record_relay_route_event`) must reach `Router::add_relay_event`, never
    `add_event`. `Ring::record_route_event_router_only` takes the source.
  → Chain blame is accepted for router-only labels: an originator timeout is
    labelled against the first hop although the stall may be further down
    the chain. Watch it with the `timeout_label_*` router-snapshot histogram
    (telemetry-only: the window is drained per snapshot, so no local
    dashboard reads it).
  → NOT YET MIGRATED: PUT relay's downstream forwarding still labels its own
    send/timeout failures with `record_relay_route_event` (router-only too),
    outside the recorder. Those failures are not in the per-cause counters.
  → PUT relay whose next hop does not answer (#5446): for a payload that
    streams, each hop's wait (`relay_put_reply_wait`) is
    `RELAY_PUT_HOP_STAGGER` shorter than the one before, so a hop gives up on
    a silent one before its own upstream gives up on it, as long as its store
    and its answer fit in that step and a merge has not made its payload much
    larger. Never extend such a
    wait for a slow transfer: the hops before cannot see it. Instead
    `await_streamed_put_reply` leaves the hop unlabelled if the payload was
    still leaving more than `RELAY_PUT_LAG_ALLOWANCE` into the wait; this also
    spares a hop that is really silent behind a slow link. Payloads that do
    not stream wait `OPERATION_TTL` at every hop, without this order. The
    relay then answers success if it holds the contract: a PUT `Response` says
    that a node holds it, not that the whole path confirmed it.
  → Kill switch: `FREENET_ROUTING_LEGACY_LABELS=1` restores the pre-#5657
    labels exactly (`route_attempt::label_mode()`). Any label site outside
    the recorder must branch on `recorder.mode()`.
```

## Wire-variant dispatch

`node.rs::handle_pure_network_message_v1` is the single dispatch site
for every inbound wire message. Pattern per op:

1. **Reply bypass.** If a terminal reply variant arrives and a
   `pending_op_results` callback is registered, forward it via
   `try_forward_driver_reply` and return. For SUBSCRIBE the gate is
   `Response | ResponseStreaming` only. For GET it additionally accepts
   `ResponseCodeHash | ResponseCodeHashStreaming | CodeResponse |
   CodeResponseStreaming` (#5707). For PUT it additionally accepts
   `PutMsg::Error` (so the originator-loopback failure path, issue #4111,
   delivers the contract-side cause instead of timing out the retry loop on
   a closed reply channel) and `PutMsg::NeedCode` (#5707).
   CONNECT forwards
   all four non-`Request` variants (multi-reply fan-in).
2. **Relay dispatch.** Spawn the matching `start_relay_*` driver (including
   `PutMsg::RequestCodeHash` -> `start_relay_put_code_hash` and
   `GetMsg::FetchCode` -> `start_code_fetch_responder` for #5707).
   Originator-loopback (`originator_loopback = source_addr.is_none()`) is
   passed explicitly to the GET/PUT/SUBSCRIBE relay drivers alongside
   `upstream_addr = source_addr.or_else(|| get_own_addr())` so the same
   driver handles both relay hops and originator loopback without inferring
   loopback from `upstream_addr == own_addr`. UPDATE has no loopback
   (fire-and-forget end-to-end).
3. **No fallthrough.** Every wire variant either bypasses to a waiter,
   dispatches a driver, or hits a dedicated free-function handler (e.g.
   `handle_unsubscribe_inbound`, `ForwardingAck` no-op). Anything else
   is dropped with a debug log.

## Test fixtures

`ConnectOp` survives only as a `#[cfg(test)]` fixture wrapping
`RelayState::handle_request`. Production CONNECT runs entirely on the
drivers in `connect/op_ctx_task.rs`.

## Critical Invariant: Tag Contract-Handler Events with the Right Priority (#4534)

```
Every event sent to the single-threaded contract_handling loop carries a
`crate::contract::Priority` (ClientLocal > NetworkRelay > Background).
The fair queue drains higher classes first, reserves admission capacity
(CLIENT_LOCAL_RESERVE) for ClientLocal, and sheds Background to make room.
A mis-tag silently degrades service: tag a client path Background and it
gets starved/evicted; tag relay/background ClientLocal and it can exhaust
the reserve meant to protect real client requests.

Rules for choosing the class at a send site:

  ClientLocal  → the event serves a WS/HTTP client connected to THIS node.
                 Set it at the client-facing entry points:
                 - client_events.rs request handlers (GET, RegisterSubscriberListener,
                   DelegateRequest)
                 - drive_client_update → update_contract(.., ClientLocal)
                 - hosted_export.rs ExportUserSecrets
                 - a client's own PUT reaches the relay driver via
                   originator-loopback (explicit `originator_loopback =
                   source_addr.is_none()` from dispatch); compute it with
                   `put_store_priority(originator_loopback)`: DO NOT
                   hardcode NetworkRelay on the relay PUT store path or
                   infer loopback from `upstream_addr == own_addr`.

  NetworkRelay → serving a remote peer's relayed op (the default). All
                 drive_relay_* drivers, ResyncResponse apply, the reverse delta
                 a holder returns to a summary-first PUT, broadcast-path
                 summaries/deltas that propagate a real UPDATE. This is also
                 `Priority::DEFAULT`, so untagged callers fall here safely.
                 EvictContract disk reclamation runs here too
                 (reclaim_evicted_contract): it is what makes the hosting
                 budget a disk bound, so the relayed writes that fill the disk
                 must not be able to starve it.

  Background   → best-effort node-internal work that must yield to client/relay
                 traffic: the periodic interest-sync summarize
                 (summary_if_hosted_or_in_use) and renewal. NEVER tag a client-
                 or peer-visible op Background, nor work that enforces a
                 resource bound (EvictContract).

When a shared helper is reached from BOTH a client and a relay path (e.g.
put_contract, update_contract), thread a `priority` param through rather
than hardcoding — decide the class at the driver that knows the origin.

The loop's pop() applies two bounded anti-starvation floors. RELAY_STARVATION_FLOOR
stops sustained ClientLocal load from indefinitely starving NetworkRelay and
Background. BACKGROUND_STARVATION_FLOOR stops sustained NetworkRelay load (the
tier remote peers feed) from indefinitely starving Background. Both are
backstops only: tag each send site with the class it belongs to.

Within a tier the queue shares the loop's TIME, not turns: the loop charges the
wall time it spent on each event to the event's key (contract, delegate, or the
shared no-identity key), and pop() serves the key with the least time charged.
Resumed deferrals are charged to their contract, and delegate notifications,
park resumes and delegate-lane units to their delegate. Lifecycle runs are bounded by their own
per-iteration limit and are not charged. Any new path that runs contract or
delegate WASM on the loop must be charged too (see contracts.md).
```

**Outbound GET response budget.** A streamed GET response
(`ResponseStreaming`, `ResponseCodeHashStreaming`, and `CodeResponseStreaming`)
is charged to `node::outbound_budget::OutboundPayloadBudget` (node-wide G,
per-source P = G/4, a reserve for idle sources, one oversize slot) BEFORE its
streaming header is sent, so a refusal returns `Err` (or `CodeResponse { code:
None }` for `FetchCode`) with no header outstanding. The charge is owned by the
bytes handed to `send_stream` and released when the transport drops them, so the
memory bound holds whatever the peer does. How long one response is held is
bounded on QUIC paths only (`QuicPath::stream_deadlines`). A response at or
below the streaming threshold, and every other outbound send, is not budgeted.
A body can be over `P` on its own, so a source holding one is refused further
budgeted replies until it drains. Code-hash requesters therefore ask for the
code (`FetchCode`) only after the body is in, never while it streams (#6606).
That covers a response a node ORIGINATES. A relay that pipes a downstream stream
upstream (`pipe_stream`, for `ResponseStreaming` and, since #6606,
`ResponseCodeHashStreaming`) does not charge this budget: the bytes are bounded by
the inbound reassembly allowance of the connection they arrive on.
On production `RuntimePool` nodes, `OpManager::lookup_local_code` checks the
shared `contract_code_cache` lock-free and offloads cold `.wasm` disk reads via
`tokio::task::spawn_blocking`, keeping code-hash resolution off the serial
`contract_handling` loop.

**Admission lanes in front of the fair queue (ANT-2026-K0YQ8CG4).** Events
reach `contract_handling` over four channels, chosen by `handler::Lane::of`:
control (`ClientDisconnect`, `EvictContract`, by event type and whatever
their priority; 65,536, a memory bound far above any expected backlog, and a
refused `EvictContract` must go to `Ring::pending_reclamation_add`, #3333),
client (`ClientLocal`, 2048),
relay (`NetworkRelay`, 1024) and background (`Background`, 256). Every send
into them is non-blocking (`try_send`); NEVER add a `.send().await` there
(pinned by `no_send_into_the_lanes_waits`). A full bounded lane answers the
caller at once with the same typed `ContractQueueFull` response the fair
queue gives a refused event (`queue_full_response_for`), so a full client
lane is now an immediate `ContractQueueFull` to the client rather than a
wait. Each loop iteration drains control in full, then up to 256 client, 256
relay and 64 background events, so a client event reaches the
`ClientLocal` tier within one execution. The tag you choose therefore also
picks the lane: a node-originated burst tagged `NetworkRelay` competes with
peers' requests for relay-lane room.

Relay CONNECT drivers take a permit from a second instance of the same bound,
`OpManager::relay_connect_admission`, and hold it until the driver exits (a
refusal is answered `Rejected`). It is separate because a CONNECT driver waits
up to `OPERATION_TTL` on its downstream hop and never uses the relay lane, and
its per-source cap is higher (`CONNECT_PER_SOURCE_CAP`) because a gateway
relays all its joiners under one address. The driver ends when its transaction
times out or when it has run for `OPERATION_TTL`, whichever is first. Keep both:
a transaction's age is read from its id, which the peer that made it stamped
with its own clock, so it does not bound how long this node's driver runs.

Relay drivers bound the relay lane per peer. `start_relay_get`,
`start_relay_put`, `start_relay_put_streaming`, `start_relay_probe`,
`start_relay_probe_reconcile`, `start_relay_subscribe`,
`handle_unsubscribe_inbound`, and the four relay UPDATE starters take a
`relay_admission::RelayDriverPermit` (256 per source, an IPv4 address or IPv6
/64; 4096 per node) after their dedup gate (where applicable) and hold it until
the driver exits; the node's own operations (originator loopback) are not
counted. Work a driver starts and does not wait out must keep the permit until
it ends, or have a bound of its own. A relay SUBSCRIBE waits up to 2 s for the
contract's body, and the GET that fetches it (`start_relay_subscribe_get`)
shares the driver's permit, as does the task that registers the requester if
the body comes later (`register_when_body_arrives`); the auto-fetch a relayed UPDATE starts
(`try_auto_fetch_contract`) has its own per-contract cooldown instead.
`start_relay_put_streaming` takes the relay driver permit before the
unclaimed-stream permit so a driver-capped source cannot evict an honest peer's
unclaimed stream. A refusal is answered upstream at once: GET and SUBSCRIBE
`NotFound`, PUT `PutMsg::Error` with `PUT_RELAY_OVERLOADED_CAUSE` (the
originator's `classify_reply` treats it as "try the next peer", not terminal),
PUT probe `ProbeResponse { holder_found: false }` (originator falls back to
full-state PUT), fire-and-forget `ProbeReconcile` and `Unsubscribe` are
dropped, and a refused UPDATE broadcast of a held contract gets the same
throttled `ResyncRequest` repair as a rate-limited one. Relay drivers wait for
the handler through `OpManager::notify_contract_handler_relay`
(`RELAY_HANDLER_TIMEOUT` = `OPERATION_TTL`), not the 300 s default (including
`update_contract` when called at `Priority::NetworkRelay`). A relay GET or
SUBSCRIBE whose local query is refused for overload (or times out on the relay
lane) answers `NotFound` and does NOT forward
(`check_local_with_interest_gate` / `wait_for_inflight_put_for_relay` /
`wait_for_contract_with_timeout_for_relay` returns `HandlerOverloaded`;
relay SUBSCRIBE uses `wait_for_inflight_put_for_relay` so hops without an
in-flight local PUT forward immediately without sleeping 2 s, #6513); the
node's own GET and SUBSCRIBE query on the client lane instead. A relay SUBSCRIBE
also answers `NotFound` without forwarding when hosting the contract would take
a subscribed one's place (`Ring::has_room_for_remote_host`). A relay PUT whose permit or local store is refused for
overload is NOT forwarded: the relay answers `PUT_RELAY_OVERLOADED_CAUSE`. A
first hop's answer reaches the originator's client driver directly (the
loopback relay forwards without waiting), which classifies it `Overloaded` and
retries; `PutRetryDriver` hands every first hop that answered it, whose
connection dropped before a reply, or whose attempt timed out while the router
blamed it, to the loopback relay as first-pick exclusions
(`first_hop_exclusions`, via `AttemptHopRegistry`, as GET does): local to that
one pick, never in the
forwarded `skip_list`, and ignored when they would exclude every candidate, so
the loopback picks a different first hop when one exists and never ends up with
an empty pick. A dropped connection counts as an undelivered attempt (the hop
may have stored the PUT, but the originator cannot tell), as does a loopback
dispatch failure (`PUT_FORWARD_UNDELIVERED_CAUSE`, reported instead of the old
local success of #3465; the hop is cleared, so no peer is blamed or excluded
for it), as does a payload stream the transport dropped (#6592: the loopback
streaming branch awaits the transport's `StreamSendOutcome`, capped at
`STREAMING_ATTEMPT_TIMEOUT_CAP`; on `Dropped` it emits `TransactionOrphaned {
tx, peer: hop }`, so it reaches the driver as a lost connection and the hop is
blamed and excluded. `EgressAbandoned`, this node's own uplink deadline, is
not undelivered: like `Delivered`, the attempt is left to its reply or its
stall watchdog). When an attempt ended as a lost
connection (a real one or a `Dropped` stream), no untried peer is left and the
cap still allows one, the driver asks that hop once more if it is still
connected (`reask_live_hop`, once per PUT): a stream failure usually leaves the
connection up, and on a one-peer node that hop is the only retry. A dispatch
failure clears the hop, so it is never re-asked.
A code-hash forward (#5707) waits on a transaction of its own, so once the
loopback relay's wait for it (`relay_put_reply_wait`: grows with the payload,
capped a minute below the originator's stall watchdog, shorter at later hops) elapses nothing can answer the
attempt: the relay reports `PUT_HOP_TIMED_OUT_CAUSE` and the driver treats it
as an ambiguous timeout (#3465). A relay path that stops listening for an
attempt's reply should likewise end the attempt, not leave it to the stall
watchdog. Not yet done for a code-hash waiter that closes without a reply (a
local callback drop): that arm still defers to the originator's own timeout.
Each undelivered or refused attempt (a cause `is_retryable_put_cause` matches)
raises the advancement cap by one, up to
`MAX_PEER_ADVANCEMENTS_NON_STREAMING`, and a streaming PUT's retries share one
`STREAMING_ATTEMPT_TIMEOUT_CAP` wall-clock budget. A timeout alone stays
ambiguous and never raises the cap (#5458). A `Stored { hop_count: 0 }` or
`LocalCompletion` after an undelivered or refused attempt means no peer was left, and
fails the PUT. When the attempts run out, a non-streaming PUT gets an error; a
client's streaming PUT ends as `exhausted_attempt_is_local_success` decides,
which is never a success when the last attempt was undelivered or refused. A delegate's
(`PutCaller::Delegate`, #6409) ends as a failure, which `delegate_put` retries. A relay further along
that stored and then hears the cause from its next hop reports success
upstream (it holds a copy), and an overload reply labels no route failure.
The chain's end answers the same way (`PUT_RELATED_UNAVAILABLE_CAUSE`, handled
everywhere `PUT_RELAY_OVERLOADED_CAUSE` is, via `is_retryable_put_cause`) when
the contract needs related state it could not fetch before the driver's
absolute deadline (taken at driver entry, 40 s): a plain error there would end
the client's PUT while other hops hold copies. Non-terminus transit relays may
also decline local storage under `AdmissionPolicy::Offer` when the hosting cache
is full of subscribed incumbents (#4735, #6636); if such an unstored transit
relay hits a transient downstream forward fault, it answers with the retryable
`PUT_FORWARD_FAILED_NO_LOCAL_COPY_CAUSE` (also matched by
`is_retryable_put_cause`) rather than fabricating local success. The hop where
the chain ends may evict unsubscribed contracts of any value to store the PUT
(`AdmissionPolicy::RemoteDemand`) but no subscribed one; with no room it fails
with `OpError::HostingFull`, answered as `PUT_RELAY_OVERLOADED_CAUSE`.
A relay that refuses a streaming PUT's announcement, or evicts the driver
waiting for its stream (`put::stream_admission`), answers
`STREAM_ADMISSION_REFUSED_CAUSE`, which `is_retryable_put_cause` also matches.
A refusal does not stop the payload, which its sender has already begun to send:
until that ends, its fragments also count as progress for the PUT's next attempt
(one `StreamProgress` per PUT), so a stall there can be noticed late, though
never past the shared budget.
A new "this peer cannot take it now" cause belongs in that predicate too.
The node's own PUT whose client-lane store is refused fails at once with
`ContractQueueFull`. No path reports success without a stored copy.

**Client `DelegateRequest`s and the delegate lane (#6144).** Once
`contract_handling` has started a delegate lane (`contract/delegate_lane.rs`;
production always does), `ContractHandlerChannel::send_to_handler` hands a
`DelegateRequest` to the lane's bounded intake (128, `try_send`; full means
refused at once; a request that is not the node's own local client, i.e. a
non-local scope or a hosted user, may fill only 7/8 of it,
`LOCAL_INTAKE_RESERVE`; on a hosted node the reserve therefore protects only
the operator's own local requests, and hosted users share the other 7/8 among
themselves). The lane runs a request itself only when its
delegate is free for that hosted user and fewer than `MAX_PENDING_UNITS` (16) continuations wait
for the loop; every other request it FORWARDS, unchanged (same id, priority,
scope, user, responder), into this loop's admission lane for that priority
(the client lane for a `ClientLocal` request), with `try_send`: a full lane
answers the client with the typed `ContractQueueFull` refusal. The fair-queue
bounds above (capacity, per-slot cap, `CLIENT_LOCAL_RESERVE`) and, for a
parked (delegate, user), the park's `queue_pending` cap and byte budget apply ONLY
to forwarded requests; a request the lane runs never enters the fair queue.
Keep tagging `DelegateRequest` ClientLocal at the send site: the tag rides
through the lane. A forwarded request carries a `LaneTicket` marking its
(delegate key, user) "loop-owned" until the event is dropped (after the
`DelegateRequest` arm finishes, before the client is answered, or when the
fair queue refuses it), so that user's later requests for the delegate
follow rather than overtake. That order is per client and fair-queue
priority slot (each slot is FIFO; client delegate requests are all
`ClientLocal`). If the lane task dies it hands its buffered requests to the
loop, later requests go to the loop directly, and the router snapshot counts
the death (`delegate_lane_deaths`) and those requests
(`delegate_lane_forwarded_lane_down`). A forged node-only message is forwarded
without a ticket. Units (continuations of lane runs) run at the
TOP of each loop iteration, ahead of the fair queue, at most
`MAX_LANE_UNITS_PER_ITERATION` (4) per iteration; every `claim_delegate` and
the inter-delegate hop may also run one pending unit for the (delegate,
user) it claims.

## Critical Invariant: Initialize-Before-Send

```
All task-local state the reply handler will read (retry counters,
visited-peers filter, routing state) MUST be initialized BEFORE
calling `OpCtx::send_and_await`. The reply may arrive on the very
next poll.
```

## Critical Invariant: Forward Upstream Before Contract-Handling Work on Relay Paths

On a relay driver's response path, any operation that enqueues on the
single-threaded `contract_handling` event loop (GetQuery, PutQuery,
validate_state, `RequestRelated` recursion, etc.) MUST be sequenced
AFTER the upstream forward. Reversing this puts WASM `validate_state`
directly on the upstream-visible critical path, where it stacks across
multi-hop traversals.

Note (#4391): the related-contract NETWORK fetch's 10s
`RELATED_FETCH_TIMEOUT` is no longer awaited inline on the
`contract_handling` loop — a PUT/UPDATE that needs a related contract
not held locally now off-loads that fetch to a background task and
re-enqueues a continuation (see `contract.rs::maybe_defer_upsert`), so
the loop no longer stalls for that 10s window. WASM
`validate_state`/`update_state`/store still run serially on the loop,
so this invariant still holds for the WASM work; only the related-fetch
WAIT no longer contributes to the stall.

```
RIGHT (issue #4155 fix):
  let send_result = relay_send_found(...).await;
  cache_contract_locally(...).await;   // cache opportunistically
  send_result?;                         // propagate forward error AFTER cache

WRONG (re-introduces #4155):
  cache_contract_locally(...).await;   // blocks the relay for seconds
  relay_send_found(...).await?;        // upstream waits for the cache
```

This applies symmetrically to GET, PUT, UPDATE, SUBSCRIBE relay
drivers. The source-scrape pin tests
`all_relay_callsites_forward_before_caching` /
`relay_driver_forwards_upstream_before_caching_on_found_response` in
`crates/core/src/operations/get/op_ctx_task.rs` cover GET. Equivalent
pin tests should be added if a relay driver in another op grows a
post-forward contract-handling step.

Exception: the SUBSCRIBE local hit (`drive_relay_subscribe`, a relay that
already holds the contract's state and code). It runs
`finalize_host_subscribe_local` BEFORE the `Subscribed` reply: one
contract-handler query on the relay lane, the hosting-cache admission, and,
for a new subscriber, the handler read in `flush_pending_broadcast_on_interest`.
A `Subscribed` reply must mean the requester is registered, and registration
requires the contract to be hosted, so admission and registration cannot
follow the reply. Everything else (the interest broadcast and the hosting
announcement, via `PendingFormation::complete`) still runs after the reply.
The recovery path (`host_recovered_contract`) fetches, admits and registers
before its reply for the same reason. The forwarded path does not: it relays
the downstream's `Subscribed` first and registers after, so a failure there
heals only on the requester's next renewal. A body that takes longer than the
driver's 2 s wait is not a failure: `register_when_body_arrives` registers the
requester when the GET stores it, for up to 60 s. Do not add other contract-handling
work to the pre-reply part of this arm.

The originator (`drive_client_get_inner`, `drive_client_put_inner`,
etc.) and sub-op drivers must STILL cache before completing to the
client — they validate the state for the local client, and skipping
that would expose unvalidated bytes to the application layer.

## State Machine Rules

### WHEN implementing a new operation state

```
1. Define states as enum variants with clear names
2. Each state must have a clear transition trigger
3. Document what message causes each transition
4. Handle unexpected messages gracefully (log + ignore)
```

### WHEN transitioning state

```
CORRECT:
  let next_state = match (current_state, message) {
      (State::A, Msg::X) => State::B,
      (State::B, Msg::Y) => State::C,
      _ => {
          tracing::warn!("unexpected message in state");
          return Ok(());
      }
  };

WRONG:
  // Don't panic on unexpected messages
  panic!("invalid state transition");
```

### WHEN an operation completes

```
1. Call op_manager.completed(tx)
2. Do NOT call push() after completed()
3. If sub-operations exist, wait for all to complete
4. Send result to client via result router
```

## Sub-Operation Rules

### WHEN spawning a sub-operation

```
Sub-operations are identified structurally — create them via
Transaction::new_child_of::<MsgType>(&parent_tx). The parent field is
set at construction; Transaction::is_sub_operation() returns true
without any DashMap registration.

Either await the child inline (blocking) or fire-and-forget (async).
There is no central tracker; failure propagation is the child driver's
responsibility (publish HostResult::Err on its own task).

The is_sub_operation guards at p2p_protoc.rs, node.rs, and subscribe.rs
all use the structural check.
```

## Streaming Rules

### WHEN payload exceeds streaming_threshold (default 64KB)

```
1. Use RequestStreaming/ResponseStreaming message variants
2. Implement "piped streaming" - forward while receiving
3. Handle OrphanStreamClaimFailed error (stream metadata arrived first)
4. Clean up stream handles on error
```

A client PUT of that size first takes one of its client's streaming-PUT
permits (`client_events/client_put_admission.rs`, #6679): at most 4 run per
client connection, up to 64 more wait, and the client's GET, UPDATE or
SUBSCRIBE of a contract with a queued PUT is held until that PUT is admitted
(not until it is stored). The permit rides on
the driver's `InflightPutGuard`, so drop that guard before any follow-up
subscription (pinned by
`client_put_drops_inflight_guard_before_every_follow_up_subscription`).

### WHEN implementing streaming

```
MUST:
  - Check op_manager.should_use_streaming(payload_size)
  - Fork stream handle for parallel forwarding
  - Deserialize and store locally while piping
  - Handle stream cancellation gracefully

DON'T:
  - Make a relay assemble a streamed reply before forwarding it. A GET
    relay's `relay_deadline` (12 s..=57 s) may bound the stream CLAIM, never
    the body transfer: a 50 MB state at ~1 MB/s needs ~50 s per hop. The
    code-hash reply (`ResponseCodeHashStreaming`) was assembled first until
    #6606, which made every multi-hop 50 MB GET fail as NotFound; it is now
    piped like `ResponseStreaming` whenever the upstream takes code-hash
    replies and the relay is not the originator's loopback
    (`relay_pipes_code_hash_stream`). The relay does not fetch the code
    first: it fetches it after the body, for its own copy, and its
    `FetchCode` responder answers the upstream from that same fetch
    (`get::piped_code`), piping a fork of the code stream. The responder
    never fetches on a requester's behalf
  - Buffer entire payload in memory (defeats streaming purpose)
  - Forget to claim orphan streams when fragments arrive first
```

## Transaction Rules

### WHEN creating transactions

```
For new operations: Transaction::new::<OpType::Message>()
For sub-operations: Transaction::new_child_of::<OpType::Message>(&parent)
```

### WHEN checking timeout

```
Use: tx.timed_out()
→ Uses simulation time (TimeSource), NOT wall clock
→ Ensures deterministic testing
```

## State Consistency

### WHEN a connection is removed

```
All failure paths that remove a connection MUST also clean up
pending operation state for that peer.

MUST:
  → Remove any in-flight operations targeting the disconnected peer
  → Fail pending sub-operations that depend on the peer
  → Log stale operation cleanup at debug level

WHY: Orphaned operations to dead peers cause timeouts and resource leaks.
```

### WHEN syncing peer lists across nodes

```
Sync protocols that exchange peer lists MUST filter out
peers not currently in the live connection set.

WRONG:
  send_peer_list(all_known_peers)  // Includes long-dead peers

CORRECT:
  send_peer_list(connected_peers.filter(|p| is_live_connection(p)))
```

### WHEN publishing a terminal operation reply

```
Sync-failure paths (where the driver knows the operation is done and
must publish a Result to the originator) MUST deliver via the SAME
mechanism the success path uses — NOT via direct send_client_result.

WRONG:
  if put_contract(...).is_err() {
      op_manager.send_client_result(tx, Err(host_err));  // M1
      op_manager.completed(tx);                          // M2
  }

  M1 and M2 are independent try_send calls on different channels
  (result_router_tx vs event-loop notification channel). When the
  event loop processes M2 first, it removes pending_op_results[tx]
  BEFORE send_and_await consumes M1; the retry-loop sees the closed
  channel as NotificationError, advances, burns the retry budget on
  the same deterministic failure, and the user gets the synthesised
  "failed notifying, channel closed" instead of the real reason.

CORRECT:
  let err_msg = NetMessage::from(<Op>Msg::Error { id: tx, cause });
  ctx.send_local_loopback(err_msg).await?;

  Routing: handle_pure_network_message_v1 forwards <Op>Msg::Error
  into pending_op_results[tx] like Response; classify_reply returns
  ReplyClass::TerminalError { cause }; the driver returns
  Terminal(Err(cause)) → Done(Err); run_client_<op> publishes ONE
  HostResult::Err and calls op_manager.completed(client_tx)
  synchronously — no race window.

Multi-hop: when a downstream relay returns <Op>Msg::Error, the
relay MUST propagate the cause one hop further upstream via a
matching `relay_<op>_send_error` helper, not fall through to a
generic OpError::UnexpectedOpState wildcard.

DoS amplification: cap the cause length at the wire boundary.
PUT uses PUT_TERMINAL_CAUSE_MAX_BYTES = 2048 + a UTF-8-safe
truncator (see `bound_cause` in operations/put.rs).

Testing: PUT's bypass + multi-hop bubble is covered by unit tests
in `operations/put/op_ctx_task.rs::tests` (search for
`relay_put_send_error_with_ctx_*`, `drive_relay_put_error_arm_*`,
`run_relay_put_bubbles_local_failure_*`, and
`dispatch_loopback_shutdown_fallback_*`) plus the
`tests/error_notification.rs::test_put_error_notification*` E2E
pair. The wrapper-contract E2E that asserts on a stable,
contract-side cause string is tracked as follow-up #4147 — the
existing E2E tests assert only the absence of the synthesised
`"failed notifying, channel closed"` marker.
```

## Error Handling

### WHEN a reply arrives with no waiter

```
Benign (duplicate message, already completed). Drop with a debug log
at the dispatch site. Do NOT treat as an error.
```

### WHEN encountering InvalidStateTransition

```
→ Log with backtrace (debug builds)
→ Return error to caller
→ Do NOT panic
→ Consider: Is the message from malicious peer?
```

## Testing Checklist

```
□ Test state machine transitions with all message types
□ Test timeout handling (advance simulation time)
□ Test sub-operation completion order (child before/after parent)
□ Test streaming with payloads at threshold boundary
□ Test race conditions (fast responses)
```

### WHEN awaiting a reply on `pending_op_results[tx]` (#4313)

When a connection is pruned, `handle_orphaned_transactions` wakes each
parked driver (ghost removals in `p2p_protoc/ghost_sweep.rs` call
`orphan_transaction` inline on the event-loop task with the same waiter
semantics so no late `TransactionOrphaned` can wake a reused transaction).
The PUT originator-loopback relay also emits
`TransactionOrphaned` for a payload stream the transport dropped (`Dropped`, #6592),
with the connection usually still up, so `PeerDisconnected` does not prove
the connection is gone. The cause travels **through the waiter channel itself**:
the `TransactionOrphaned { tx, peer }` event-loop handler does
`sender.try_send(WaiterReply::PeerDisconnected { peer })` and *then*
drops the sender. tokio mpsc delivers a buffered item before the
channel reads `None`, so the driver deterministically observes
`PeerDisconnected` (mapped to `OpError::PeerDisconnected`) — never the
`"failed notifying, channel closed"` FORBIDDEN_MARKER that
`tests/error_notification.rs` asserts against. There is no side
registry and no record-before-release ordering to get wrong.

```
The waiter channel item is `WaiterReply` (Reply | ReplyFrom | PeerDisconnected),
  NOT a bare NetMessage. Every recv site MUST handle PeerDisconnected
  — the type system enforces this. Funnel through
  OpCtx::recv_waiter_reply (used by send_and_await, send_to_and_await,
  and the PUT/CONNECT relays) rather than matching the enum by hand.

The TransactionOrphaned handler MUST send PeerDisconnected on the
  sender it removes from pending_op_results BEFORE that sender drops
  (send-before-drop). Exception: the waiter of a relayed GET (more than one
  reply slot) stays registered, because a second peer may still answer;
  its driver releases it. Dropping without sending re-opens the #4313
  race (driver wakes on close with no cause → FORBIDDEN_MARKER).

PeerDisconnected routes to the generic advance arm in
  drive_retry_loop (the peer is gone — advance to the next route),
  NOT the NotificationError same-peer infra-retry arm. MUST preserve
  `{err}` interpolation in the Exhausted format so the cause Display
  reaches the user.
```

Pins (source-scrape, fail the build on regression):
- `transaction_orphaned_handler_sends_cause_before_dropping_sender` (p2p_protoc.rs)
- `handle_orphaned_transactions_wakes_parked_drivers` (p2p_protoc.rs)
- behavioural: `parked_driver_always_observes_peer_disconnected_under_churn`,
  `recv_waiter_reply_*` (op_ctx.rs) and
  `orphaned_transaction_wakes_parked_waiter_with_peer_disconnected` (op_state_manager.rs)

A message for a waiting transaction reaches the waiter only if it comes from
a peer this node sent a request awaiting a reply for that transaction to
(`dispatch::waiter_for_message`, `EventListenerState::reply_sources`), and only
if it is a message of the transaction's own operation (a GET, PUT or SUBSCRIBE
driver would end its attempt on any other message). One exception: a relay's
CONNECT driver also takes a `ConnectFailed` from the peer that sent it the
request, as `WaiterReply::UpstreamConnectFailed`. Only that one may count
against an acceptor; the same message from a downstream hop is that hop's own
failure to re-route. A failed acceptor counts against the hop that answered with
it (`RelayedAcceptors`), which need not be the hop the relay is on now; if it
is, that hop is first asked to re-route, and is not charged if it does. The
peers are recorded in the `OutboundMessageWithTarget` arm, which every
outbound message passes, and kept per transaction rather than per waiter, so a
retry that reuses the transaction for another peer still accepts a late reply
from an earlier one. A request sent by any path that bypasses that arm would
have its reply refused: route op requests through `OpCtx` or `P2pBridge::send`.
Pinned by `event_loop_checks_records_and_sweeps_reply_sources`.

A transaction belongs to one operation and has at most one driver on a node.
`dispatch::inbound_refusal` checks both for messages from remote peers, before
they are dispatched: a request for a transaction with a live waiter starts no
driver (SUBSCRIBE is answered `NotFound`; a CONNECT request is instead checked
against `recent_relay_connect_requests` where it is dispatched), and a message
whose operation is not its transaction's is dropped.
WHEN adding a message that starts a driver which calls
`release_pending_op_slot`: add it to `dispatch::starts_releasing_driver`.
WHEN sending a message: its id must be of that message's own operation type, or
the receiver drops it.
Pinned by `inbound_for_a_waiting_transaction`.

## UPDATE propagation counters (#6143)

Every place an UPDATE broadcast leg can end without a send logs at debug or
trace, which release builds compile out. Each outcome is counted instead as a
`PropagationEvent` (`operations/update/propagation_stats.rs`), per contract
in the per-minute `update_propagation_summary` INFO line and node-wide as
`prop_<label>` fields of the `broadcast_payload_mix` telemetry event.

```
WHEN adding a way for a broadcast leg, fan-out or heal to end:
  → Count it through `record_propagation_event` (or `PropagationSink::record`
    where there is no OpManager). Never call `UpdatePropagationStats` or
    `PayloadMix` directly: the one function feeds both. Telemetry counts
    every event; the per-contract summary leaves out any event for a
    contract new to the window once 4096 are tracked, and an `rx_*` event
    for a contract this node does not host and has no entry for in the
    window. Receiver events are keyed by whatever contract an inbound
    message names, before any hosting check, so they go through
    `record_received_event`, which creates an entry only for a hosted
    contract (`is_hosting_contract`, not the send side's
    `should_broadcast_contract`, which also asks the state store whether we
    hold the contract).
  → A new event needs a variant, a label (a stable log/telemetry field name)
    and a production recording site. The pin test
    `every_propagation_event_has_a_production_recording_site` fails on a
    variant nothing records.
  → BOTH fan-out paths must count it: the production queue
    (`broadcast_queue.rs`) and the simulation's inline copy
    (`p2p_protoc/broadcast.rs::broadcast_state_to_peers`), pinned by
    `the_simulation_fan_out_counts_its_legs` (exact call counts at statement
    position). Three known differences: the simulation's streamed broadcasts
    count `sent_full` / `sent_delta` but no `wire_stream` or stream fate, since
    its `send_stream` gives no completion signal; it has no queue, so it never
    counts `skip_superseded` or `skip_evicted`; and it does not enforce the
    per-contract byte budget (#5057), so it never counts `budget_deferred` or
    `budget_idle_send`.
  → A stream's fate goes through `record_propagation_stream_fate` (or
    `PropagationSink::record_stream_fate`), which maps the completion signal
    to its `wire_stream_*` event.
  → Per-event logging stays at debug. The count is the release-build signal;
    a per-stream WARN brings back the #4252/#4272 log volume.
```

The fields: `client_originated` (a client apply that changed
state); `sent_delta` / `sent_full` (handed to the bridge); the skips
`skip_summary_equal`, `skip_cached_converged`, `skip_probe_converged`,
`skip_empty_delta`, `skip_not_hosted`, `skip_no_address`, `skip_superseded`,
`skip_evicted`, `skip_pre_enqueue_converged`, `skip_handler_busy`;
`suppressed_fresh_install_broadcast` (the last three are logged on `summary_broadcast_filter` and
per-contract `summary_contract_broadcast_filter` lines when non-zero);
`budget_deferred` (first deferral of a #5057 per-contract byte
budget pacing episode) and `budget_idle_send` (a leg of a contract in debt sent
on idle upload capacity, #6854), logged together on the `summary_budget` line
when either is non-zero;
`send_failed`; transport `wire_short` (one packet),
`wire_stream` and its fate `wire_stream_delivered` / `_failed` /
`_egress_abandoned`, `wire_unobserved` (QUIC path), `wire_send_failed`;
`fanout_event_dropped` / `heal_event_dropped` (`try_notify` refused); `heal_target` (a heal's leg,
registered when its peer resolves); and the receiver's `rx_dedup`,
`rx_already_applied`, `rx_backoff`, `rx_not_hosted` (a broadcast for a
contract this node does not host). `rx_not_hosted` counts both a broadcast
skipped before the merge and one whose contract was evicted after that
check, so the merge failed for missing parameters (#5809). Neither records a
receiver terminal outcome.

`send_failed` is a leg the bridge refused (the send or stream dispatch
returned `Err`, or the payload did not serialize); that leg has no `sent_*`.
`wire_send_failed` is the connection task failing to send (or to serialize)
an inline broadcast the bridge already took; that leg counted `sent_*`,
possibly in an earlier window (a queued message failing while the connection
drains before shutdown).

`skip_superseded` is a queued leg replaced by a newer fan-out or heal for the
same (contract, peer) pair: its update rides on the newer leg. It also counts
a lazy offer whose async state hash finished after a newer write was handled
for that peer. `skip_evicted` is a leg the full broadcast queue dropped to make room (`evict_oldest`),
counted against its own contract. While deltas are not suppressed
for the contract, a peer found converged by its contract counts as
`skip_empty_delta`, not `skip_probe_converged`. `skip_handler_busy` is a leg whose
summary, delta, probe or snapshot query the contract handler refused or did not answer in time, for a state
too large to send whole instead (`full_state_allowed_when_handler_busy`): the
peer is still behind, and its cached summary still says so. `heal_target` counts a heal's leg apart
from a fan-out's resolved targets.

**There is no stall WARN.** A rule that WARNed when every leg of a client
update ended unsent was tried in #6145 and still raised false WARNs in its
general form; it is deferred to #6165. Do not add one back without the
analysis there. Diagnose from the INFO line and telemetry instead:

- `client_originated > 0` with `sent_delta + sent_full == 0` for a contract,
  sustained across windows, means its client updates are not leaving this
  node. The `skip_*`, `send_failed` and `fanout_event_dropped` counts say
  where the legs went.
- One window of targets and no send is not by itself a failure. A leg is held
  without recording anything while its (contract, peer) pair is busy (a
  stream keeps it busy for up to `stream_completion_timeout`) or while it
  waits for the large lane's permits (held up to 120 s each).
- All legs of a client update skipped as converged (`skip_summary_equal`,
  `skip_pre_enqueue_converged`, and the like) is suspect: the update changed this node's state, so no peer can
  already hold it, and the skip means this node's belief about the peer is
  stale. Exception: a contract with a lossy summary (two states can share
  one) can legitimately match. (The #6143 root cause was transport stream ids,
  #6269; a belief poisoned by lost legs is what the `verify_*` counters of the
  verify-soon check measure and repair.)
- Loss at or after the transport (a stream that fails after the bridge took
  it, a single packet abandoned after its retransmits, a lost QUIC message)
  shows in the `wire_*` counts and the receivers' `rx_*` counts across the
  fleet.

### Verify-soon check of originated updates (`update/verify_soon.rs`)

A node that originates an UPDATE asks its fan-out targets for their summary
`CHECK_DELAY` (5 s) later, with the existing `SummaryRequest` (only to peers
at or above the hash-first floor). Replies go through the `Summaries` arm's
staleness check and targeted heal, unchanged. A peer found stale in that
round and stale again in a confirm round 5 s later has its heal forced to full
state on the caller-named stream (payload arm `full_verify_forced`, whose bytes
are the forced bytes delivered), when the confirm verdict is real evidence
(`OutcomeEvidence::Verdict`), no forced stream to the pair was delivered in the
last 60 s, the peer's summary has moved since one delivered in the last 10 min,
the peer is not barred by a failed forced stream, no leg for the pair is queued
or sending (its own forced leg included), and the node's single forced slot is
free (one forced leg pending or in flight per node, released by the stream's
outcome or the mark's expiry). Only a DELIVERED forced stream arms the floor
and cooldown (`ForcedLeg`); a FAILED one bars the peer, for every contract,
for at least as long as the stream held the slot and at least 60 s, doubling
with each consecutive failure up to 24 hours (so 16 failing peers holding the slot 270 s each take about 5% of it at the cap). The bar ends by time; a delivered forced stream to the peer ends it early (a leg the 30-minute slot backstop gives up on counts as a failure, and a delivery reported late for that slot clears the bar). A barred peer's confirm verdict is retried when its bar ends within 5 minutes, and not retried otherwise. A floor, busy, slot or cap hold retries the held
peers only, at most 3 times plus a final retry at the latest holder's clearing
time. One check per contract, never postponed by later writes; a write during
a check merges into it, and a fresh first round for the write starts when the
check would otherwise end, not before the earliest held peer can clear (a
write before the check's first round goes out is covered by that round). Requests leave through a token bucket (128
per 250 ms). Counters (`verify_*`, on their own
`update_propagation_summary verify` INFO line): scheduled (new checks and
checks restarted for writes they had not covered), dropped_cap,
request_sent, request_dropped, peers_truncated, round_timed_out, peer_stale (any
round; a stale verdict, not a heal), peer_stale_confirm (confirm round only),
peer_converged, forced_full, forced_full_sent, forced_delivered, and
not_forced_{evidence,floor,no_progress,cap,busy,slot,peer_failed}. Floor, busy, slot and cap holds are retried,
each retry delayed by 0 to 40% of its wait (jitter, never before the peer clears); a
peer-failed hold is retried (also with jitter) only when its bar ends within 5 minutes; an evidence or
no-progress hold is not retried. Bounds, the
`PERSISTENT_FAULT_BOUND` assumptions and residuals are in the `verify_soon`
module doc.

Do not hook it anywhere but `update_contract`'s `ClientLocal` +
`state_changed` branch, and keep the escalation decision in the `Summaries`
arm BEFORE `emit_stale_peer_syncs`: the force mark must exist when that heal's
leg is built. In simulations every full-state leg, a heal's or a forced one, is spawned
rather than awaited (`spawn_leg`): a stream leg awaits a completion signal
that the event loop has to drive, so awaiting it on the loop stalls the node
until `STREAM_COMPLETION_TIMEOUT`.

The INFO summary's per-contract lines are the top 8 by update activity, so a
contract can fall into the "...and N others" rollup behind busier ones; the
node-wide line and the `prop_*` telemetry fields still count it.

### State check after a subscribe (`node::spawn_subscribe_state_check`)

`Subscribed` carries no state, so `finalize_originator_subscribe` ends every
subscribe and renewal answered over the ring by sending the upstream one digest
of our summary (#6841). The upstream's `SummaryDigests` arm does the rest: equal
digests send nothing, and a subscriber found behind gets the targeted heal. Keep
it digest-only (a full-bytes fallback would ship a summary on every ~6 min
renewal), spawned (it must not delay the subscribe's completion), and never
replace it with an unconditional state send. A relay that forwarded a subscribe
sends none: it fetches the state from the responder.

## Plumtree broadcast-tree pruning (`operations/update/broadcast_tree.rs`)

Co-hosts discovered through `NeighborHostingManager` start eager. When a
receiver sees redundant duplicate deliveries of the same payload (`RxDedup` or
`RxAlreadyApplied`) from a peer that was not the first sender of that payload
(streak >= 2 for inline broadcasts, >= 1 for streaming), it emits
`UpdateMsg::BroadcastPrune` (wire index 8, gated by `PLUMTREE_MIN_VERSION`).
The sender records that peer in its bounded `lazy_peers` delta overlay without
modifying `NeighborHostingManager` or `advertised_cohost_pub_keys`.

Key invariants:
- `CoveredPeers` (#5147) in `handle_broadcast_state_change` is built from
  `eager_targets` only, BEFORE `filter_converged_eager_targets` runs so
  already-converged eager peers stay covered and are not relayed back; lazy
  targets are excluded because they only receive a delayed `OfferState`
  (`IHAVE`) rather than the payload.
  The simulation fan-out is given the same list; it must not rebuild one from
  the targets left after the filter.
- `filter_converged_eager_targets` may skip a peer only while the event's state
  is still the stored state. Broadcast events are best-effort, so a newer
  commit's event can be lost, and the older event's queued leg (which reads the
  store when it runs) is then what delivers the newer state.
- Do not auto-promote a lazy peer inside `partition_targets` when
  `eager_targets` is empty (normal for a leaf in a cycle once the inbound
  sender is excluded). Enforce `MIN_EAGER_PEERS = 1` over the full connected
  co-host set at `BroadcastPrune` acceptance, disconnect, and hosting
  retraction.
- Lazy `OfferState` transactions live in `BroadcastTreeManager::pending_lazy_offers`
  (capped at 16 per peer / 1024 global, paced at 16/s per peer below
  `StreamOfferRegistry`'s 32/s inbound reply cap, drained oldest-`due_at` first,
  failing open to eager on 5s expiry), strictly separate from
  `StreamOfferRegistry`, so lazy offers never park `BroadcastQueue` workers. On
  `OfferResponse::WantState`, run the metered CRDT convergence guard
  (`peer_summary == our_summary` or empty `compute_delta`) before grafting and
  emitting targeted `NodeEvent::SyncStateToPeer`; excess concurrent heals queue
  in `deferred_graft_heals` rather than dropping.
- `UpdateMsg::BroadcastPrune` (8) and `UpdateMsg::BroadcastGraft` (9) run after
  `contract_ban_list.is_banned` and before `update_rate_limiter`, gated by
  `supports_plumtree`, per-peer control rate limiting (64/s, checked before any
  DashMap scan), local hosting (`should_summarize_or_broadcast` or
  `is_hosted_locally`), and `neighbor_hosting.peer_hosts_contract`.
- `run_lazy_offer_flusher` is registered with `BackgroundTaskMonitor` beside
  `run_verify_soon`, parks on shutdown/detach, drives lazy offer pacing,
  `pending_repair_contracts` continuation past 64 grafts per disconnect, and
  `deferred_graft_heals`, uses `ring.time_source.now()`, and makes zero
  `GlobalRng` draws.

## When a client UPDATE sends a `RequestUpdate`

A `RequestUpdate` carries the whole merged state to one peer, beside the delta
fan-out. `drive_client_update` holds it back while `verify_soon` checks the
fan-out: a held-back request is owed until its target confirms the write. The
target found converged in the check's `First` round drops it; otherwise
`send_owed_requests` sends it, with the state stored then, when that round
resolves. A write the check may not cover soon is sent at once (the cases are
listed at the `owe_request` call).

- Do not drop the request on any other sign that the target has the write: an
  advertisement or a cached summary (our own delivery record writes one) can
  outlive the contract there, and a queued or sent leg can be held by the byte
  budget or dropped by the target's merge backoff. The request avoids all
  three.
- Another co-host's confirmation is not enough: every leg lists the other
  targets as covered, so that co-host does not relay the write to the target.
- One owed target per check. No per-write record and no timer of its own: a case that
  would need one is sent at once instead.
- Never put a delta in `RequestUpdate.value`: receivers of every version merge
  it as a full state.
- Counters: `client_request_{sent,deferred,sent_late,late_failed}`, on the
  `update_propagation_summary verify` line.

## Summary digest on inline deltas (`UpdateMsg::BroadcastDeltaDigest`)

An inline delta to a peer at or above `DELTA_SUMMARY_DIGEST_MIN_VERSION` names
the sender's summary by `summary_digest` when the summary is at least
`DELTA_SUMMARY_DIGEST_MIN_LEN` bytes. Full states and streamed deltas carry the
summary itself.

- The receiver can only compare a digest with its OWN summary, so it does so
  after the merge (`settle_sender_digest`). Equal: our summary is cached as the
  sender's. Different: leave the cached one alone. Never clear it, or the next
  send to that peer is a full state.
- The kept summary can claim more than the sender holds, if it missed a
  delivery we recorded; our next delta then leaves that update out. So a
  mismatch after a merge asks the sender for its summary (`SummaryRequest`), at
  most once per peer per minute and once per contract per 10 s. Summary bytes
  corrected this at once; a digest corrects it at the next allowed request, or
  at the interest heartbeat. Do not loosen the limits without measuring: each
  reply is the summary the digest saved.
- A mismatch on a duplicate asks for nothing (the first copy may still be
  merging), and on a rejected delta the usual `ResyncRequest` applies.
- A rejected delta whose digest matches ours is harmless, exactly like one
  whose summary bytes match (`send_summary_back_on_rejection_and_check_match`).
  Without that, three of them switch the contract to full-state broadcasts.
- Counters: `sent_delta_digest`, `rx_digest_match`, `rx_digest_mismatch`,
  `rx_digest_asked`, on the `update_propagation_summary digest` INFO line.

## Event emission review (targeted vs fan-out)

**When reviewing (or writing) ANY code that emits a `NodeEvent`, you MUST
explicitly verify two things and note them in the review:**

```
1. WHICH peers receive this event?
   → Targeted   → SyncStateToPeer { target }  (exactly one peer)
   → Fan-out    → BroadcastStateChange        (ALL subscribers of the key)
   Name the actual recipient set out loud. "It syncs the peer" is not a
   review — "it fans out to every subscriber of the contract" is.

2. Does the code COMMENT match the actual dispatch path?
   → A comment that describes the INTENDED effect ("sends state only to
     peers with stale summaries") while the code takes the fan-out path is
     a review failure, not a nit. Comments on event-emission sites MUST
     name the concrete dispatch behavior (targeted address / all
     subscribers), NOT the wished-for outcome.
```

**Why this is a mandatory checklist item.** #3791 was a six-week-old
regression where the summary-mismatch handler emitted
`BroadcastStateChange` (all-subscriber fan-out) instead of the intended
targeted `SyncStateToPeer`. A misleading comment made the wrong event look
correct on a quick read; it turned one mismatch into O(N × fan-out)
transmissions and produced 19:1–163:1 upload/download ratios in
production. The full targeted-vs-broadcast cost model is in
`docs/architecture/event-dispatch.md`.

**The trap that hid it, and how we guard against it now.** The original
regression test only covered `InterestManager` stale-peer *data* logic —
reverting the `node.rs` dispatch would have left that test green. A test
for an event-emission fix MUST exercise the actual dispatch DECISION
(which variant, which target), not just the data layer that feeds it.

```
WHEN adding or reviewing a test for an event-emission fix:
  → Does the test assert on the emitted NodeEvent variant and its
    recipient (target address vs all-subscriber fan-out)?
    → NO: it does not guard the dispatch. A data-layer-only test would
          stay green if someone reverted the emit site to a broadcast.
  → Prefer a pure builder function for the emit decision (see
    `node.rs::stale_peer_sync_event`) so the variant+target choice is
    unit-testable without a full OpManager, PLUS a source-scrape pin that
    the production loop still routes through it.
```

Pins (source-scrape / builder, fail the build on regression):
- `stale_peer_sync_event_is_targeted_not_broadcast` (node.rs) — the heal
  event is a targeted `SyncStateToPeer`, never a `BroadcastStateChange`.
- `emit_site_uses_targeted_builder` (node.rs) — the `Summaries`-arm emit
  site routes through `stale_peer_sync_event` and never names
  `BroadcastStateChange`.

## Documentation

- Architecture: `docs/architecture/operations/README.md`
- Event dispatch (targeted vs fan-out): `docs/architecture/event-dispatch.md`
- OpManager: `crates/core/src/node/op_state_manager.rs`
- Round-trip primitive: `crates/core/src/operations/op_ctx.rs`
- Orphan-wake signal: `crate::node::WaiterReply::PeerDisconnected` + `NodeEvent::TransactionOrphaned` (#4313)
