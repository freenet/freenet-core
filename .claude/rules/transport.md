---
paths:
  - "crates/core/src/transport/**"
---

# Transport Module Rules

This file holds the rules, invariants and prohibitions, each with its reason. The mechanism detail behind each section is in `docs/architecture/transport/rules-reference.md` (pointers below). When a change alters a mechanism or a rule, update BOTH files in the same change, and fix whichever one is wrong when they disagree.

## Cryptographic Rules

### WHEN handling encryption

```
Handshake phase:
  → USE: X25519 key exchange + ChaCha20Poly1305
  → Keys: Ephemeral X25519 keypair per connection
  → Refuse a non-contributory (all-zero) X25519 shared secret when deriving
    a key from a peer's ephemeral key (crypto.rs `decrypt`,
    quic/hybrid_kx.rs), RFC 7748 6.1

Data phase:
  → USE: AES-128-GCM for all data packets
  → Nonces: Counter-based (4-byte random prefix + 8-byte atomic counter)
  → NEVER reuse (key, nonce) pair
```

### WHEN generating keys

```
Static node keys:
  → Generated once per node lifetime
  → Stored in configuration directory
  → 32-byte X25519 keypair

Session keys:
  → Generated per connection during handshake
  → 16-byte AES-128 keys
  → Independent keys for each direction
  → Cleared on connection close
```

### WHEN handling decryption failures

```
→ Drop packet silently (may be malicious)
→ Log at debug level
→ Do NOT propagate error to caller
→ Do NOT disconnect (could be transient), however many fail
→ Do NOT refresh the idle timer: only an authenticated packet is evidence
  the remote is alive; the idle timeout ends a session that has none
```

## Congestion Control Rules

### WHEN using LEDBAT++

```
Key constants (do not change without understanding impact):
  TARGET: 60ms (queuing delay threshold)
  SLOWDOWN_REDUCTION_FACTOR: 4 (cwnd drops to 25%)
  SLOWDOWN_INTERVAL: 9x slowdown duration

MUST:
  - Exit slow start at 75% of TARGET (45ms)
  - Cap multiplicative decrease at -W/2 per RTT
  - Implement periodic slowdown for fairness
```

### WHEN configuring bandwidth

```
Per-connection mode (gateways and hosted nodes by default, or explicit `total-bandwidth-limit = 0` / explicit `bandwidth-limit`):
  → Each connection is paced independently; no node-wide cap
  → Default: 10 Mbps (1,250,000 bytes/sec); see DEFAULT_RATE_BYTES_PER_SEC in fixed_rate/controller.rs
  → bandwidth-limit caps each connection's rate (unset by default)

Global pool mode (default on regular peers at 1 MB/s per #6045; can be toggled live via LiveBandwidthControl / POST /v{1,2}/config/bandwidth-limit):
  → total-bandwidth-limit defaults to DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT (1 MB/s) on non-gateway, non-hosted peers unless bandwidth-limit is set; gateways and `--hosted-mode` servers default to unlimited; 0 explicitly disables the cap (persisted as total_bandwidth_limit = 0 and clearing bandwidth_limit when choosing "Unlimited" in the dashboard)
  → Formula: rate = max(total/connections, min_per_connection)
  → min_per_connection prevents starvation; clamped to the total
  → total-bandwidth-limit is ALSO a node-wide egress cap (egress_cap.rs)
  → GlobalBandwidthManager is always constructed so live toggles can transition
    between unlimited (total == 0) and capped (total > 0) without restarting
```

### Node-wide egress cap (#5940 decision 3)

- `DemuxSocket` holds a shared `EgressCap` whenever `global_bandwidth` is present, starting disabled (`rate == 0`) when uncapped so the local dashboard can toggle a cap live (#6375); when disabled, `egress_cap()` returns `None` after one relaxed atomic load, and `SendPacer::is_active()` short-circuits the uncapped QUIC write path with a single atomic load (when `bandwidth_limit` is `None`). Only stream fragment tasks WAIT for it (`outbound_stream.rs::capped_attempt`); all else is charged once sent, into debt.
- Live cap updates go through `LiveBandwidthControl` (`transport/live_bandwidth.rs`): `persist_lock` serializes `config.toml` writes outside the lightweight `egress_cap` lock; `persist_total_bandwidth_limit` writes `total_bandwidth_limit = 0` for Unlimited and strips `bandwidth_limit`/`bandwidth-limit`, and `set_limit` calls `GlobalBandwidthManager::clear_per_connection_limit()` (masked via `mask_bandwidth_limit` on UDP init and `QuicRateLimit`, and a single `Acquire` load of `is_per_connection_limit_cleared()` on UDP rate updates) so selecting Unlimited never reactivates an older per-connection limit live or across restarts (#6045); `EgressCap::set_rate` serializes rate changes with `rate_change_lock`, rescales `empty_at_ns` before publishing `rate_bytes_per_sec` with `Release` ordering, brackets `rate_bytes_per_sec` publication and retransmit-state resets with an even/odd `rate_epoch` seqlock (`load_rate_and_epoch()`) for retransmit admission, and wakes queued waiters via `AdmissionQueue::wake_all()` when disabling or raising the cap. `POST /v{1,2}/config/bandwidth-limit` enforces loopback-only access, rejects hosted mode, requires `Content-Type: application/json`, and requires exact same-origin (`scheme`, `host`, `port`).
- NEVER add a wait to the listener loop, handshake tasks, keepalive, `outbound_short_message`, or anything in `PeerConnection::recv`: recv is a cancellable `select!` that changes state before it sends. The one wait on another task's queue in the listener loop is its hand-over to the event loop's `conn_events` (`hand_over_conn_event` in `p2p_protoc.rs`), which MUST keep servicing the outbound queue `rx` while it waits.
- NEVER put a reservation on the NODE cap (leaked capacity); nothing is reserved there while a sender waits, it is charged only at send. Random-race waiters starve (#6112), so waiters queue.
- Per-connection admission is IN ORDER: pay the bucket ONCE via `TokenBucket::reserve`; a reservation that would reach the stream deadline is not made (`reserve_within`). A send error after the take does NOT refund.
- Node-cap admission is IN ORDER, one queue shared by streams and QUIC (`StreamPacing::wait_for_admission` over `EgressCap::poll_admit`); admit only when the bucket holds the waiter's datagram plus one per waiter ahead.
- cwnd check and `egress_cap::try_take` run back to back with NO await before the send; a held or failed-take stream requeues AT ITS PLACE (`held_place`).
- No take ever uses an admission it does not name (`AdmissionWaiter::named`; QUIC via `HANDED_ADMISSION`, which relies on freenet-quinn 0.11.13 call order: a quinn bump MUST re-check).
- NEVER evict a waiter; none is admitted with more than `MAX_ADMISSION_WAKERS` ahead (`a_waiter_past_the_count_bound_is_not_admitted_by_a_large_burst`).
- `StreamPacing` checks the gap BEFORE every take, after every sleep and every cwnd-wait poll; at `PACED_WAIT_DEADLINE` the stream fails stream-scoped, flight released (first fragment too).
- Unpaced debt is capped at `DEBT_LIMIT`. `poll_admit` is `Ready` exactly when `try_take` would succeed (`admits`) and takes nothing.
- Every take is at most one datagram within the burst (QUIC: one segment per transmit, debug-asserted); the node sends at most burst + rate x interval + bytes forgiven.
- A deadline death signals `StreamSendOutcome::EgressAbandoned`, not `Dropped`; every consumer treats anything but `Delivered` as not delivered; keep it that way when adding a variant (#6143). The PUT loopback relay's verdict (`loopback_stream_verdict`) takes no action on `EgressAbandoned` (only `Dropped` ends the attempt against the hop): a local deadline says nothing against the hop, so the attempt waits for its reply or stall watchdog.
- The QUIC endpoint MUST run on the cap's clock. Tests assert on per-cap `EgressCap::stats()`, never the global counters.

Mechanism detail: docs/architecture/transport/rules-reference.md § Node-wide egress cap (#5940 decision 3)

### Retransmit cap (legacy UDP, #6147)

- Resends and probes go through `EgressCap::admit_retransmit` with NO await and NO lock (atomics only, with a short `rate_epoch` seqlock spin only during rare live `set_rate` updates; nothing under the `sent_tracker` lock takes a lock). Nothing retransmitted is forgiven; abandonment never asks the cap.
- A refused RTO resend leaves state UNCHANGED. Do NOT remove the deferral limit `RETX_DEFER_LIMIT_RTOS`: without it a packet is never abandoned and pins flight (#4345).
- Book a slot only on share refusals, NOT bucket refusals (`share_waiters_wake_once_per_slot_whatever_their_number`).

Mechanism detail: docs/architecture/transport/rules-reference.md § Retransmit cap (legacy UDP, #6147)

### WHEN modifying congestion control

```
BEFORE changing LEDBAT++ parameters:
  1. Understand RFC 6817 and draft-irtf-iccrg-ledbat-plus-plus
  2. Test at multiple RTT values (10ms, 50ms, 100ms, 200ms)
  3. Test inter-flow fairness (2+ concurrent connections)
  4. Document reasoning in commit message
```

### Flight-size release invariant (issue #4345)

- Charge-side invariant (issue #5852): `on_send_with_token` MUST run immediately before `report_sent_tagged`, outside `sent_tracker.lock()`, with no `.await` between them, and only after `socket.send_to` / `send_to_paced` succeeds (both `packet_sending_paced` and `UdpSender::send_tracked`). Never pre-charge before serialization or `send_to`.
- Flight size has THREE release paths: ACK, ABANDON (`release_flightsize`), STREAM ABORT (`release_aborted_stream_flightsize` via `SentPacketTracker::drop_stream`). A stream with no ACKs must not pin flight at cwnd.
- Each in-flight packet is released EXACTLY ONCE: each path REMOVES it from `pending_receipts`.
- `on_timeout()` MUST NOT change flight size. Do NOT reintroduce a decrement-on-RTO + re-add-on-resend pair (net-zero, never drains a never-ACKed packet).
- `get_resend` KEEPS the packet in `pending_receipts` so a concurrent `drop_stream` sees it.
- Resend re-registration MUST use `refresh_sent_packet` (update-only), NOT `report_sent_packet` (resurrects a released packet).
- Retransmissions MUST stay bounded; never make retransmit infinite.

Mechanism detail: docs/architecture/transport/rules-reference.md § Flight-size release invariant (issue #4345)

### RTO backoff: once per round, reset on ACK (#5795)

```
SentPacketTracker::rto_backoff doubles at most ONCE per round:
  → the first RTO expiry doubles it and sets backoff_round_end_nanos =
    now + (new) effective RTO;
  → other packets timing out before that are retransmitted WITHOUT
    doubling again (RFC 6298 has one timer per connection; a burst of
    losses is one expiry);
  → any ACK that resets rto_backoff to 1 also resets
    backoff_round_end_nanos to 0, so the next outage backs off at once.

DO NOT go back to doubling per lost packet: a 10-packet burst then hits
the 60 s cap immediately and the rest of the burst stalls for minutes.
That was masked until #5795 by the ack-only NoOp chatter, which reset
the backoff every ~200 ms. DO NOT reset rto_backoff without also
clearing the round end: a stale round end (up to 60 s ahead) turns the
next outage into a base-RTO retransmit burst that exhausts
MAX_PACKET_RETRANSMITS in seconds.
```

### Shadow per-peer RTT registry (issue #4074, Phases 1 + 1.5)

- Observation only; see the "NEVER read" rule under Phase 1.6. A new periodic emitter goes in `telemetry::PERIODIC_EVENT_TYPES` only if a fixed timer bounds it (#6001).
- Reference-ping is opt-in (`telemetry.reference-ping-enabled`, default `false`); dev machines and integration tests MUST leave it off (DNS traffic perturbs timing tests).

Mechanism detail: docs/architecture/transport/rules-reference.md § Shadow per-peer RTT registry (issue #4074, Phases 1 + 1.5)

### Transport-redesign baseline telemetry (`transport_snapshot`)

- Observation only (single relaxed atomics on the hot path). `CONN_RTT_REGISTRY` is read only by telemetry, NEVER by the data path.
- Declare each label set once in a `labelled_counters!` list (a new variant needs a snapshot field). The never-reset OTel twin must NOT observe the period counters.
- `observed_addr_*` counts only, never the address.
- `inbound_concurrency_*` may justify LOWERING `MAX_UNI_STREAMS`, NEVER raising it; keep its counts under ONE mutex.
- Phase D's gate reads the SUM of `connect_native_fallback_connected_{joiner,acceptor}`, not the rescue counter (`op_ctx_task::native_path_failed`).
- Pass the real `DisconnectReason`; `Pruned` only for local topology management.

Mechanism detail: docs/architecture/transport/rules-reference.md § Transport-redesign baseline telemetry (`transport_snapshot`)

### Release census (`join_versions`, #5940)

- Emit only when telemetry is on. `gateway_joins` counts at `complete_gateway_handshake` success, NEVER at intro receipt (spoofable).
- Labels stay in fixed arrays; no keys, no addresses; in `gateway_joins` (not neighbours) counts 1 to 4 report as `"<5"`; zero counts omitted in both maps.

Mechanism detail: docs/architecture/transport/rules-reference.md § Release census (`join_versions`, #5940)

### Dashboard bandwidth sampler (#5152)

`node/p2p_impl.rs` runs a single coalesced 1 Hz task
(`telemetry_and_bandwidth_sampler`, registered with `BackgroundTaskMonitor`)
that always drives `transport/bandwidth_history.rs` (reading
`TRANSPORT_METRICS.cumulative_bytes_sent/received` into a fixed-size,
one-minute rate buffer for the local dashboard's Data Transfer chart) and
feeds per-node persisted daily/monthly totals (`transport/transfer_totals.rs`,
`SharedTransferTotals`) via a `Weak` handle so node teardown drops the store
cleanly. When telemetry is enabled outside test environments, the same 1 Hz
loop also ticks the three shadow telemetry aggregators (`RttAggregator`,
`DemandAggregator`, `OutboundClassAggregator`). `SharedTransferTotals` skips
`Local::now()` wall-clock lookups while counters are idle (except once per
`PRUNE_INTERVAL`) and flushes atomically to `transfer_totals.json` in the
node's data directory via `spawn_blocking` serialized by `io_lock` and tracked
under `FlushSlot` so shutdown drains any in-flight flush without blocking
Tokio workers. Neither the bandwidth history nor `SharedTransferTotals` emits
telemetry or is read on the data path. The history (`BANDWIDTH_HISTORY`) is
process-global like the counters, so several nodes in one test process share
it: `MIN_SAMPLE_SPACING` and reading the counters under the history lock keep
two samplers from double-counting or wiping the series.

### Shadow demand / queue / OS-counter / class telemetry (Phase 1.6)

- `record_outbound` is the only Phase 1.6 hot-path hook: one relaxed atomic add, no allocation, lock or blocking. The broadcast-queue gauge updates under its own lock.
- `shadow_iface_tx` is opt-in (`telemetry.iface-tx-enabled`).

```
NEVER read SHADOW_RTT_REGISTRY, cross_connection_median_inflation,
the reference_ping stats, OR the Phase 1.6 shadow_demand counters /
broadcast-depth gauge / registered bandwidth handle from the
production data path (rate limiter, retry, congestion control). The
hot path only WRITES the cheap class counters; all reads happen in
the aggregator tasks. They exist only for the staged rollout in
#4074:
  Phases 1, 1.5, 1.6 → observation only
  Phase 2 → shadow controller, still no behaviour change
  Phase 3 → opt-in flag
  Phase 4 → default switch only after Phase 3 shows improvement
```

Mechanism detail: docs/architecture/transport/rules-reference.md § Shadow demand / queue / OS-counter / class telemetry (Phase 1.6)

## Connection Lifecycle Rules

### WHEN establishing connections

- Gateway intros from unknown addresses (`connection_handler.rs`, `GW_*` constants): shorter than a real intro dropped free; a global decrypt bucket (400/s, burst 100) before any X25519; a group (IPv4 address, IPv6 /64; test builds count a loopback or unspecified sender per socket address, as `punch::Destination` does, so a simulation is not one group) that has caused 32 decrypts in 10 s is demoted: it takes a decrypt token only while the bucket is at least half full (and below that one per second), so demotion never stops a group entirely; demotion does not touch the restart ramp, where an intro arriving once the window's slots are taken is refused before any token or group charge, and every group takes at most half of each window (at least one slot), so the ramp can refuse a group for the rest of a window; at most 1024 pending handshakes, where the limit evicts the oldest rather than refusing the new one (an answered restart handshake is skipped, and only if every pending one is such is the new one refused) (no per-group pending limit: a per-group eviction lands after the ack went out). A refused intro uses no ramp slot; a handshake result is matched to its handshake by `seq`. Restart intros on a gateway, and intros from an address recently refused for its version that a gateway would admit as new (no state, or a closed one, at the address), take the same path after a 1/s per-IP:port limit, and are decrypted once there (any other intro from such an address is decrypted after the same limit and a decrypt token, and if compatible clears the entry and is routed as usual); any other packet from such an address is dropped unless this node is dialling it or has a session there (a remote that only answers a dial sends no intro), and a dial that connects clears the entry; a restart handshake keeps the old session until it completes (see restart detection below); an admitted handshake records the address's 1/s restart slot, so a late copy of the join intro is dropped. Gateway ramp-up 5/s for 30s, 20/s for 2min, unlimited after, per path (native admission has its own ramp, see the native admission rules below).
- Send multiple intro packets (`NAT_TRAVERSAL_MAX_ATTEMPTS`, 3 s overall deadline), backoff 50ms->300ms->1s->5s; the first relay observes our address (`ObservedAddress`).
- A failed intro `send_to` counts as a lost datagram, NOT an abort; one-shot acks fail via `SendFailed` (#5871). NEVER map a send error to `ChannelClosed`.
- Hole-punch completion (`traverse_nat` RemoteInbound) only on a packet under this attempt's inbound session key; drop others (`handshake_unauthenticated_dropped`) WITHOUT sending. The ack wait after answering an intro (`gateway_connection`: a gateway admitting a joiner, or any peer accepting a restarted peer) follows the same rule: a 5 s deadline fixed once, other packets dropped and counted into the same counter, never extending it.
- The completing packet belongs to the new session unless it is an ack (`packet_for_session`): the remote's ack is sent once, so if it is lost or late the remote's first message completes the handshake. Return it as `completing_packet`, metered by the session, not the handshake. A failure ack fails the handshake; on the accepting side NEVER read its text as a version mismatch (anyone can send an intro, and a mismatch can trigger an update). Packets queued behind it belong to the session too: every handshake returns its channel in `InboundRemoteConnection` and the listener drains it (`into_session_sender`, intros dropped) right before registering the session. NEVER drain in the handshake task: packets arriving before the listener takes the result would be lost.
- Restart detection (all peers, not just gateways): the listener decides every intro for an established address and never passes one to the session, which never decrypts asymmetrically. An intro there is decrypted at most 1/sec per IP:port (on a gateway, also through the gateway intro bounds above; there the slot is taken only by an intro-typed packet of at least `GW_MIN_INTRO_LEN`); others are dropped. A valid one starts a handshake (#3671) while the session keeps running; the session is replaced only once the new handshake is authenticated, by a packet under the inbound key sent in its ack (as `traverse_nat` completes). Until then packets from the address are tried under that key within a budget of `RESTART_TRIAL_BURST` (16) refilling at `RESTART_TRIAL_REFILL_PER_SEC` (200/s) (one that decrypts goes to the handshake), everything else goes to the session (one pending restart costs at most 16 + 200 x 5 s trial decrypts; a replacement starts a fresh burst, so any one-second window sees at most 2 x 16 + 200 from an address), and a handshake that fails or times out leaves the session untouched. At most one restart handshake per address: a repeat of its intro (same key; joiners resend one intro unchanged) is answered with the pending handshake's ack and keeps it, a valid intro with a different key (same 1/s limit and bounds) REPLACES it and takes over its pending-count entry, and a restart a packet under its key has already reached is never replaced (a different intro then is dropped before it takes a ramp slot or key, and the pending-handshake cap evicts the oldest other handshake instead, refusing the new one if all are answered restarts); on a gateway it counts toward the pending-handshake cap. If the session ends while one is pending, or a dial to the address is refused while one is, it continues as an ordinary handshake; on a non-gateway, if that then fails, the address goes back to `RecentlyClosed` from when the session ended. The 1/s slot is taken before the decrypt and the non-gateway reconnect path never clears it (a late intro copy must not start a restart on the new session). The fast restart path answers the intro admitted in the address's 1/s slot; otherwise the session ends at the 120 s idle timeout and the peer reconnects through CONNECT.

Mechanism detail: docs/architecture/transport/rules-reference.md § WHEN establishing connections

### WHEN maintaining connections

```
Keep-alive:
  → Ping every 5 seconds initially
  → After 5 pings unanswered SINCE THE LAST AUTHENTICATED INBOUND PACKET,
    interval backs off: 10s → 15s cap (MAX_KEEPALIVE_INTERVAL). Any packet
    from the peer resets the backoff, so lost Pongs on a live link do not
    stretch it. The 15 s cap is the NAT-keepalive guarantee (#5795): do NOT
    raise it; the NoOp chatter that used to mask a 60 s cap is gone.
  → Idle timeout: 120s (RealTime), 24h (VirtualTime/simulation)
  → On idle-timeout closure, per-peer backoff is recorded to prevent
    rapid reconnection cycles to dead peers (#3252)
```

### WHEN changing receipts / acks (#5795)

- Ping / Pong are never acked. `AckConnection*` is acked on every arrival but NOT recorded for dedup; `ack_ok` answered at most ONCE per connection (else loops).
- DO NOT start data at 0 again: data starts at `FIRST_DATA_PACKET_ID` (1) so an id-0 receipt is never credited to our first data packet.
- `ShortMessage` / `StreamFragment` / `Upgrade` are acked within `ACK_CHECK_INTERVAL` and RE-ACKED on duplicate; never delivered twice inside the dedup window. DO NOT stop re-acking duplicates: the only recovery for a lost receipt.
- The dedup window is `RETAIN_TIME` and at most `MAX_TRACKED_PACKETS` ids; at the cap EVICT the oldest, NEVER refuse new ids (their receipts would be lost). A repeat past the window is processed again (a `ShortMessage` is dispatched again).
- DO NOT make ack-only NoOps tracked again (`PeerConnection::noop`), and DO NOT ack NoOps from a remote at/above `UNTRACKED_ACK_NOOP_MIN_VERSION`: restores the ack-of-ack ping-pong.
- NoOp is acked ONLY for a remote below `UNTRACKED_ACK_NOOP_MIN_VERSION` or of unknown version. Receipts that do not fit beside a payload go in separate untracked NoOps with FRESH ids.
- `report_received_receipts` emits ack-info ONLY for ids still in `pending_receipts`, so receipts for untracked ids never touch flight size.

Mechanism detail: docs/architecture/transport/rules-reference.md § WHEN changing receipts / acks (#5795)

### QUIC upgrade control message (#5940 step e1)

- `SymmetricMessagePayload::Upgrade` is bincode index 7; APPEND ONLY at both levels (`pre_upgrade_variants_keep_their_wire_bytes`). NEVER append a field to an existing variant (e1 silently ignores trailing bytes); new data goes in a new caps-gated variant.
- Send only when `may_send_upgrade(remote_version)` (unknown fails closed; the decoder ships a release first, since peers <= 0.2.147 panic on an undecodable payload). An Offer also needs `may_offer_upgrade`. A reply to a received Offer needs no gate. The floor follows the wire-gated-floor rule in docs/RELEASING.md (`QUIC_UPGRADE_SHIPPED_IN`).
- NEVER close the connection over an Upgrade message. At most one Decline per connection per `DECLINE_INTERVAL` (`DeclineGate`).
- `DeclineReason` wire values: 1 Disabled, 2 Backoff, 3 Busy, 4 NotReady; any other value is a decline with no stated reason. Append only.
- With QUIC off, send the Decline from recv's loop via `pending_decline` (cleared after the send), NOT in `process_inbound` (a cancelled send loses the Offer).
- Do NOT send Upgrade, or any new payload, on the handshake path or before the connection is acknowledged (`traverse_nat` joiner decodes with `?`).

Mechanism detail: docs/architecture/transport/rules-reference.md § QUIC upgrade control message (#5940 step e1)

### WHEN closing connections

```
Current behavior (no wire-level close message):
  → Local side: drop_connection_by_addr tears down local state and
    exits the per-connection task. No packet sent to remote.
  → Remote side: detects closure via keepalive timeout (120s idle).
  → SymmetricMessagePayload has no Close/Goodbye variant.

NOTE: The transport has no graceful close protocol. When one side
drops a connection, the remote peer must rely on the 120s idle
timeout to detect it. This is a known limitation (#3545).
```

## Rate Limiting Rules

### WHEN implementing DoS protection

```
Gateway intros from unknown addresses:
  → No per-IP limit: the global decrypt bucket and group demotion bound
    the X25519 work (see "WHEN establishing connections")
  → Why: X25519 operations are expensive
1 second minimum between decryption attempts per IP:port:
  → Only for restart intros on an established (or, on a non-gateway,
    recently closed) session and for intros from an address recently
    refused for its version
  → Cleanup: Expire entries every 60 seconds
```

### WHEN using token bucket

- `paced_rate`: `min(cc_rate, global_pool_rate)` with `total-bandwidth-limit`, else `min(cc_rate, bandwidth_limit)`, else `cc_rate`. A limit only lowers the rate, never raises it above `cc_rate` (#6047).
- The bucket's INITIAL rate (`initial_paced_rate`) fixes its capacity for the connection's life, so a `bandwidth-limit` above `cc_rate` must NOT raise it (#3702). Only stream fragments draw on the bucket.
- A `total-bandwidth-limit` of 0 explicitly disables the cap for BOTH transports; omitted `total-bandwidth-limit` defaults to 1 MB/s (`DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT`) on regular peers (unless `bandwidth-limit` is set) and stays uncapped on gateways and `--hosted-mode` servers (`a_total_of_zero_paces_neither_transport`, #6045).
- A configured `bandwidth-limit` is raised to `MIN_BANDWIDTH_LIMIT` (64 KiB/s): near the receiver's age-limit rate long streams fail. `total-bandwidth-limit` has no such floor.
- QUIC window cap (`recycle::CappedCubic`): window = min(Cubic, max(rate x RTT, `window_floor`)); `window_floor` = 2401 B (two datagrams + 1 byte; quinn refuses a send at in_flight + bytes >= window, so 2400 would admit one datagram), NEVER lower. No limit or before the first ack = Cubic's window.
- QUIC path pacer (`LimitPacer`): NOT the UDP stream bucket (FixedRate would pace QUIC below a higher limit). One-packet Shorts and control frames are not charged.
- A pacer write uses `reserve_within` bounded by the send's current deadline (`SendProgress::time_left`, not the connection window); a refusal ends the send `NotOpened(Paced)` / `Failed(Paced)`.
- A pacer refusal is never a stall-count timeout and a pacer wait is NOT progress: a dark paced path still goes suspect (`pacer_refusals_never_count_and_a_dark_paced_path_still_closes`).
- A message the pacer refused that UDP then sent is charged to the pacer as debt, bounded by `FALLBACK_DEBT`.
- Reserve BEFORE sending; block if insufficient.

Mechanism detail: docs/architecture/transport/rules-reference.md § WHEN using token bucket

### WHEN admitting native joiners at a gateway (#5940, A7b; on since the floor release, `GATEWAY_NATIVE_ADMISSION`)

- A joiner is charged against the QUIC path cap from admission (`JoinerCharge`), and outbound/peer-to-peer native setups acquire a `QuicPathPermit` via `QuicPolicy::admit_native`. Do not add a parallel counter: upgraded paths, native setups, and gateway joiners share ONE unit total in `QuicPathPermits`.
- Joiners together hold at most 1/`JOINER_SHARE_DIVISOR` of the units; the join window counts from the hub queueing the join.
- Until the hub attaches the cap (`attach_joiner_cap`) every attempt is ignored: fails closed.
- Order in `EndpointCore::accept_attempt` and `admit`: an attempt with an active `QuicPeerPermit` routes to `Allowed`, while any other source (including allow-set entries without an active `QuicPeerPermit`, such as rejoins, overlapping join dials, outbound peers, or established server connections whose `QuicPeerPermit` already dropped) falls through to `admit` when admission is on; inside `admit`: Retry, per-address, global bucket, native restart ramp, THEN cap charge, THEN allow-set; a refusal drops the ticket and charge (`with_admission_off_no_joiner_is_charged`).
- Gateway restart join ramp (`transport::ramp`, 5/s for 30 s, 20/s to 2 min, then none): in `admit` the native ramp is checked after the global bucket and the bucket is charged only once it accepts (`the_ramp_is_checked_after_the_bucket`); the UDP path and native admission each have their OWN `RestartRamp`, not a shared budget, because UDP intros are not validated when they take a slot and would starve validated native joins. UDP's starts when its listener is built; native's starts at bind and is reused by every rebuilt endpoint (never build a new one per endpoint). A gateway admitting on both paths can admit up to 2x the ramp (10/s, then 40/s). A native ramp refusal is `Refusal::ThrottledRamp` (`quic_gateway_admission_throttled_ramp`) and starts the joiner's 600 s native cooldown (`GATEWAY_NATIVE_FAILURE_COOLDOWN`), so native adoption can be delayed by up to 10 min after a restart; the fallback UDP join spends UDP's ramp.
- Unpromoted joiners share one slice of the ingress queue (`QUIC_INGRESS_JOINER_DATAGRAMS`), not per-source or per-IP; record the slot per datagram (`joiner_slot`). When an address holds both a joiner mark and an established (non-joiner) source permit (`permits > marks`), it keeps its established share so established traffic is not throttled to the joiner pool or charged to `joiner_queued`.
- Never `std::mem::forget` a charge or a mark: a leaked charge shrinks the cap for the process life.

Mechanism detail: docs/architecture/transport/rules-reference.md § WHEN admitting native joiners at a gateway (#5940, A7b; on since the floor release, `GATEWAY_NATIVE_ADMISSION`)

### WHEN a joiner dials a gateway natively (#5940, phase B; on since the floor release, `GATEWAY_NATIVE_JOIN_PERCENT`)

- The joiner alone decides, in the handshake driver (`plan_gateway_join`); not in the connect op or event loop.
- Fallback and cooldown are gated on `breaker::udp_fallback()`: while `true`, a failed native join falls back immediately to the ordinary UDP dial and starts that gateway's own cooldown (`GATEWAY_NATIVE_FAILURE_COOLDOWN`, 600 s) ONLY when UDP fallback succeeds (if UDP also fails on the wire, no cooldown is recorded and any stale cooldown is cleared), and a failed wire-level UDP dial during `LegacyCoolingDown` clears the cooldown so the next join retries QUIC native immediately (local non-wire failures, `ConnectQueueFull` or an already-exhausted join budget, preserve any existing cooldown); when `breaker::udp_fallback()` is `false`, `plan_gateway_join` never returns `LegacyCoolingDown`, `record_gateway_join` (and `gateway_link_closed`) never enter cooldown, and a failed native gateway join fails directly without dialling UDP.
- `setup::join_native` is always the client and never punches; count its ends as `gateway_native_join_*`, never `connect_native_setup_*`.
- A gateway hands a completed native join to the node (`QuicUpgrades::hand_off_join`): a full queue or no node closes it (`quic_gateway_admission_handoff_full`), and so does a join that finished after an endpoint rebuild replaced its stack (`stack_gone`). Every stack the listener builds, the first and each rebuilt one, gets the same hand-off. The handed-over connection holds the joiner's charge until the node promotes it under the proven key (`set_peer_identity` calls `JoinerCharge::promote`) and drops it with the connection; never leak it. Do not mark a gateway in the index before it runs a release with this hand-off: an older gateway closes a completed join after the Hello, and a joiner whose setup succeeded has no fallback.
- The zombie sweep keeps an unpromoted transport its remote still uses (a request within 90 s), up to `link_use_exempt_global_cap` = `max_connections / 2` across all remotes and 2 per IP. A transport whose remote sent a ConnectRequest in the last 120 s (`CONNECT_REQUEST_PROTECTION`) is spared from the global cap, bounded to half the cap so links in use keep the rest. The cap applies to every node, not only gateways. A cap eviction closes a native transport with CONNECTION_CLOSE; a legacy UDP transport has no close message.
- The node binds a native join to its proven key WITHOUT promoting it (`connection_lifecycle::accept_native_join`): the connect op promotes it at ConnectPeer, and a ConnectRequest naming another key closes it. Never pass a native join to `handle_successful_connection` with `Some(peer)` (on a gateway that promotes it into the ring before CONNECT accepts it). A proven native join skips the UDP survivor rule (a newer native join for the same key replaces the older; one beside a UDP entry is held, `hold_native`), and one that sends no request within `NATIVE_JOIN_REQUEST_WITHIN` (5 s, a one-shot timer: the zombie sweep's 30 s tick is too coarse) is closed unless this node promoted it.

Mechanism detail: docs/architecture/transport/rules-reference.md § WHEN a joiner dials a gateway natively (#5940, phase B; on since the floor release, `GATEWAY_NATIVE_JOIN_PERCENT`)

## Backoff, Jitter, and Recovery Rules

### WHEN implementing retry/backoff

```
All retry/backoff loops MUST apply random jitter:
  → At least ±20% of the interval
  → WHY: Prevents thundering herd after gateway restart (all peers reconnect simultaneously)

Backoff sleeps MUST be interruptible:
  → Use tokio::select! to race sleep against cancellation signal (Notify, CancellationToken)
  → Plain tokio::time::sleep() in retry loop is PROHIBITED unless <1s
  → WHY: Uninterruptible sleeps prevent recovery when conditions change (e.g., isolation cleared)
```

### WHEN node has zero connections

```
MUST have an explicit gateway re-bootstrap path:
  → Cannot depend on routing through existing connections (there are none)
  → Direct gateway contact must be a fallback

WHY: Normal recovery mechanisms (acquire_new) route through existing connections.
With zero connections, the node gets stuck permanently.
```

### WHEN sending critical control messages (ReadyState, etc.)

```
Single fire-and-forget UDP sends for state that affects routing decisions are PROHIBITED.

MUST:
  → Implement retry with backoff for critical control messages
  → Consider optimistic timeout (e.g., treat peer as ready after N seconds even without ACK)

WHY: In lossy environments, a single lost packet can permanently prevent a peer
from being seen as ready. ReadyState bug required re-broadcast every 30s + 60s fallback.
```

## Socket Abstraction Rules

### WHEN writing socket code

```
NEVER use: tokio::net::UdpSocket directly in crates/core
ALWAYS use: Socket trait (crates/core/src/transport.rs)

Why: Enables SimulationSocket for deterministic testing
```

#### Exception: `DefaultSocket` for non-peer-to-peer external probes

There is one documented exception, used by `transport/reference_ping.rs`:
the `DefaultSocket` type alias in `transport.rs` resolves to
`tokio::net::UdpSocket`, but referring to it by the alias keeps the
rule-lint check on the literal `tokio::net::UdpSocket` path satisfied
without re-introducing the raw path. The reference-ping probe uses
`DefaultSocket` deliberately to call the **inherent** `UdpSocket`
methods (NOT the `Socket` trait impl), because the trait's `send_to`
calls `TRANSPORT_METRICS.record_packet_sent` — which would pollute the
per-peer dashboard LRU with the reference target IP (`1.1.1.1:53` by
default), occupying one of the `MAX_TRACKED_PEERS = 256` slots
permanently.

`DefaultSocket` is acceptable ONLY for:
- Out-of-band probes whose target is not a Freenet peer (so the
  `SimulationSocket` substitution is meaningless).
- Code that explicitly needs to skip the trait's metering /
  buffer-tuning / dual-stack setup.

For ALL peer-to-peer transport code paths, continue using the
`Socket` trait so the simulation harness can substitute
`SimulationSocket`. If you are tempted to add another `DefaultSocket`
use site, justify it in a load-bearing comment at the call site and
update this section.

#### Inbound packets pass through `DemuxSocket`

- `DemuxSocket` (`transport/demux.rs`) splits by first byte: `0x01`/`0x02` pass, `0xC0` bit set is QUIC-shaped, rest dropped. Exact ONLY with QUIC bit greasing (RFC 9287) off.
- The listener stays the ONLY reader of the UDP socket; never add a second QUIC reader (`enable_quic_ingress` queue exists for that).
- Fill the ingress queue with `try_reserve`, never a waiting send, so a slow endpoint cannot stall the listener; keep `QUIC_INGRESS_QUEUE_BYTES` in `declared_cache_ceiling`.
- Queue only allow-set sources (`allow_quic_source`) so probers get no QUIC reply; per-source cap and `QUIC_INGRESS_QUIET_RESERVE` keep one source from starving others; native joiners use `QUIC_INGRESS_JOINER_DATAGRAMS`, never the reserve.
- `QuicSourcePermit` keeps an address allowed; set capped at `QUIC_ALLOWED_SOURCES_MAX`; `allow_existing_quic_source` only for an address allowed now, so `accept` cannot resurrect a dropped one. The endpoint holds one permit per connection until quinn reports it closed, with no time bound.
- Gateway native admission (`quic/admission.rs`, #5940 A7b) is ON since the floor release (`GATEWAY_NATIVE_ADMISSION` true, no runtime kill switch): call `enable_gateway_admission` ONLY inside `admission::enabled_at` (`the_node_enables_admission_only_behind_the_switch`). EVERY gateway configured `prefer` admits from release day, in the index or not (a `shadow` or `off` gateway does not: native joins carry data, `shadow` keeps data on UDP; `admit_native_joins_if_on` takes the mode from `quic_policy`): `enabled_at` reads only `is_gateway` and the constant, and no gateway reads its own `GatewayConfig.native`. The index mark only steers which gateways default joiners dial natively. Operator lever for a quinn advisory: `transport-quic = "off"` on that gateway (no QUIC endpoint is built), available only while `breaker::UDP_FALLBACK` is true.
- `EndpointCore::accept_attempt`: checks `expected_clients.hold` before `sources.allow_existing`, so an attempt with an active `QuicPeerPermit` routes to `EndpointAttempt::Allowed`; otherwise (not on the allow-set, or on the allow-set with no active `QuicPeerPermit`, such as an existing native join, an overlapping second join dial, an outbound connection, or an established server connection whose `QuicPeerPermit` already dropped, including `Session::build_path` clearing `Attempt::allow`), with gateway admission on, the attempt falls through to `admit` without bumping `sources.allowed`: Retry first, then rate limits, then charge the joiner to the path cap (`try_acquire_joiner`), then `allow_joiner`. A ticket dropped before handshake MUST be `refunded`; a panicking join is counted, never kills `quic_gateway_joins`.
- The listener calls `RecvErrorTracker::on_success` for `Diverted` datagrams too (`Socket::recv_classified`), or diverted QUIC traffic would end it.
- The wrapper charges outbound to the egress cap; a new send site must not wait unless it is a pacing point.

Mechanism detail: docs/architecture/transport/rules-reference.md § Inbound packets pass through `DemuxSocket`

#### QUIC endpoint (`transport/quic.rs`, #5940 step c2)

Modes and config
- The `transport-quic` default (`QuicMode::default_mode`) is read, NEVER written to config.toml, so unset nodes follow their release (default-off release = kill switch).
- An unknown `transport-quic` value is off with a warning, NEVER an error: a crash-loop rollback must start with a later release's value. `off` is deprecated (WARN).
- Emergency stop (RELEASING.md): `QUIC_DATA_RAMP_START = None` plus default mode back to shadow (Linux/macOS) / off; edit `QuicMode::default_mode` and `the_default_mode_is_prefer`. It does not reach a node that ever ran with `--transport-quic` or `FREENET_TRANSPORT_QUIC` (that value is saved to config.toml).
- `shadow`/`prefer` start with an EMPTY allow-set until an upgrade adds a peer; a failed endpoint build runs QUIC off.
- `quic-max-paths` is stored as text (`lenient_count`); a bad value is ignored, never stops the node.

Upgrade state machine (`quic/upgrade/machine.rs`)
- `UpgradeMachine::step` does NO I/O and reads NO clock (`now` from TimeSource, `sample` from GlobalRng).
- Only the higher key (server) offers; roles come only from `Event::Promoted`; equal keys = Off.
- `allow_peer` runs BEFORE the Offer, then the caller reports `Event::OfferSent`; at the path limit the server does not offer and is not charged.
- Frames for another attempt id change nothing; repeated/older Offers get no reply; a client never tears a path down for an Offer; a server receiving one records `role_conflict`.
- Backoff uses `ExponentialBackoff`, NOT `TrackedBackoff` (reads the clock); a longer pending backoff is never shortened; only a path lasting `STABLE_PATH` clears the failure count.
- `SessionEnded` takes normal backoff unless already charged (never twice); endpoint Down charges nothing; session-end shut-off closes with `SESSION_ENDED` (6), others DOWNGRADE.
- Disabled and an unknown decline reason take the NORMAL backoff. Busy/NotReady/Backoff declines and a full allow-set are uncharged; failures (close codes, lost connection, idle, deadline) mean fallback + backoff, NEVER a permanent downgrade. Codes 9/10 are native-only.
- Off is FINAL for the session: no re-offer, no charge except from a session end.
- `BackoffSeed` (`backoff_seed` after `SessionEnded`, taken by `Promoted`) carries backoff across replaced sessions; clamp `retry_at` (`SEED_WAIT_MAX`, `BACKOFF_MAX`).
- Caller contracts: report `OfferSent` before any reply; end/file any older session for the key BEFORE `Promoted` on the new one and never let an older seed replace a newer; use the listener's clock clone (not `RealTime::new()`); give both machines the session's lifetime.
- Pin: `negotiation_floor_stays_above_every_release_that_ignores_an_offer` (`QUIC_UPGRADE_NEGOTIATES_IN` must not go to 0.2.152 or below).

Data slice (`upgrade/slice.rs`)
- The `bucket` hash is pinned by a test vector; do not change it. `QUIC_DATA_RAMP_START` (`upgrade/policy.rs`) is set in its own reviewed PR at publish time and left set; only an emergency stop resets it to `None`.
- `QuicPolicy::own_caps` gives `caps::DATA` only for `prefer` and a pair in the slice.
- `quic-data-percent` replaces the ramp on one node, only `prefer` uses it; a value that is not a whole number 0-100 reads as unset, with a WARN when QUIC is on.
- A path carries data ONLY with both bits; the peer's bit is held in `State::Active` for that attempt. Accepting inbound data is set at build from the own bit alone (peer's first stream can overtake its bit); a data send without both bits is a debug assertion (`QuicPath::send_data`). Offer caps stay 0.
- `RECYCLE_FOR_DATA` (7) recycle applies only to paths without the bit, to peers advertising `caps::RECYCLES`, at most once per flip; it is NOT a fault, backoff, fallback or DOWNGRADE. Set the bit only when data-capable.
- QUIC inbound must NEVER write `last_received_nanos`/`last_inbound_nanos` (keepalive and idle timeout stay UDP-only); `quic_receipt_nanos` is written ONLY by `watch_acknowledgements` once established, and only `identity::key_holder` reads `ReceiptStamp`.

Upgrade telemetry
- `Session::count` matches every `Outcome`; `QuicUpgradeOutcome` is full at 32, so new counts need their own labelled set.
- `quic_close_received_<label>`: `unknown_code` is ALWAYS the last slot; new codes go before it.
- `quic_churned_fallback_*` is a separate prefix so `quic_fallback_*` sums exclude it; `FALLBACK_CHURN_WINDOW` must outlast a UDP idle timeout (`the_churn_window_outlasts_a_udp_idle_timeout`).
- Record each data count where the path decides it, into `QuicPathStats` and `QuicDataCounters` together; tests never read the global `TRANSPORT_METRICS`. No key may share a family prefix (`no_key_is_under_another_family`).
- Shadow = total minus carried loss is recorded in one `record_path_loss` call under one lock (bug-prevention exception).
- `PathReport::report` also feeds each tick's sent/lost packets and smoothed RTT, per peer, into the node's `ring::link_quality::LinkQuality` (`QuicSettings::link_quality`, per node, never the process-global metrics, so simulations stay separate). The final report is stamped with the last tick's time. Routing and topology read it (ring.md, "PACKET LOSS"); a change to what `PathStats` counts changes routing.
- The dark-path rule closes ONLY data-carrying paths with no UDP session; others only count (`a_path_without_data_is_not_closed_by_a_dark_spell`).

Upgrade driver (`quic/upgrade/driver.rs`)
- With QUIC off there must be no task, select arm or GlobalRng draw. `recv` only `try_send`s Upgrades to the connection's task; no negotiation inside `recv`.
- `Promoted` is stepped from `set_peer_identity` on Set/Same ONLY. Ending an older session uses its lock (never held across an await); compare and write are one step in `by_key.entry()`. Lock order: `by_key` shard, then session state; never the reverse.
- Only an attempt that returned a Retry token takes the live slot (`Session::on_incoming`); an attempt with no slot is ignored BEFORE that check. `RETRY_TOKEN_LIFETIME` must stay above `CONNECT_TIMEOUT`; a token proves return-routability only, the key pin still applies. Any other connection closes with DOWNGRADE.
- Ending a session removes its route/by-key entry only if its own, also on driver panic. `admit()` `Ok` does not prove the endpoint is up; `QuicPathPermits` release on drop.

QuicSocket / config
- `QuicSocket::receive` reads the ingress queue only and NEVER returns an error (quinn's driver stops on one). Send: with a cap `try_take` first (short -> WouldBlock, nothing charged; socket WouldBlock returns the take); other send errors are counted and reported as sent. `UdpPoller` is Ready only if the socket can send AND `poll_admit(1200)`.
- `config.rs` pins every quinn/rustls value. Must hold: `grease_quic_bit(false)` (demux depends on it), version 1, key exchange groups X25519MLKEM768 first then ring's classical groups (`hybrid_kx.rs`; keep the classical ones while older releases exist, and never add aws-lc-rs for it), MTU 1200, no MTU discovery/GSO/migration/NEW_TOKEN (Retry only), one ALPN per attempt (`freenet-quic/1` upgrade, `/2` native), Cubic behind `recycle::loss_gate::LossGate`, or behind `recycle::floor_gate::FloorGate` on the connections `quic-floor-gate-percent` selects (`without_loss_gate` is test-only).
- Reset, token and CID keys come from OS entropy, NEVER GlobalRng; quinn's `rng_seed` and CID nonces stay on GlobalRng. CIDs (`quic/cid.rs`) carry a keyed BLAKE3 MAC; do not use quinn's hashed generator (spoofable).
- `accept` never awaits the handshake (`QuicIncoming::establish`); QUIC integration tests use the `bounded` watchdog.

QUIC loss gate (`quic/recycle/loss_gate.rs`)
- Min RTT is NEVER forgotten (a windowed minimum makes the gate's own queue the baseline). Do NOT raise the queue threshold, add a cap or a windowed min RTT without lab cells for jitter, AQM and shallow queues (#6185, #6183): each was tried and broke one.

QUIC FloorGate (`quic/recycle/floor_gate.rs`, #6641)
- Chosen per connection by each end for its own sending (`recycle::floor_selected`: BLAKE3 of own key and remote address, `quic-floor-gate-percent`, default `floor_gate::DEFAULT_ROLLOUT_PERCENT` 10). 0 is the off switch and runs the loss gate everywhere, not plain Cubic. Unset is the default; a value that is not a whole number 0-100 reads as 0 (off) with one WARN per process, never as on.
- A round is empty only when its median is within thr of the lowest round median of the last 10 s AND within `LONG_SLACK` (10 ms) of the lowest round median ever judged on the connection. The 10 s minimum keeps jitter from reading as a queue; the never-forgotten one stops a queue that builds and stays flat, however long, from becoming the baseline (`a_queue_that_builds_and_stays_flat_is_not_read_as_empty`). Do NOT make the long reference forget: a window shorter than a full drop-tail buffer another flow keeps full makes FloorGate excuse drops in that buffer. The known limit, shared with the production LossGate (which never forgets its minimum RTT either): after a lasting RTT rise on the same addresses (route change) every round reads busy and the connection runs as Cubic (`a_lasting_rtt_rise_is_not_learned`); connection migration is off, so an address change starts a fresh connection. A queue standing before the connection's first round is NOT detected (`a_queue_standing_from_the_start_is_not_detected`).
- Sent and lost are read as full-size datagrams (bytes / MTU): sent at the MTU in force when each datagram was sent, lost at the MTU in force when the loss is reported (across an MTU change the two can differ for about a round trip). Never an average of `on_sent` sizes: quinn passes ACK-only datagrams to `on_sent` but reports lost bytes of ack-eliciting packets only (`one_lost_datagram_after_ack_only_sends_counts_as_one_packet`). What a round excuses is bounded by `p0 * sent + 3 sqrt(p0 * sent)`; in a small round that is a large share (2 of 10 at p0 6%). A `2 * p0 * sent + 1` cap was A/B tested in the lab and rejected: it doubled completion time at 2% random loss (`a_small_round_excuses_exactly_its_margin` pins the margin). Any unexcused excess is one Cubic congestion event, a full window cut whatever its bytes ("partial" is budget accounting, not a proportional response). Persistent congestion, ECN marks (no lost bytes) and a loss from a round no longer kept ALWAYS pass whole.
- The policer veto and the queue-correlation cap are what stop it treating a policer or an AQM as random loss; nothing is learned while the veto holds, and the totals start again after 10 s with no empty round. Do NOT remove any of these, or change a constant, without the lab rows (`scripts/lab_floor_regression.sh` on the `lab/floor-gate-regression-v2` branch, not on main: it needs the branch's `quic_lab` bench, so copy this tree's `floor_gate.rs` in and run it there) and each scenario test in `floor_gate/tests.rs` re-mutated.
- Decisions are counted where they are made (`FloorCounts`), reported per transfer (`floor_*` in `gate_verdicts`, `floor_p0_ppm`) and node-wide (`quic_floor_<label>`, and `quic_floorgate_pool_full` for a selected connection that found no free slot).
- State is bounded per connection by `floor_gate::FLOOR_GATE_STATE_BYTES` and held only by the connections that run FloorGate: a node-wide pool of slots (`FloorSlots`, `quic::config::quic_floor_slots`, twice the expected share of the connection cap) bounds how many do, and a selected connection with no free slot runs the loss gate. The pool's bytes come out of the QUIC buffer budget (`quic_window_budget_for`), so `QUIC_CONNECTION_CHARGE_BYTES` and the connection cap are unchanged. The budget exists only while the node `may_carry_data`, so FloorGate runs only then. Clones of a FloorGate share its state and its slot (quinn clones the controller on every `congestion_state()` read); the slot returns when the last clone drops.

QUIC memory (`quic/config.rs`, `quic::memory_tests`)
- Keep initial windows small (quinn cannot take a grant back). Windows grow only on CONTIGUOUS delivery (`RangeMirror::prefix`), at most doubling, within `budget::MAX_WINDOW_BYTES` and `MAX_INBOUND_STREAM_BYTES_PER_CONNECTION` (`windows_never_exceed_the_reassembly_allowance`); room comes from others' debt, NEVER by taking credit back.
- Every window change and connection read MUST happen in that connection's receive task; tell quinn after releasing the budget lock, or the debt mirror under-estimates. Evaluation stays a running total.
- Bound: `memory <= data paths x (QUIC_CONNECTION_CHARGE_BYTES + floor grant) + budget`; the floor grant is fixed charge, the budget holds only growth above it. Data paths are capped by `quic_connection_cap` while `may_carry_data` (the clamp NEVER goes below min-number-of-connections, and the configured value is kept so config.toml is unchanged; the staging cap is never set below bytes staged); with data off the shadow charge derives from what a path GRANTS the peer (`a_shadow_path_is_charged_for_what_it_grants`).
- New QUIC buffers must be summed in `quic_memory_ceiling` (`declared_caches_plus_hosting_budget_leave_room_for_the_runtime`); `INCOMING_BUFFER_TOTAL_BYTES` and `QUIC_INGRESS_QUEUE_BYTES` count whatever `transport-quic` says.
- Staging (`ConnStaging`) is charged BEFORE the buffer grows; past the cap the stream is stopped, a second time within 30 s closes with OVER_BUDGET.
- quinn assumptions (PANICS-class) to re-check before bumping the quinn pin: `QUIC_ACK_TAIL_BYTES` assumes quinn-proto's cap of 1000 ack-only packets (M2); loss telemetry assumes quinn-proto 0.11.19 `PathStats` semantics (sent includes ack-only, lost never taken back, lost PLPMTUD probes left out of `lost` while sent ones are in `sent`, MTU discovery off).

Simulation (`SimNetwork`)
- Harness writes `prefer` at a 100% data share and pins native connect / native gateway join to the release constants (today's production percents) with every gateway marked native (the index once gateways are marked; today's index marks none). Pinned by `default_simulation_runs_the_release_native_connect_config`. `SimNetwork` also pins `total_bandwidth_limit: Some(0)` by default so simulations are uncapped unless `with_node_total_bandwidth_limit` is called (#6045). The version ack (#5161) is on, as in production, so default simulations connect natively (pinned by `test_simulation_with_the_version_ack_connects_natively`); `disable_gateway_ack_version()` is for pre-#5161 behaviour tests only. Those defaults hold unless `with_transport_quic` / `with_node_transport_quic` (`"off"` is the legacy-UDP opt-out), `with_release_quic_data_share` (the release's own share), `with_native_connect`, `with_unmarked_gateways` (UDP gateway joins, today's index; tests whose premise is a UDP gateway join, with the reason at the call site), `with_marked_gateways` (says a test depends on native gateway joins) or `with_udp_connect` (UDP-connect tests only, with the reason at the call site) set otherwise. In a test build a loopback punch destination is counted per socket address (every sim node is `::1`). The endpoint runs on VirtualTime only in simulation (`the_transport_endpoint_runs_on_virtual_time_only_in_simulation`); the bind-time draw uses `GlobalRng::with_side_stream`; every runner must move VirtualTime (`run_turmoil_on_virtual_time`) or no QUIC timer fires.
- With native gateway joins, one slot per peer (`max_connections >= nodes + 1`) is sufficient for every node of a small sim to join (#6599); smaller caps can shut late joiners out, because relays refuse their CONNECTs. This is a limit of small sims (production runs max 64). `every_node_joins_the_ring_with_one_slot_per_peer` guards it.
- The native restart ramp admits joiners in waves (#6460), so an operation that needs particular links must wait for them: `wait_for_links_before_ops` (each end holds the other, by public key), then assert `result.link_wait.assert_formed()`; the run returns normally when the links never form.
- A test whose premise is a UDP gateway join or a UDP `PeerConnection` (the NoOp gate, the version ack) must call `with_unmarked_gateways` with the reason at the call site. `ci_medium_simulation_on_udp_gateway_joins` keeps the default-shaped run on today's production join path.

Mechanism detail: docs/architecture/transport/rules-reference.md § QUIC endpoint (`transport/quic.rs`, #5940 step c2)

#### QUIC rollout (#5940)

- No opt-in stages; releases do the rollout. Every step watches peer disappearance per version, endpoint-down, panics, breaker trips, RSS vs `quic_paths_active`, CPU/egress, NAT success.
- An unset `transport-quic` is `prefer` on every platform, Windows included (`QuicMode::default_mode`, #6261); the Windows breaker was confirmed on a real machine first (#6031). The release watch reads Windows separately (`quic_adapter_panicked`, `quic_breaker_trips`, `quic_breaker_start`); read any Windows QUIC panic before the next release.
- Step 0: first negotiating release ships QUIC off; nodes answer offers `Decline{disabled}`. Step 1: nova gateways and framework in shadow 24-48 h; rollback = key off and restart.
- Step 2: shadow default (`QuicMode::default_mode`) per platform only once that platform has a breaker. Gate: >= 95% upgrade success (`established_as_offerer` / accepted), < 1 fallback per path-day EXCLUDING `endpoint_down` and `session_ended_rx`, each class net of `quic_churned_fallback_*`, read only over windows much longer than 150 s; memory within measured terms; an abort spike stops the step.
- Data slice (step 3, e5b): data on a slice of pairs chosen by a hash of their two keys (both sides agree with no extra message). The ramp runs within ONE release over 24 h from its start: 5% for 6 h, 25% at 12 h, 100% at 24 h. Pairs outside the slice are the control. QUIC memory is bounded by the buffer budget and summed in the node aggregate at the QUIC connection cap, to which the connection limit is lowered while the node may carry data. Started by 0.2.158 (#6224), with the release watch and the emergency-stop branch beside it. Keep the stream limits only while permit waits plus `quic_open_uni_waited` stay below 0.5% of sends and ge_48 below 0.2% of path-windows; re-derive those bars from real data, never loosen them.
- Going to 100% is default-on only if, per slice vs control: fewer RTO transfers, timeout disconnects no worse, p90 queueing (transfers >= 1 MiB) <= 262 ms, CPU/byte <= 1.5x, egress <= cap + 5%, memory <= UDP, zero QUIC panics/endpoint-downs, and the kill switch rehearsed once.
- Rollback at any step is a release through the 0-4 h auto-update stagger (data ramp: no ramp, 0.2.156 defaults; QUIC at fault: default-off). Per-path UDP fallback and the breaker work without a release.

Mechanism detail: docs/architecture/transport/rules-reference.md § QUIC rollout (#5940)

#### QUIC identity (`transport/quic/identity.rs`, #5940 step c3)

- Identity is a raw public key (RFC 7250) from the node's EXISTING X25519 transport key: no new key, file, message or exporter proof.
- Signing is XEdDSA as Ed25519; nonce randomness from the OS (SysRng), NEVER GlobalRng (code-style.md OsRng exception). Debug output shows the public key only.
- Presented key is the Edwards form with SIGN BIT 0 (XEdDSA convention). `PeerKey::of` refuses (UnusableKey) non-canonical, small-order, torsion and u = -1 keys (forgeable, or one secret as many keys).
- Verification is PINNED to the expected key: SPKI must equal it exactly, no chain, scheme Ed25519, signature checked against the EXPECTED key; anything else fails the handshake.
- `allow_peer` records key AND kind (QuicPeerPermit); a second key per address or the same key for the other kind is KeyConflict. `accept()` ignores an attempt with no recorded key.
- The endpoint's own server config (needed so quinn passes Initials to accept) refuses EVERY client.
- The expected key comes from the node's own record, NEVER from an upgrade message. A transport holds the key it dialled (outbound) or, only with a QUIC endpoint, the key sent by `ConnEvent::SetPeerIdentity` at ring promotion.
- `conn_identity_promotion_key_mismatch` and `transport_key_refused` MUST stay 0 (`test_quic_prefer_forms_a_mesh_of_the_same_peers_as_quic_off`).
- The upgrade (e5a-5b) MUST treat a transport with no key as not eligible, never "any key"; an inbound transport's key is the peer's claim, checked only by the QUIC handshake.
- `ProvenClientKey` (gateway native join, A7b): accept only exact Ed25519 SPKI, sign bit 0, a key `PeerKey::of` accepts. Read `proven_client_key` only on a fully established connection, NEVER from `into_0rtt()`. `server_tls_proven` offers `freenet-quic/2` only.

Mechanism detail: docs/architecture/transport/rules-reference.md § QUIC identity (`transport/quic/identity.rs`, #5940 step c3)

#### QUIC-native setup (`quic/native/`, #5940 QUIC-native connect, A4)

- `setup::connect_native`/`accept_native`/`join_native` are `pub(in crate::transport)`, called only by `QuicUpgrades::setup_native`; the endpoint's native side stays `pub(in crate::transport::quic::native)`. `QuicUpgrades::setup_native` enforces `QuicPolicy::admit_native` before touching `native_setups` or `punch_budget` (refusing non-`prefer` mode, tripped breaker, `quic-max-paths = 0`, or down endpoint as `disabled`, and a full path cap as `paths_full`), holding the acquired `QuicPathPermit` until setup fails or the returned `NativePeerConnection` drops (kept separate from `joiner`, so `native_joiner_key()` stays `None`). Since the floor release the connect op asks for a setup for every ready pair (`QUIC_NATIVE_PERCENT` 100; 25 in A+ step 1), gated on `NATIVE_DIAL_READY` (true), and every join to a gateway marked native tries native first (`GATEWAY_NATIVE_JOIN_PERCENT` 100). There is no runtime kill switch: the acceptor decides on `min(offered, own)`, so a reversal reaches a pair only once either side has updated.
- ALPN: native-allowed addresses get `freenet-quic/2` only, others `/1`; one kind per address. Attempts from a native-allowed address go only to `native::waiters`, never an upgrade session; the only registration is in `accept_native`.
- Hello layout (`native/hello.rs`) is frozen. Malformed closes HELLO_REFUSED; incompatible version closes VERSION_INCOMPATIBLE with this node's 8 version bytes; rules are `connection_handler::native_version`.
- Every punch/Initial is charged to `PunchBudget` BEFORE it is sent; a destination slot is replaced only once refilled, so forgetting never refunds early.
- Proven peers (`PunchBudget`): only a completed native setup or a successful gateway hand-off proves a peer, never a UDP connection (source-scrape pin `only_native_completions_prove_a_peer`). A proof is keyed on (IPv4 or IPv6 /64, peer key), not the port. Proven setups draw on per-peer, per-address and node allowances, falling back to the shared budgets when spent (never worse than unproven). Joined proofs are a separate bounded partition. Forgetting or migrating a proof MUST NOT refill an allowance. Figures are provisional.
- Fairness between requesters steering setups is NOT decided (A5): it MUST be fair before UDP is removed. The proven-peer allowance changes who is starved, not whether.
- `QuicPathLimits::NATIVE` (udp_fallback off, data on): a send that would go to UDP is Dropped (after the `NoCredit` retries, below); a quiet timeout NEVER makes a native path suspect; a peer refusing data (NOT_ACCEPTING_DATA) closes it (`stop_sending_data`).
- `breaker::UDP_FALLBACK` (D-3, dark, true today) is read through `breaker::udp_fallback()` (with every path reading it via `QuicPathLimits::effective_udp_fallback`; a source-scan pin in `breaker.rs` fails on any unregistered reader). With it false: an upgraded path gives up what it cannot carry, never turns suspect, a route whose path ended drops its queue, and a short the queue cannot take (full or closed) is dropped and counted instead of overflowing to UDP; gateway native joins (`handshake.rs`, `operations/connect/native.rs`) skip legacy UDP fallback and never enter cooldown. A connection with no route still sends on its UDP session and P2P connect-time UDP fallback still runs until D-8 deletes UDP, so a sim or soak with the constant false is a partial check and cannot show what a no-UDP network costs.
- `queue_native_short` returns `SendQueueFull` (Transient, connection survives, no ShortOverflowUdp, counted `quic_data_event_native_short_queue_full`, not Dropped) on a full queue. A native connection counts in `GlobalBandwidthManager`; its drop closes NODE_DROPPED_PEER.
- A Short is counted dropped ONLY by `QuicPathStats::record_short_dropped(cause)` (`quic_short_dropped_<cause>` sums to `quic_data_send_short_dropped`); `record_send` asserts a dropped Short never takes the uncaused path, and `only_record_short_dropped_counts_a_dropped_short` pins the call sites. Choose the cause where the drop is decided; never derive it by subtraction.
- Native connect gates on this node's OWN endpoint availability (per-node `QuicAvailabilityWatch`, not the process-wide metric) and on `QuicPolicyConfig::allows_native()` (`transport-quic` is `prefer`, `quic-max-paths > 0`, and the crash-loop breaker is not suppressing QUIC; a shadow, off, zero-path, or breaker-suppressed node is never ready in any role, gateway joins included). The joiner's offer reads `readiness()`; the relay's decision reads `acceptor_readiness()` (the same, except that a simulation node with its joiner role off still decides). Dial: higher key serves; setups capped by `NATIVE_SETUPS_MAX` and `QuicPathPermits`; setup errors counted by an EXHAUSTIVE match (`connect_native_setup_<label>`).
- Every accept site MUST pass the response's decision to `dispatch_expect_connection_from` (source-scrape pin).
- A failed native setup NEVER costs the join until UDP is removed (`test_quic_native_failed_setups_fall_back_to_udp`). Both sides fall back `NATIVE_FALLBACK_AFTER` after their OWN reference, never earlier, so hole punches overlap.
- The client makes OVERLAPPING ATTEMPTS: a second dial `OVERLAP_BEFORE_END` before the window ends, neither cancelled; an attempt = dial + Hello, so a client-only success does not end the race. A first attempt that ERRORS before the overlap point ends the setup with that error and starts no second.
- The joiner dials native only while `NATIVE_MIN_WINDOW_LEFT` of the ACCEPTOR's window remains, else UDP. A UDP dial beside a pending native dial runs BESIDE it (`udp_beside_native`), never merged. Never answer Ok without a kept connection to the dialled peer: an inbound connection with no `peer_id` (unexpected, or a native join) does not settle a pending dial. When any requester needs the ring (`transient = false`: `awaiting_promote`, `BesideUdpDial::promote`), promote the connection that answers it, or answer Err.
- SURVIVOR RULE (design note 10.2 item 18): with a native and a UDP connection to one peer key, keep the native one while it is LIVE (`identity::HOLD_WINDOW`), whichever came first; native wins only after carrying a frame (#6294, `NativeFirstFrame`, held via `hold_native`, `HELD_NATIVE_WINDOW`).
- `promote_held_native` replaces only the transport and keeps identity, ring membership, ReadyState and health; `record_success` runs before any keep/swap/drop.
- A native failure marks no failed address and records no peer backoff (a UDP backoff would refuse the native dial's own fallback); for an already-connected address it records nothing. A UDP dial that fails beside a pending native dial must not back off or mark anything; once the native dial ended without a connection it takes the ordinary failure path.
- A RESCUE is a native setup that failed on the path (`timed_out`, `handshake_failed`, `hello_lost`: `says_native_failed_on_path`; a refusal by the node's own limits or a Hello the peer answered says nothing about the path) and then UDP to the same peer connected. It is only COUNTED (`connect_native_rescued_by_udp_{joiner,acceptor}`, `connect_native_fallback_connected_*`); nothing acts on it. Native-connect demotion (a per-role strike streak that turned a node's offer or decisions off for 6 h) was removed: a node with repeated native failures keeps offering its percent and keeps deciding Native, and each failed setup costs only its UDP fallback. Do NOT re-add per-node state that lowers the offer or the decision on failures: at 100% it demoted ~6% of acceptors for hours, and after phase D a demoted acceptor could not fall back to UDP. `connect_native_demotions` and `connect_native_acceptor_demotions` stay in the snapshot JSON as always 0 (the JSON is additive; older nodes still report them). Pinned by `no_native_demotion_state_remains_in_the_crate`. Known residuals of the rescue counters, each an unearned rescue: a joiner whose plan for the acceptor was UDP at fallback time (`UdpAt`), and a joiner whose own native setup was refused locally (the acceptor's setup times out and its UDP fallback connects).
- Gateway native-join cooldown (`GATEWAY_NATIVE_FAILURE_COOLDOWN`, 600 s): applies ONLY while `breaker::udp_fallback()` is true. While `udp_fallback()` is true, `connect_outbound` cools down a gateway only when UDP fallback succeeds after a failed native join (never when UDP also fails, and any concurrent or stale cooldown is cleared on a failed wire-level UDP fallback or failed `LegacyCoolingDown` UDP dial so the next join retries QUIC native immediately; local non-wire failures, `ConnectQueueFull` or an already-exhausted join budget, preserve any existing cooldown). When `breaker::udp_fallback()` is false, `plan_gateway_join` never returns `LegacyCoolingDown`, `record_gateway_join` (and `gateway_link_closed`) never enter cooldown, and a failed native gateway join fails directly without dialling UDP.
- Setup admission: before deciding Native the acceptor admits the setup (`NativeConnectState::admit_acceptor_setup`), by joiner ADDRESS: at most `acceptor_pending_setups_max(max_connections)` addresses pending (half the native setup slots, so the node's own joiner dials keep the rest; another CONNECT to a pending address shares its entry), at most `ACCEPTOR_PENDING_SETUPS_PER_SOURCE` (4) per source (an IPv4 address or an IPv6 /64), and only with a known address. While UDP exists (`breaker::udp_fallback()`) a refusal decides Udp AT ONCE (`connect_native_refused_decided_udp`), so a joiner never waits out the native fallback because the acceptor had no room. Without UDP (`RelayState::plan_acceptance`, #6615) the plan is read BEFORE `should_accept` (which reserves a connection slot) and any refusal (`Full` or `SourceFull`; `NoAddress` does not occur there, and is declined too) makes the node DECLINE the joiner as one that cannot accept does (`connect_native_setup_declined`): a near-terminus relay only forwards, a terminus routes uphill, and with no uphill hop, budget or TTL left the joiner is rejected and retries. Never decide Udp for a refused setup without UDP; an admitted plan `should_accept` refuses is dropped, releasing its slot. A gateway answering its own direct joiner holds a transport to it, so that pair is `Held` and never admitted or declined. Without UDP `connect_native_admission_refused` also counts joiners `should_accept` would have refused; the no-UDP residuals (to review before D-9) are in rules-reference.md. A control pair dropped for lack of room is counted (`connect_native_admission_control_dropped`). The `SetupTicket` rides the `AcceptOutcome` into `dispatch_expect_connection_from` and drops at the acceptor's native dial deadline (`NATIVE_CONNECT_WITHIN`), NOT at the dial's answer; an accept never dispatched, or a failed dispatch, drops it. The per-source cap bounds honest crowding, not forged addresses: the node cap is what holds. The cap bounds distinct pending addresses, not decisions, and the node's own native dials as joiner take setup slots uncapped.
- A native dial does not drop an existing connection to that peer; success binds `IdentitySource::Proven`.
- Determinism: `bounded_send` and the native setup selects are `biased`, NOT `deterministic_select!` (it shifts GlobalRng for later tests; `test_quic_native_connect_is_deterministic`).
- NEVER add an unbiased `select!` on the QUIC path (`transport/quic/`, `quic.rs`, `connection_handler.rs`): an unbiased select takes its first arm from tokio's runtime RNG, which simulations do not seed, so one seed took different paths (#6509). Use `biased;` and state arm order, starvation and cancellation safety at the site. `every_quic_select_is_biased` enforces it and pins the site count per file (`EXPECTED_SELECT_SITES`; update it with a deliberate change). Same-seed traces with native connects on: `test_same_seed_same_trace_with_native_connects`.

Mechanism detail: docs/architecture/transport/rules-reference.md § QUIC-native setup (`quic/native/`, #5940 QUIC-native connect, A4)

#### QUIC framing and path (`quic/framing.rs`, `quic/path.rs`, #5940 step e3)

The upgrade driver builds a `QuicPath` and sends control frames on it. Data goes on it by "QUIC send route" below.

**Frame header** (one message per uni stream: 18-byte header, metadata, payload, end)
- `FrameHeader::decode` refuses, never panics: unknown version or kind; `total_len` 0 or > `MAX_STREAM_TOTAL_BYTES` (Short, Stream, StreamZstd; StreamZstd also requires `total_len > 8`); Control 0 or > `MAX_CONTROL_BYTES` (4 KiB); fewer than 18 bytes.
- Also refused: `metadata_len` > `MAX_METADATA_BYTES` (1120; larger metadata is left out, as on UDP); metadata or nonzero `stream_id` on Short/Control; a Stream/StreamZstd id not caller-named.
- The sender builds headers through the same checks. New header fields need a new version; a new kind (`StreamZstd`, kind 3) is refused as `UnknownKind` by older peers and must be version-gated (`WIRE_ZSTD_MIN_VERSION`).

**Sending** (`send_short_bounded` / `send_stream_bounded` / `send_stream_chunks_bounded` / `send_control_bounded`)
- Sent is NOT delivered: a refusal or a drop for a full channel can read as success at the sender.
- Every node send MUST use a `send_*_bounded` method (`path/bounded.rs`, `SendDeadlines`, `QuicPath::stream_deadlines`), or it can wait as long as the connection lives.
- `send_stream_chunks_bounded` resets the stream if the source fails or delivers a different length; it takes no permit or stream before the first chunk.
- Streamed sends and multi-packet Shorts hold a `STREAMED_SEND_LIMIT` (48) permit until acked, stopped or reset; short/control stay within the reserve (`a_short_still_sends_while_streamed_messages_are_blocked`).
- Do NOT cap permits to the peer's limit (it starts at `DATA_START_UNI_STREAMS`, raises only when busy); a send past it ends `NotOpened(NoCredit)`, never `MaybeDelivered`. On an upgraded path that goes on UDP; on a native path (no UDP session) it is sent again on the same path up to `NOT_OPENED_RETRIES` (2) times (`QuicPath::retry_not_opened`, only while the path still takes data, including `pipe_stream_with` using a fresh `inbound_handle.chunks()` reader on each attempt so chunk #1 is not lost), then dropped. A wait on this side's own resources ends `NotOpened(TimedOut)` and is not retried.
- A one-packet Short's background ack wait is bounded (`ACK_WAITS_WITHOUT_PERMIT`, `SHORT_ACK_WAIT`, then reset), so a peer withholding acks cannot make the path hold a task each.
- The driver reserves a ReadyAck's stream before data (`QuicPath::control_first`).
- Bounded-send timers MUST use `TimeSource::sleep_cancelable`; plain `sleep` keeps its VirtualTime wakeup until the deadline.
- A streamed send past `STREAMED_SEND_LIMIT` waits for a permit without opening a stream, and that wait MUST race `connection.closed()`: the semaphore never closes, so it would hang on a closed connection.
- Every write and source-chunk wait MUST race the stream's `stopped()` and reset on a stop: quinn-proto does not report STOP_SENDING to a writer blocked on connection flow control.
- Dropping a send future before finish resets its stream (`Drop` on `Outgoing`); quinn's drop would FINISH it, read as an early end. One dropped while waiting for acks after finish is NOT reset and may still be delivered, except when its own deadline ended the wait or a Short/control frame's background wait hits `SHORT_ACK_WAIT`: those are reset.
- `MaybeDelivered(..)` means the whole message was written and the peer may have it: not a Failed. `Failed(NotOpened(..))` can go another way. `Failed(TimedOut)` counts toward `SEND_ABORT_LIMIT`, `NotOpened` does not. `MaybeDelivered(TimedOut)` counts toward the stall close, `NotOpened(..)` (a wait to open, TimedOut or NoCredit) does not.
- After `MaybeDelivered` or any Failed but `NotOpened` a resend needs a FRESH id: the receiver drops UDP fragments under the old id (still acking them) and cancels a QUIC stream.
- A `NOT_ACCEPTING_DATA` stop means the sender's gating is wrong: log, send on UDP, do not retry on this path (a native path closes instead).

**Send deadlines and gap**
- The gap is judged on CONNECTION progress (`bounded::ConnectionWatch`): out only after its own gap AND no new ack for `STALL_PROGRESS_WINDOW`; never past total. Cap holds count only within `route::hold_credit` of the last ack.
- A stalled source is bounded by `SendDeadlines::first_chunk_gap` before opening (defaulting to `source_gap` / `gap`) and `SendDeadlines::source_gap` once open; control sends have no gap. A pipe whose sink is UDP keeps 5 s (its receiver gives up then); a QUIC pipe waits up to the source's full `fragment_gap_limit` for chunk #1 before opening and clamps post-open inter-chunk waits to `min(source gap, receiver_gap)` (#5643). A non-empty chunk arriving from the source calls `source_wait.step()` before `waiting_on_source(false)` so the subsequent paced write gets a fresh gap.
- A streamed send yields before each piece but the first while another holds a permit (`Outgoing::take_turns`); NEVER yield after the last piece, or the end takes a datagram of its own.

**Shadow mode** (`QuicPathLimits::SHADOW`, `accept_data = false`; DEFAULT accepts)
- Short/Stream frames are stopped with `NOT_ACCEPTING_DATA` right after the header decodes, before the budget lock or any body read; nothing is charged, so shadow QUIC cannot take UDP's room. Control is read as usual.

**Receiving**
- One task per connection reads every stream and only uses `try_send`; a panic closes with `DOWNGRADE`. Short/Control channels are bounded (full: dropped, counted); Stream goes through `path/inbound.rs`.
- NEVER read a stream in order (`read_chunk(_, true)`) on a path, or let a stream switch from in-order to unordered reads: every bound assumes unordered reads.
- NEVER keep bytes read before the header outside the staging cap: an unordered read returns the peer's credit for every byte.
- A reader never stops reading, even waiting for channel room: a byte past the declared end is `Overlong` at once, and reading the end frees quinn's slot.
- NEVER charge or refuse a one-packet Short after its body is read: its sender may already read Sent, and a refusal loses it.
- A connection's streams may hold at most `budget::gap_cap` gap ranges, past which the stream is stopped `EVICTED`; a second trip in `STAGED_TRIP_WINDOW` closes with `OVER_BUDGET`.
- GRO stays off (`max_receive_segments` 1, pinned); quinn-proto must be 0.11.17 or later.

**Inbound adapter**
- A Stream payload goes into an ordinary `StreamHandle` (UDP fragment shape), announced (`InboundStreamArrival`) before the payload.
- Before allocating: header checks, then the `InboundStreamBudget` check and charge under one lock; Shorts are charged too. Refusal is STOP_SENDING (`stop_code`).
- Completion is by BYTES: exactly `total_len`, then the end. Early end (`Truncated`), extra bytes (`Overlong`) or sender reset cancels the handle (`Cancelled`).
- The charge is released only when all state is gone (`Weak`). No quinn chunk is kept (it may pin a larger allocation): reads copy into buffers. Buffers grow to the highest offset received (doubling, never past the declared length, exact at the end); NEVER allocate the declared length up front. A throttled age-limit expiry is counted `ThrottledPastAge`, and a throttled stream that got no byte for `THROTTLED_IDLE_PERIODS` idle periods `ThrottledIdle`; neither is counted in `EvictedIdle`/`EvictedAge`. A progress-floor cut while the throttle is in force is `ThrottledBelowRate`, otherwise `EvictedBelowRate`.
- While `ConnMeter::throttled_since` holds, a progressing stream's idle timer is paused (age limit still applies); a stream with no byte is never paused. A pause covers a slowed stream, not a stopped one: a paused stream that receives no byte for `THROTTLED_IDLE_PERIODS` idle periods ends as `ThrottledIdle` (#6607). NEVER let a pause renew itself without a bound on bytes received.
- A relay pipe (`pipe_stream_on_path`) does NOT wait out its upstream's throttle. Refused ids are NOT remembered; an id already held is refused (`StreamIdInUse`).

**One budget per peer** (QUIC memory gate M3)
- `QuicPath::with_budget` charges the peer's UDP `SharedInboundBudget`: ONE allowance for both paths. Node paths MUST use `with_budget`; `new` / `with_limits` are `#[cfg(test)]`.
- Charges are keyed by `InboundKey` (`Udp`, `Quic`, `QuicShort`): never charge or release one path's stream under another's variant. Test the other path's variant only to refuse an id it holds: UDP admission refuses one held as `Quic` (`HeldOnQuic`, counted and remembered as refused, waiter NOT failed, the QUIC stream left alone), the stream arm one held as `Udp`.
- A gone UDP charge is released ONLY by UDP code (`Releaser::Udp`), keeping UDP's release timing exactly main's; QUIC releases only QUIC charges; UDP's check and sweep also release gone QUIC ones (`udp_and_quic_paths_share_one_inbound_allowance`).
- The budget lock is `parking_lot`, never held across `.await`, not reentrant; it may be held while taking `StreamRegistry` locks, never the reverse.

**Path recycling and liveness** (`quic/recycle.rs`, #5940 M6; all close with `PEER_NOT_ACKNOWLEDGING`)
- Guard 2 is inactive while the egress cap holds THIS connection's transmits. `socket::CapHolds` is per connection (#6128), NEVER node-wide (a capped node always has one held); `fallback_pollers` must stay 0. Do NOT narrow `CapHolds` to sends counted since the hold: a held transmit is also in quinn's bytes in flight.
- Dark: outages shorter than the window must survive any probe backoff (`the_dark_rule_waits_out_the_probe_backoff_of_an_ack_only_peer`). The dark close applies only to a data path with no UDP session (`DARK_CLOSES_WITH_UDP` false); quinn's idle timeout ends the rest, since closing dropped Shorts a recovering path delivers.
- Credit-starved (`CreditWatch`): a path limited by its congestion window, shared uplink or egress cap NEVER counts (`a_congestion_limited_path_under_the_floor_rate_is_never_closed`).
- Stream credit withheld (`StreamCreditWatch`) closes after `STREAM_CREDIT_WINDOW` (60 s, not 10: honest receivers lower the limit per waiting Short).
- A send timeout before its stream opened (source, permit or stream credit wait) is back-pressure and does NOT count toward the stall close (`route::timed_out`).
- A stream's end ack is awaited a bounded time (`SendDeadlines::ack_wait`), then `MaybeDelivered(TimedOut)` and reset. `SHORT_ACK_WAIT` must stay above `UDP_PATH_DARK_END_MAX` + keepalive (compile-time assertion).
- Late ends (`LateEndCheck`; `quic_late_end_<kind>` counts them, `quic_late_end_judged_<kind>` counts ends that reached the proof point, once per end, the denominator): three episodes (late ends within 60 s of each other are one) in 30 min count a would-close on every path; closing a native path is behind `LATE_ENDS_CLOSE_NATIVE` (false, ships dark until the D-3 flag day) and a path with a UDP session is never closed (`LATE_ENDS_CLOSES_WITH_UDP` false); no field positive exists. Ack waits expired (#6205): closes a native path only (`ACK_WAITS_EXPIRED_CLOSES_WITH_UDP` false); #6205 gates UDP removal. A reset at an expired wait is a STRIKE only with evidence the peer is alive and the end went out (`StrikeCheck`).
- No strike while the cap holds a transmit, after a late timer wake (`LATE_WAKE_SLACK`), after a long-dark spell, or on a slow path. `ACK_WAIT_EXPIRY_LIMIT` strikes in a window is a would-close; acks NEVER reset the count (`ack_wait_expiries_count_a_would_close_whatever_else_is_acknowledged`).
- Progress floor (streaming::STREAM_PROGRESS_GRACE / STREAM_PROGRESS_HORIZON / STREAM_PROGRESS_AGE_MULTIPLE): after a 30 s grace from admission an incomplete stream must have received at least `declared * (t - grace) / (4 * 2 h)` bytes (about 5.75 KB/s for a maximum-size stream; a compressed QUIC stream's wire bytes are measured against its uncompressed length). Below it the transport ends the stream (UDP: the inbound-stream sweep, `EvictionReason::BelowRate`; QUIC: the reader timer), counted `EvictedBelowRate`, and consumers see `StreamError::BelowMinimumRate`. If this node's budget is throttling the QUIC connection AT the cut it is counted `ThrottledBelowRate` and GET does not blame the sending hop. Exempt once every byte is read. Under simulation the grace becomes the 24 h idle timeout, so the floor is off there. `BodyReader::set_stream_age` arms it.
- Stream age (`BodyReader::set_stream_age`): past `inbound_stream_age_limit(len)` a stream stays only while its CONNECTION reads at least 32 KiB/s (per connection: quinn shares round-robin), up to `STREAM_AGE_LIMIT`.
- The path closes past `recycle::SEND_ABORT_LIMIT` (4096) of its own resets. e5 constraint: `SEND_ABORT_LIMIT` and `PEER_NOT_ACKNOWLEDGING` ask the peer to fall back to UDP for THIS connection only: e5 must allow a new upgrade after its normal backoff.

**Control payload** (`quic/control.rs`): `version u8 (CONTROL_VERSION 1) | type u8 (0 Ready, 1 ReadyAck) | attempt u32 | caps u32`, exactly `CONTROL_LEN` (10) bytes.
- `QuicControl::decode` checks the version first (a later version is `UnknownVersion` at any length), refuses an unknown type and any other v1 length (appended bytes too), and clears caps bits outside `caps::KNOWN`.
- Control refusals are counted per path only through `QuicPath::decode_control` (`control_unknown_version`, `control_unknown_type`, `control_malformed`), not by `QuicControl::decode`; do not count them in both.
- A new type or field needs a new version (`UpgradeControl` instead grows by caps-gated variants). Ready stays at version 1 until the sender knows the peer reads newer by another route (Offer caps, release floor).

**Send route** (#5940 e5b-6, `quic/upgrade/data_route.rs`, `peer_connection/quic_send.rs`, `quic/path/route.rs`)
- A message has one route, chosen when sent (`QuicPathState::data_route`): held only once both sides set the data bit (`Action::EnableData`), unless the peer refused. None with QUIC off (no task or `GlobalRng` draw added), in shadow, after teardown.
- NOTHING HERE WAITS IN THE CONNECTION'S TASK: one-packet messages `try_send` into a per-path queue (`DataRoute::queue_short`; full or closed: UDP at once); larger messages, Streams and pipes run as tasks in `outbound_stream_futures`.
- One worker per path holds at most `MAX_UNI_STREAMS` `send_short_bounded` calls (or the queue never fills); on `connection.closed()` it hands what it holds to UDP.
- A message goes on UDP only when the outcome proves the receiver cannot deliver it (`route::next_step`). `MaybeDelivered`: NEVER resent; a stream reports `Dropped` (`Delivered` would let the broadcast queue record state the peer may lack).
- `Failed(NotOpened)` (after the native-path retries, where there is no UDP), unbuildable frame, `NOT_ACCEPTING_DATA`: UDP. `Failed(TimedOut)` / connection lost, `BUDGET_REFUSED`: Short on UDP, Stream `Dropped`. Other stops, Source, `LengthMismatch`: `Dropped`.
- A stream that opened never goes again under its id (the operation layer retries with a fresh id, `OutboundStreamFailed`). A source that ends or fails before its first chunk is `Dropped`.
- Stall close: `STALLED_SENDS_LIMIT` timeouts in a row close with `DOWNGRADE` (`route::StallCount`), counting only while nothing was newly acked within `STALL_PROGRESS_WINDOW`; a pipe timing out on its source does not count (`WatchedSource`). The window MUST stay: without it a busy relay or slow consumer is closed and loses what readers hold.
- Suspect path (`is_suspect`): after the first counted send timeout `data_route()` gives no route and new data goes on UDP; sends already on the path stay (a resend could deliver twice). It takes data again (`suspect_left`) after the ack count moved.
- `NOT_ACCEPTING_DATA` at the sender: log once per path, count every time (`data_refused`), new sends go on UDP. `send_data` has three states so a send racing the refusal does not trip `debug_assert_carries_data`; keep all three.
- A path whose data bit is 0 stops the first data frame with `NOT_ACCEPTING_DATA` and closes with `DOWNGRADE` after `REFUSAL_CLOSE_DELAY` (`closed_refusing_data`); without the close an acked one-packet Short is lost.

**QUIC receive flow** (#5940 e5b-4)
- The session owns one pair of data channels (`data_channels`); paths deliver with `try_send`. Two guarded `recv` select arms read them: nothing waits in the connection's task, arm bodies have no await. With QUIC off poll order and `GlobalRng` draws must match the old 7-branch select (`nine_branches_with_the_extra_guards_off_poll_as_seven`).
- Short arm: hash into `dispatched_msg_hashes`, release the charge at once (`release_if_gone`). A Short is NEVER suppressed; the same embedded metadata dispatches twice, as on UDP.
- Stream arm: an id held as Udp or in `completed_inbound_streams` is cancelled and counted; else it goes into `completed_inbound_streams` AT ARRIVAL, not completion, so a later UDP fragment is `AlreadyCompleted`. The handle goes to the `InboundStreamRegistry` (not `streaming_handles`).
- A Short or Stream with a full channel waits in its own reader, stopped `EVICTED` past the age limit; Control is dropped and counted. A waiting Stream keeps reading so it does not hold the sender's credit.
- A Short waits BEFORE its end is read (reading the end frees the stream), so waiters stay capped by the stream limit. A one-packet Short is not charged.

Mechanism detail: docs/architecture/transport/rules-reference.md § QUIC framing and path (`quic/framing.rs`, `quic/path.rs`, #5940 step e3)

#### QUIC errors, close codes and liveness (`quic/error.rs`, `quic/liveness.rs`, #5940 step e4)

- `quic/error.rs` maps every quinn error to one `QuicErrorKind` by EXHAUSTIVE match; do NOT match quinn errors elsewhere, convert and match the kind.
- Reset/Stopped are TRANSIENT except codes refusing the message itself: HEADER_REFUSED, OVERLONG, FRAGMENT_REFUSED, NOT_ACCEPTING_DATA, LENGTH_MISMATCH (`stop_is_retryable`/`reset_is_retryable`).
- Use `QuicEndpoint::error_kind` (`error::attribute`), not the bare mapping: connection-scope kinds become EndpointDown while Down, EXCEPT `Refused{IdentityMismatch}` (security signal). e5 MUST NOT act irreversibly on `Protocol{0x1}` without re-checking `availability().not_up()`.
- A connection-scope QUIC error ends the QUIC path only: e5 falls back inside the transport and NEVER surfaces it to operations.
- Close/stop/reset codes are WIRE VALUES: NEVER renumber; add at the next free value (0x0B). Ranges: 0x00-0x0f CONNECTION_CLOSE, 0x10-0x1f STOP_SENDING, 0x20-0x2f RESET_STREAM; each in its module's `ALL` (compile-time and source-scrape checked). Unknown codes read as ConnectionLost.
- Close codes: NODE_DROPPED_PEER 0, DOWNGRADE 1, IDENTITY_MISMATCH 2, SEND_ABORT_LIMIT 3, PEER_NOT_ACKNOWLEDGING 4, CONTROL_REFUSED 5, SESSION_ENDED 6, RECYCLE_FOR_DATA 7 (sent ONLY to a peer with `caps::RECYCLES`; see "Data slice"), OVER_BUDGET 8, VERSION_INCOMPATIBLE 9 and HELLO_REFUSED 10 (native connections ONLY).
- Every close goes through `QuicCloser` (one closer wins, once); NEVER call quinn's close with a bare number.
- NEVER feed endpoint death to `ListenerExit` (it exits the node). Sole exception: a gateway with `FREENET_SUPERVISED=1` (`gateway_quic_restarts`; `INVOCATION_ID` alone does not count) exits `QuicEndpointDown`/`QuicCooldownEnded`, code 42, NEVER fast-crash 45; recorded first via `breaker::note_endpoint_down_exit`, unrecordable or `quic-ignore-crash-breaker` deaths do not exit.
- The node needs `panic = "unwind"`; `QuicEndpoint::bind` refuses `panic = "abort"` (`require_unwinding`) and QUIC runs off.
- Socket-adapter panics (`poll_recv`, `try_send`, `poll_writable`) are caught before quinn; `adapter_panicked` marks Down; the call returns an io error, NEVER `Ready(Ok)`/`Ok`, and later calls return it first.
- After an adapter panic NOTHING more leaves the endpoint (no CONNECTION_CLOSE; `an_adapter_panic_ends_every_connection_and_counts_once`); on every Down each watcher closes locally with DOWNGRADE.
- `connect` refuses when Down or the adapter flag is set (`refuses_connects`); the `try_send` flag check is the only guard on quinn's `respond()` path.
- Quinn is PINNED `freenet-quinn = "=0.11.13"` (+ `freenet-quinn-proto`) because liveness relies on quinn internals: re-check before bumping; return to upstream once quinn#2987 ships.
- A panic in quinn's own driver code is an ENDPOINT DEATH, a controlled exit (#6184): `EndpointHealth::quinn_panicked`; supervised nodes exit via `QuicEndpointDown`, others move paths to UDP.
- Do NOT add per-call guards or catch-and-leak around quinn. Stop calling quinn once the endpoint is not Up (`refuses_connects`, `biased` accept select, router DROPS attempts). Nothing run during an unwind may call quinn (a Drop close/reset is a second panic and aborts).
- Do NOT skip closes on the endpoint-wide `quinn_may_be_poisoned` flag (skips the watcher's close of sound connections).
- Breaker (`quic/breaker.rs`): an uncontained panic trips it next start. Gateways on Linux/macOS: ANY abnormal end of a QUIC-enabled run trips the next start (cooldown 15 min doubling to 4 h; peer 24 h). Peers and Windows/boot-identity-less gateways use SHORT RUNS (only a run under 10 min that recorded a QUIC panic counts, each start within 24 h of the previous): peer trips after two (below the rollback's three; `peer_breaker_trips_before_the_crash_loop_rollback`), gateway after three. Ordinary stops never count. The `legacy_verdict` shadow NEVER changes whether QUIC runs.
- With no UDP fallback (`breaker::UDP_FALLBACK`, set by the UDP-removal release), a peer trips at three and its trip keeps QUIC on with start backoff and an immediate update check. Flipping the constant also turns on `quic/fatal_exit.rs` (dark today, no runtime switch): before a transport-fatal exit (endpoint death, driver death, planned cooldown restart) a supervised node runs the binary's registered update check, bounded at 20 s (`FATAL_EXIT_UPDATE_CHECK_TIMEOUT`, under the unit's 45 s `TimeoutStopSec`), which only pre-downloads (`ExecStopPost` installs); a stop during it exits 0. A QUIC endpoint that cannot be built then ends the node too (exit 45 when the supervisor opted in to fast-crash, else 42; the opt-in MUST be registered BEFORE the node is built, the exit runs inside `build`); an unsupervised node exits at once without the check. A hook panic is contained (exit code unchanged); a failed check never blocks the exit.
- Availability is per endpoint: Disabled, Down and Released are final for an endpoint (a node that rebuilds its endpoint holds its own settable watch that goes Down then Up; each dead endpoint's watch keeps its Down); `spawn_accept_loop` is called once per endpoint, holds no owner share and PARKS instead of returning (the monitor treats any task end as node failure).
- QUIC endpoint rebuild (`quic/rebuild.rs`, #6272; dark: `ENDPOINT_REBUILD` false unless a test turns it on, so no production node rebuilds and a supervised node exits for a restart): an unsupervised node whose endpoint died rebuilds it on its one socket after a backoff (1 s doubling to 5 min, +-20% jitter; reset only after `REBUILD_STABLE`). The rebuild loop OWNS the accept loop and attempt router (`spawn_accept_loop_with`, `spawn_attempt_router_with`) as the task `quic_endpoint_rebuild`; a task that ends while the endpoint stays up still ends the node.
- Declaration order is load-bearing: `QuicEndpoint`'s owner field MUST stay declared before the endpoint (so Released is stored first); the `QuicPathState` field MUST stay declared before `inbound_budget` in `PeerConnection`.
- Register tasks started from the transport open path with `BackgroundTaskMonitor::late_registrar()`, NOT `register()` (the monitor drains before the transport opens, so `register()` tasks go unmonitored).

Mechanism detail: docs/architecture/transport/rules-reference.md § QUIC errors, close codes and liveness (`quic/error.rs`, `quic/liveness.rs`, #5940 step e4)

### WHEN testing transport code

```
USE: SimulationSocket::bind(addr).await
This provides:
  - Deterministic packet delivery
  - Fault injection (loss, latency, reordering)
  - Time control via VirtualTime
```

## Streaming Rules

### WHEN handling large payloads

```
Threshold: Check should_use_streaming(payload_size)
Default: 64KB

Streaming path:
  1. Send metadata first (stream_id, total_size)
  2. Fragment into chunks
  3. Send chunks with sequence numbers
  4. Reassemble at receiver
```

### WHEN implementing fragment reassembly

- USE `LockFreeStreamBuffer`. Completion is in BYTES (received == `total_size`, contiguous); NEVER a fragment count.
- Reject inserts past `total_size` and empty fragments other than #1.
- Three stream types, NEVER mixed (never feed one stream to both reassembly paths): `InboundStream` and `StreamHandle` are transport-internal; above it use only `boundary::IncomingStream`.
- Match a stream to its connection by `StreamIdentity` (`IncomingStream::is`), never by buffer. `chunks()` has NO inactivity timer, ends after its first Err, and its end does not prove the byte total: count bytes yourself and bring your own inactivity timer (#5445).
- `pipe_stream` MUST re-chunk (`Rechunk`): every fragment but #1 and the last exactly full, since the receiver refuses empty fragments other than #1 and allots ceil(total / `FRAGMENT_PAYLOAD_SIZE`) + 1 slots.

Mechanism detail: docs/architecture/transport/rules-reference.md § WHEN implementing fragment reassembly

### WHEN admitting or sending a stream

- Every new stream passes `check_declared_stream_length()` (0 and > `MAX_STREAM_TOTAL_BYTES` invalid) and the per-peer `InboundStreamBudget` (shared with a QUIC path to the same peer) BEFORE any state is created from its declared length; admission and charge use the same cost.
- A refused stream id is remembered (`RefusedStreams`) so later fragments drop uncounted; do not use a forgetting cache; if a refusal cannot be remembered, close the connection. Completed streams are remembered (`completed_inbound_streams`).
- Release a charge only when ALL reassembly state is gone (via `Weak`), never on a single map removal. Evicting a legacy stream cancels it via `LegacyStreamToken`.
- Evict idle or older-than-`max_inbound_stream_age(declared)` streams: scales with length, not refreshed by traffic, never a flat constant.
- Evict streams below the progress floor (`EvictionReason::BelowRate`, counted `EvictedBelowRate`); see the progress floor rule above.
- Remove a dropped connection's unclaimed operations streams from the orphan registry. Count every refusal/eviction in the `InboundStreamOutcome` list.
- Sender: `send_stream` / `pipe_stream` return `OutboundStreamInvalidLength` (stream-scoped, NOT transient) for a length the receiver would refuse; no fragment is ever empty.

Mechanism detail: docs/architecture/transport/rules-reference.md § WHEN admitting or sending a stream

## Testing Checklist

```
□ Test encryption round-trip
□ Test tampering detection (modify encrypted packet)
□ Test wrong key rejection
□ Test NAT traversal (SimNetwork with NAT config)
□ Test keep-alive and timeout
□ Test congestion control at various RTTs
□ Test streaming with packet loss
```

## Pitfalls to Avoid

```
DON'T: Use std::time for timeouts in production code
WHY: Breaks deterministic simulation testing
USE: TimeSource trait

DON'T: Assume packets arrive in order
WHY: UDP provides no ordering guarantees
HANDLE: Reordering, duplicates, loss

DON'T: Trust packet contents before decryption
WHY: Attacker can forge UDP packets
VERIFY: Decrypt and validate AEAD tag first

DON'T: Block on socket operations
WHY: Deadlocks event loop
USE: Async socket operations with timeout
```

## Documentation

- Architecture: `docs/architecture/transport/README.md`
- Security: `docs/architecture/transport/security.md`
- Connection lifecycle: `docs/architecture/transport/connection-lifecycle.md`
- LEDBAT++: `docs/architecture/transport/design/ledbat-plus-plus.md`
- Bandwidth config: `docs/architecture/transport/configuration/bandwidth-configuration.md`
- Mechanism detail and history behind these rules: `docs/architecture/transport/rules-reference.md`
