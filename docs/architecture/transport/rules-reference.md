# Transport rules: mechanism reference

Mechanism detail, measurement history and rationale moved out of
`.claude/rules/transport.md`, which auto-loads into every agent session that
touches `crates/core/src/transport/**`. The rules file keeps each section's
heading, its rules and invariants, and a pointer here. The text below is the
original section text, moved verbatim; when it and the rules file disagree,
fix whichever is wrong in the same change.

## Congestion Control Rules

### Node-wide egress cap (#5940 decision 3)

```
DemuxSocket holds one shared EgressCap (token bucket, allowed to go into debt)
whenever global_bandwidth is present, starting at the default 1 MB/s cap on
regular peers (#6045) or disabled (rate == 0) on gateways, hosted nodes,
explicit `bandwidth-limit`, or explicit `total-bandwidth-limit = 0` so the local
dashboard can toggle a cap live (#6375). When disabled, egress_cap() returns None
after one relaxed atomic load
and QUIC's SendPacer::is_active() short-circuits before taking a clock reading.
When enabled (rate > 0), DemuxSocket charges EVERY datagram it sends. Live rate
updates serialize under LiveBandwidthControl::persist_lock (persisting
total_bandwidth_limit = 0 for Unlimited while stripping legacy bandwidth_limit
keys, and calling GlobalBandwidthManager::clear_per_connection_limit() paired
with Acquire masking via mask_bandwidth_limit / single-load per_conn_cleared on
UDP init, UDP rate updates, and QuicRateLimit) and EgressCap::rate_change_lock,
rescale empty_at_ns before publishing the new rate, bracket rate_bytes_per_sec
publication and retransmit-state resets with an even/odd rate_epoch seqlock
(read by load_rate_and_epoch() on retransmit admission), and wake queued waiters
when raising or disabling the cap.

Only stream fragment tasks WAIT for the bucket (send_stream, pipe_stream;
outbound_stream.rs::capped_attempt). With a cap, a fragment pays its
connection's bucket ONCE with TokenBucket::reserve (debt, then sleep the
exact deficit, no jitter), as the uncapped path does: PER-CONNECTION
ADMISSION IS IN ORDER. A reservation whose wait would reach the stream's
deadline is not made (TokenBucket::reserve_within, one lock) and the
stream fails at once, blamed like a deadline failure with the would-be
wait counted as connection time: a refused reservation takes no place, so
it cannot delay the fragments behind it (otherwise above
~5 x rate / 1200 streams on a connection nearly every stream fails).
Refusals are counted apart, egress_streams_refused_<cause> (connection or
other; never cap, nothing has slept for the cap before a reservation), with
gap + would-be wait as the gap, and their own WARN;
egress_streams_abandoned_<cause> means only streams that died at the
deadline. A reservation that is made and later refunded (cancel, a later
failure) does NOT move its followers up: queued waits are not recomputed.
An admitted newcomer CAN delay streams already in progress (as uncapped
and in 0.2.147); a per-connection scheduler is future work for both.
egress_long_waits_<cause> does not count refusals; read it together with
egress_streams_refused_<cause>. Only the
connection wait is checked: a
fragment can still fail on the node cap at the deadline. Otherwise the
fragment keeps the payment (ConnectionPayment) through every later wait,
on cwnd and on the cap; if the fragment is not sent it is given back,
clamped to capacity (a late refund credits at most one datagram the
refill also covered: capacity moves between connections, the node cap
holds; so no timer-slack margin is needed), and a send error after the
take does not refund it (as uncapped). Rate updates every RTT can
reorder waiters slightly, as on the uncapped reserve path; order is not
a correctness property of the cap. Then each attempt is: wait in the
node-wide cap's admission queue (StreamPacing::wait_for_admission over
EgressCap::poll_admit, the SAME queue the QUIC endpoint waits in); if it had
to wait, start again from the cwnd check, which the queue then admits at
once; then cwnd check and egress_cap::try_take back to back with no await
before the send (a take that still fails, because another sender took the
refill first, queues again). NODE-CAP ADMISSION IS IN ORDER: each waiting
stream and each waiting QUIC connection is one entry, and poll_admit admits
a waiter only when the bucket holds its datagram PLUS one for every waiter
queued ahead of it (counted up to MAX_ADMISSION_WAKERS), so a waiter that
polls first cannot take another's turn. Nothing is set aside: a waiter
ahead that has not polled yet takes its datagram from the same level when
it does. Timers (staggered by place) decide only when a waiter looks; a late
timer delays that waiter, never reorders. Without the level check, waiters
due on one tick were admitted in poll order and a re-armed waiter lost every
tie (one stream in three sent nothing in 2 s at 1524 streams). After
Admission::Waited the stream re-checks cwnd and calls again; that call
takes its turn without queueing within ADMISSION_PASS (1 ms). Without the
pass it re-queued at the back on every turn and never sent. A stream held
by cwnd past the pass, or whose take failed (an unpaced send took the
datagram first), queues again AT ITS PLACE (AdmissionWaiter::held_place, the
ticket it was admitted from, kept until a take succeeds), so neither costs
it a turn of the queue (streams_sharing_a_window_keep_their_turn_under_a_binding_cap:
worst gap one turn, 0.86 s, against two turns, 1.61 s, when it went to the
back). At most MAX_ADMISSION_WAKERS admissions are live at once; the next
waiter waits, and no live one is dropped. Every admission has a number its
waiter keeps; a waiter that polls again (a QUIC poller whose take failed, a
stream past the pass) withdraws its own, and a take never withdraws one it
did not use, so a failed send on quinn's respond path (no poll_writable)
leaves every live admission alone. A named waiter admitted on its first poll
keeps a place too (its admission's number). A withdrawn admission wakes the
next held waker, and a waiter's timer is set no later than the oldest
outstanding admission lapses, so a datagram counted for an admission that
goes unused does not leave the bucket idle. An admission stays on the queue
(QueuedWaiters::admitted) until its take or for ADMISSION_PASS, whichever
comes first: it counts ahead of every waiter that polls, and every take
leaves one datagram per outstanding admission but its own, so on a
multi-thread runtime nobody can use a datagram admitted to another sender
between its Ready and its take. Admission times are read under the queue
lock. A stream's admission is NAMED (AdmissionWaiter::named, taken with
try_take_admitted through StreamPacing::take): its take finds its own
admission or, once that lapsed, takes as a newcomer that leaves the
datagrams owed to the rest. Without names, a stream descheduled past the
pass took the datagram of a newer admission and cleared that admission as
its own (2 to 37 of 3200 takes lost in
an_admitted_take_is_not_lost_to_another_thread). A QUIC take is named too:
QuicPoller::poll_ready hands its admission number to QuicSocket::try_send
through a thread-local (quic/socket.rs HANDED_ADMISSION), relying on
freenet-quinn 0.11.13 calling poll_writable then try_send back to back on one
thread (connection.rs:1138-1145; a quinn bump must re-check it,
a_poller_hands_its_admission_to_the_transmit_that_follows). quinn's
endpoint respond (endpoint.rs:606) sends with no poll, finds no handoff and
leaves every admission alone. No take ever uses an admission it does not
name. The queue holds a waker
and a place, never bytes. So connections share the cap by their number of
waiting senders (no isolation between connections). The wait races the
stream's deadline (cut at LONG_WAIT and at PACED_WAIT_DEADLINE, check()
after each cut), so abandonment and its counters mean what they did. Past
MAX_ADMISSION_WAKERS (1024) queued waiters, newer ones hold no waker but
keep their place and their staggered timer; no waiter is evicted (evicting
the oldest sent the longest waiters to the back, and 500 of 1524 streams
sent once in 2 s). A waiter's place is counted under the queue lock up to
MAX_ADMISSION_WAKERS + 1 (so at most 1025 steps per poll, however long the
queue), and its timer's stagger is clamped to MAX_ADMISSION_WAKERS so
quic::socket::cap_hold_validity still bounds a QUIC transmit's next poll; a
waiter further back wakes early and waits again: it is never admitted while
more than MAX_ADMISSION_WAKERS are ahead of it, whatever the level (the
clamp is for the timer only, pinned by
a_waiter_past_the_count_bound_is_not_admitted_by_a_large_burst). The kept connection
payment can be stale after a cwnd or cap wait (the bucket refills under
it): a connection may then exceed its bucket by one datagram per waiting
stream. That moves capacity between connections only; the node cap is
unaffected.
NEVER put a reservation on the NODE cap (earlier reservation/hold models
there leaked capacity). 0.2.148 used try_take + jittered retry on
the per-connection bucket too; the race starved streams on busy connections
past 5 s (every abandonment on capped peers was `connection`, failures
doubled on the busiest capped peer). The node cap kept that race (try_take
+ jittered retry) until #6112, on the reasoning that its waiters were all
streams, equally unordered. It stopped being neutral once QUIC shared the
cap: QUIC waits in the queue, so it won contended refills, and with the
default minimum (below) a QUIC path took about 462 kB/s and a UDP stream
38 kB/s of a 500 kB/s cap (40 seeds). The 0.2.148 lesson applies: a random
race among waiters starves the unlucky ones, so stream waiters now queue
too (249 and 251 kB/s measured the same way). StreamPacing (one per stream, only with
a cap) measures the gap since the stream's previous fragment was sent, the
gap the receiver's STREAM_INACTIVITY_TIMEOUT times, and is checked BEFORE
every take and after every sleep, and on every poll of the cwnd wait: at
PACED_WAIT_DEADLINE (5 s) the stream fails, stream-scoped, with its flight
released, and the fragment is not sent. The deadline also applies to the
first fragment, which the receiver does not time (its 5 s timer starts when
fragment #1 arrives; before that it waits up to STREAM_CLAIM_TIMEOUT, 60 s, or less on GET relays/FetchCode capped by relay_deadline, #5829).
That is deliberate admission control: a stream that cannot get one slot in
5 s fails fast and the operation retries elsewhere. The overload drop-off
has the same shape as 0.2.147 (the receiver's timeout) but fails fast.
In pipe_stream the first gap starts when the first upstream chunk arrives
(pipe_stream's own 5 s upstream inactivity select bounds that wait), and
from fragment #2 on, time waiting on the upstream stream counts toward the
gap and is attributed to `other`. On capped nodes a stream that hits the
paced deadline while cwnd-limited is counted in egress_streams_abandoned_*,
not in the cwnd-abort counter (stream_send_abort_cwnd); a cwnd timeout
(CWND_WAIT_TIMEOUT, 3 s) that comes first is still counted there. The take is PACED_TAKE_BYTES (MAX_PACKET_SIZE); the socket
returns what the datagram did not use (Socket::send_to_paced), and all of it
on a failed send. Without a cap the per-connection bucket keeps its old
reserve-and-sleep path. Everything else goes through plain send_to and is
charged once sent (a failed send is not charged), into debt.

NEVER add a wait to: the listener loop, the handshake tasks
(gateway_connection / traverse_nat), the keepalive task, outbound_short_message
(it runs inline in peer_connection_listener, whose drain loop would stop
polling recv), or anything inside PeerConnection::recv (ACKs, Pong, receipts,
retransmits, ack_ok). recv is a cancellable select! branch that changes state
before it sends (answered_connection_ack, receipts taken before the NoOp).
The one wait on another task's queue in the listener loop is its hand-over to
the event loop's conn_events (hand_over_conn_event in p2p_protoc.rs), which
must keep servicing the outbound queue rx while it waits.

Unpaced debt is capped at DEBT_LIMIT (1 s at the cap); the rest is forgiven
(sent uncharged) and counted. Over any interval ending at a paced send the
node sends at most burst + rate x interval + bytes forgiven in the
interval. Invariant: nothing is reserved on the NODE cap while a sender
waits; it holds no node-wide capacity in the queue, and is charged there only
at its send (it does hold its per-connection reservation, see above). Between
its admission and its take an admitted sender holds one datagram, for at most
ADMISSION_PASS (1 ms): every other take leaves it in the bucket. Gaps
that reach LONG_WAIT
(2.5 s) and abandoned streams are counted by what took most of the gap
(WaitCause: cap, connection = the connection's own bucket, other = cwnd, the
upstream stream for relayed streams, and the rest): egress_long_waits_<cause>,
egress_streams_abandoned_<cause>, egress_streams_refused_<cause>. Each has
its own rate-limited WARN with one line per cause seen since the last, each
with its count and remedy; the per-stream abandonment line is at debug. A
stream abandoned at the deadline (the cwnd-wait check or a capped Abandon)
signals StreamSendOutcome::EgressAbandoned on its completion_tx, not
Dropped, so the UPDATE broadcast counters can name the cause per contract
(#6143). Every consumer treats any outcome other than Delivered as not
delivered; keep it that way when adding a variant. The
cap counts UDP payload, not IP/UDP headers.
EgressCap::poll_admit is the poll form for a sender that is polled (the QUIC
endpoint's UdpPoller, #5940): Ready exactly when try_take would succeed at
that instant (one shared predicate, `admits`), else Pending with a timer on
the cap's TimeSource, kept in the caller's AdmissionWaiter. The timer is
STAGGERED: deficit plus one WAKE_DATAGRAM_BYTES of refill per waiter queued
ahead, so N waiters with one deficit wake one per datagram of refill, oldest
first, not all N at once. While Pending the cap also holds the caller's
waker (at most MAX_ADMISSION_WAKERS; past it a newer waiter is queued with
no waker and relies on its timer, and no entry is dropped); a waiter keeps its queue place across
polls, and dropping an AdmissionWaiter removes its entry, so a closed
connection cannot absorb a wake. Bytes given back (a take that sent less, or a failed send)
wake one held waker per WAKE_DATAGRAM_BYTES (1200, the QUIC datagram) the
bucket then holds, and none if it holds less, so legacy give-backs cost N
waiting QUIC connections nothing until a datagram fits; wakers are woken
after the lock is released, oldest holder first; the woken keep their
places. An admission wakes the oldest waiter still holding a waker (the
next in line, AdmissionQueue::try_admit), one wake per admission: a waiter's
timer is set from its place when it last polled, and waiters that left
ahead of it since (streams failing at their deadline) make it late. Without
that wake, 300 streams on a 64 KiB/s cap, failing at their deadline and
retrying, used 18% of the refill; with it, 100%. An admitted waiter took the slot reserved for it, so
nobody behind it moves; a waiter dropped while queued wakes the next
MAX_FOLLOWERS_WOKEN_PER_LEAVE (8) behind it so each re-polls to its new
place (AdmissionQueue::leave), so N closes cost at most 8 N wakes. Waiters
further back stay up to one datagram late per such drop until they next
poll. No waiter wakes before
the bucket can admit it. It takes
nothing; the QUIC socket takes with
try_take and sends with DemuxSocket::try_send_to_paced, so its datagram is
charged once, by the take. Every take is at most one datagram, within the
burst (QUIC: one segment per transmit, debug-asserted), so the bound above
holds exactly.
The cap is built on RealTime in production and in a simulated node without
QUIC, because the listener and its connections run on RealTime there: a
VirtualTime cap would compute deficits on another clock than its UDP
waiters sleep and time out on. The QUIC endpoint must run on the cap's
clock, because a hold's age is measured on the path's clock against a bound
in the cap's time. In a simulation the endpoint runs on the network's VirtualTime, so
bind_udp_listener builds a simulated QUIC node's cap on that VirtualTime
too (D-2a); the same node's UDP stream senders still time on RealTime
until the legacy path is removed.
Tests assert on per-cap EgressCap::stats(), never the global counters.
```

### Retransmit cap (legacy UDP, #6147)

```
With a cap, RTO resends and TLP probes go through EgressCap::admit_retransmit
from the resend arm of PeerConnection::recv: NO await, NO lock (share meter
CAS, then bucket CAS; a bucket refusal only refunds the share). Takes only
while retransmits < RETX_SHARE_PERCENT (50%) of the rate over
RETX_SHARE_WINDOW (1 s, at least one datagram) AND bucket debt after the take
<= RETX_DEBT_LIMIT (100 ms). Nothing retransmitted is forgiven.
Refused RTO resend: state UNCHANGED (count, backoff, send time), timer
re-armed at max(wait, RETX_DEFER_MIN = 2 ms), capped at the deferral limit:
once the CONNECTION's resends have been refused for RETX_DEFER_LIMIT_RTOS (1)
effective RTO in a row (RetxDeferral: from the first refusal, not the RTO
deadline, since a backoff reset moves every deadline; per connection, not
per packet, since only the queue head is asked) every due resend goes
UNCAPPED (charged unpaced) until the cap takes one or nothing due is
refused. Do NOT remove that limit: the count moves only when a
resend goes, so an unbounded deferral (unpaced debt > 100 ms, or a tiny cap)
never abandons the packet and pins flight (#4345). Refused probe: skipped,
marked probed. Abandonment never asks the cap. No cap -> nothing asked.
A SHARE refusal BOOKS the next slot in the share (RetxDeferral,
at most one booking per connection; refunded on run end, which an ack leads
to, on a dropped take and on going uncapped; a closed connection loses at
most that one datagram), so waiting connections wake one per slot; a BUCKET
refusal waits for the next free datagram time among bucket-refused
retransmits, two slots per datagram time (retx_bucket_next_ns, RETX_BUCKET_SPACING_DIV = 2; a timing hint, nothing paid; its lead is clamped to half the deferral limit, since slots are never handed back). Booking on
bucket refusals too was tried and cost 1 MB/s storm streams (383 vs 550):
it paced bucket-limited repairs at the share rate. Without
it they all woke on the same deficit and node-wide wakes grew with N (97k/s
at 256 connections); pinned by
share_waiters_wake_once_per_slot_whatever_their_number. Booking, take and
refund are atomics only: nothing under the sent_tracker lock takes a lock.
Counters: egress_retransmits_deferred (refusals, not packets),
egress_retransmits_uncapped(_bytes), egress_probes_skipped.
The share is NODE-WIDE: one lossy peer can use it; the deferral limit bounds
how long another connection's resend is held (one RTO).
Flight bound: (M+1) x (60 s RTO cap + PTO + floor + yield) + min(all
remaining retransmits at the share, (M+1) x (one RTO + uncapped drain));
derivation term by term in the flight_drain_bound rustdoc; pinned by
link_model::storm_tests::flight_drain_bound and
sent_packet_tracker::held_cap_debt_cannot_stop_abandonment.
```

### Flight-size release invariant (issue #4345)

```
Charge-side invariant (issue #5852):
  - Every tracked UDP send (`packet_sending_paced` on both `Either::Left` and
    `Either::Right`, and `UdpSender::send_tracked`) MUST call
    `on_send_with_token(packet_size)` immediately before `report_sent_tagged`,
    outside `sent_tracker.lock()`, with no `.await` between them, and ONLY
    after `socket.send_to` / `send_to_paced` succeeds.
  - Never pre-charge before serialization or `send_to`: serialization errors,
    transient `send_to` errors, and dropped/cancelled futures then leave zero
    bytes charged and do not mutate BBR's `delivery_sampler`.
  - On `packet_sending_paced`'s `Either::Right` split-receipts branch, charging
    right after the payload datagram succeeds (and before `send_untracked_receipts`)
    ensures that if a trailing receipt `NoOp` fails, the sent payload stays
    charged once and tracked once, avoiding both leaks and double-releases.
  - Charging before `sent_tracker.lock()` establishes happens-before to any
    concurrent ACK, abandon, or `drop_stream` release (even with `Relaxed`
    flightsize atomics in LEDBAT/FixedRate).

Flight size has THREE release paths. ACK is the normal one; the other two
exist so a stream whose ACKs never arrive (lossy path / starved reverse-ACK
channel) cannot pin flight size at cwnd and stall every subsequent stream
(the #4345 "cwnd wait timeout" / "no fragments received" failure):

  1. ACK — report_received_receipts returns the packet size; the recv loop
     calls on_ack* which decrements flight size.
  2. ABANDON — after MAX_PACKET_RETRANSMITS with no ACK, SentPacketTracker
     returns ResendAction::Abandon and the recv loop calls
     CongestionControl::release_flightsize(len). Bounds the worst case for a
     black-holed individual packet.
  3. STREAM ABORT (drop_stream) — when an outbound stream aborts (cwnd-wait
     timeout, upstream stall/error, or mid-send failure in
     outbound_stream.rs), release_aborted_stream_flightsize() calls
     SentPacketTracker::drop_stream(stream_id), which removes ALL of that
     stream's still-tracked packets and returns their byte total; the abort
     then release_flightsize(total). This frees the stranded bytes in one
     shot instead of waiting ~6s for each fragment to abandon individually.
     The cwnd-wait abort answers the stream's completion with
     StreamSendOutcome::Dropped (#6592), so a sender that waits on it (the
     PUT originator-loopback relay) learns of the failure at once.

Each in-flight packet is released EXACTLY ONCE across these paths, because
drop_stream / Abandon / ACK each REMOVE the packet from pending_receipts; a
packet absent from pending_receipts yields no ack-info and cannot abandon.

  - on_timeout() applies the cwnd loss response only; it MUST NOT change
    flight size (the timed-out packet is immediately re-sent and stays in
    flight). Do NOT reintroduce a decrement-on-RTO + re-add-on-resend pair —
    the recv loop always re-sends on RTO, so that is net-zero and does not
    drain a never-ACKed packet.
  - get_resend KEEPS a resent packet in pending_receipts (clones the payload,
    refreshes send-time in place). This is what lets a concurrent drop_stream
    (spawned abort task) still see and release an in-flight-being-resent
    packet. Pure tracker bookkeeping — it does NOT touch flight size.
  - The recv loop's resend re-registration MUST use refresh_sent_packet
    (update-only, no-op if the packet was already removed), NOT
    report_sent_packet (insert-capable). Using the insert path would
    RESURRECT a packet that a concurrent drop_stream just removed+released,
    and a later ACK/abandon of that zombie would release its bytes a SECOND
    time (flight-size under-count). See #4345 stage-2 review.
  - Retransmissions MUST stay bounded. Do not make retransmit infinite again.
```

### Shadow per-peer RTT registry (issue #4074, Phases 1 + 1.5)

`transport/rolling_rtt_stats.rs` maintains a process-wide
`SHADOW_RTT_REGISTRY` (`DashMap<SocketAddr, Arc<dyn RttSnapshotProvider>>`)
populated by `RollingRttStatsHandle` in every `RemoteConnection`. The
coalesced 1Hz `telemetry_and_bandwidth_sampler` task spawned from
`p2p_impl.rs` (registered with `BackgroundTaskMonitor`) drives
`RttAggregator` when telemetry is enabled outside test environments,
emitting a `shadow_rtt_aggregate` event both as `tracing::debug!` (file-log
mirror; visible via `RUST_LOG=…=debug` in debug builds, compiled
out entirely in release builds via the `release_max_level_info`
feature in `crates/core/Cargo.toml`) and via
`send_standalone_event_with_peer_id` so it reaches the OTLP
collector regardless of log level, tagged with the local node id
so the collector can disaggregate samples per reporting node. All
five shadow rollups are listed in `telemetry::PERIODIC_EVENT_TYPES`,
so the telemetry rate limiter admits them without consuming the
operational cap (#6001). A new emitter belongs on that list only if
a fixed timer bounds it.

`transport/reference_ping.rs` runs an analogous 1Hz loop
(`reference_ping` background task) that probes a fixed external
target (default `1.1.1.1:53`) over UDP with a synthetic DNS query
and feeds the RTT into a parallel `RollingRttStats`. It emits
`shadow_reference_ping` events with the same shape and the same
local-peer-id tag. The point is to separate "overlay multi-hop
queueing baseline" (visible only in the per-peer signal) from
"local uplink contention" (visible in both signals simultaneously),
which the Phase 1 analysis posted on #4074 showed Phase 1 alone
cannot answer.

The reference-ping spawn is **opt-in**: gated by
`telemetry.reference-ping-enabled` (default `false`). Production
gateway configs set it to `true`; developer machines and
integration tests leave it off so they don't fire DNS traffic
from CI runners (which would perturb timing-sensitive multi-node
tests, see PR #4292 root-cause). The shadow aggregators run inside
the coalesced 1Hz sampler whenever `telemetry.enabled && !is_test_environment`.

### Transport-redesign baseline telemetry (`transport_snapshot`)

`TRANSPORT_METRICS` carries period counters for loss and ACK overhead
(`packets_sent`, `packets_retransmitted`, `bytes_retransmitted`,
`packets_abandoned`, `rto_expiries`, `tlp_probes`, `standalone_ack_*`), NAT failure causes
(`nat_fail_*`, which sum to `nat_traversal_failed_error + _version` with a
different version/non-version split, plus up to 8 per-attempt
`nat_fail_samples` per period with the sub-reason and what the attempt saw;
OUTBOUND traversals only), an endpoint-dependent-mapping signal
(`observed_addr_*`: each handshake ack's view of our address, compared only
across DIFFERENT reporters in the same address family, IPv4-mapped v6
treated as v4; counts only, never the address; per period, so it resets; a
NAT rebinding between two reporters' reports is indistinguishable from
EDM), final-ACK timing (`transfers_acked`, `*_transfer_ack_time_ms`) and
the listener-to-connection queue (`inbound_queue_depth_hwm`, `_drops`) and
inbound stream refusals / evictions by reason (`inbound_stream_<label>`, one
per `InboundStreamOutcome`; the never-reset twin feeds the opt-in OTel
`freenet.transport.inbound_stream_limits`, which must not observe the period
counters), NAT traversals by why they were started (`nat_attempts_<label>`,
`nat_established_<label>`, one per `NatAttemptOrigin`, and `origin` on each
`nat_fail_samples` entry; the origin is threaded internally from each
`NodeEvent::ConnectPeer` through `OutboundConnector::connect` and
`ConnectionStart`, never on the wire; a dial to a configured gateway is
always `gateway`, and `ring_peer_no_transport` is the event loop's dial to a
ring peer whose transport was lost, since cached-peer joins never dial
(#5954)), intro packets a non-gateway drops as unknown (`stray_intro_<label>`:
the exact address's traversal timed out (no_response, undecryptable or
incomplete; not other failures) in the last 10 s,
a traversal to another port of the IP is running (endpoint-dependent mapping
OR another peer behind the same IP, e.g. CGNAT; it cannot tell them apart), or
neither; the recent failures are a listener-owned table bounded by count and
TTL, and early evictions are counted in `stray_intro_failures_evicted`) and CONNECT
joiner dial-queue waits (`dial_queue_wait_<label>`, coarse buckets around the
3 s punch window) and inbound datagrams by first byte (`demux_<label>`, one per
`DemuxClass`: `legacy` passes through, `quic` and `other` are counted and
dropped or, for `quic`, queued for the QUIC ingress; each `quic` one is also
counted once by what happened to it, `quic_ingress_<label>`, one per
`QuicIngressOutcome`; see "Socket Abstraction Rules") and outbound datagrams by how the
node-wide egress cap paced them (`egress_<label>`, one per `EgressDecision`,
plus `egress_bytes`, `egress_bytes_waited`, `egress_wait_us_sum` / `_max`,
`egress_long_waits_<cause>`, `egress_streams_abandoned_<cause>`,
`egress_streams_refused_<cause>`, `egress_debt_hwm_bytes`,
`egress_debt_forgiven_bytes`; all zero without
`total-bandwidth-limit`), QUIC upgrade control messages received
(`upgrade_control_received`), Decline replies held back
(`upgrade_decline_suppressed`) and handshake-completion packets
(hole-punch, or the ack wait after answering an intro: a gateway admitting a
joiner, or a peer accepting a restarted peer) dropped, one count per
packet, because they were not encrypted under the attempt's inbound
session key (`handshake_unauthenticated_dropped`), QUIC endpoint deaths
(`quic_endpoint_down`), panics the QUIC socket adapter caught
(`quic_adapter_panicked`, once per endpoint; the process keeps running
and no breaker state is left), QUIC crash-loop breaker trips at startup
(`quic_breaker_trips`; for every peer, a gateway on Windows and a gateway on a
unix platform with no boot identity (anything but Linux and macOS), counted for
runs in a row (two on a peer while UDP exists, so that when a release's
crashes are all QUIC panics it trips before the post-update rollback's three
crashes, which count any crash; three on a gateway) that ended
within ten minutes after recording a panic in QUIC code (quinn, quinn-proto or
transport/quic, by panic location), each starting within 24 h of the one before,
and for a gateway on Linux or macOS for any abnormal end of a QUIC-enabled run,
not only a QUIC fault;
a trip keeps QUIC off for 24 h on a peer and 15 min on a gateway (`BreakerRole`),
doubling on repeat trips up to 4 h, and a gateway run with FREENET_SUPERVISED=1
restarts itself at the cooldown's end; see
`quic/breaker.rs`) and whether the breaker keeps QUIC
off in this process (`quic_breaker_suppressed`, a state that is never reset and
is not activity by itself) and the endpoint's state (`quic_endpoint`: `up`, or
`off_config`, `off_platform`, `off_abort`, `off_bind`, `off_breaker`, or `died`;
`unknown` before the node reaches the bind; set at startup after the breaker
gate, at the bind, and at the endpoint's death, which is final for the process unless the node rebuilds its endpoint (see "QUIC endpoint rebuild", dark by default);
a state that is never reset and is not activity by itself) and QUIC connections this node closed, by close code
(`quic_close_sent_<label>`, one per `QuicCloseCode`), the QUIC-native connect
offer and decision (`connect_native_offered_{zero,nonzero}` built as joiner,
`connect_native_decided_{native,udp}` made as acceptor for an offered request,
`connect_native_decision_{without_offer,native_unsupported}` for a `Native`
decision a joiner could not use, `connect_native_decision_over_cap` for one
dropped unanswered past the per-CONNECT cap on refused acceptors,
`connect_native_setup_<label>` for how each native setup ended (one per
`NativeSetupOutcome`), `connect_native_demotions` and
`connect_native_acceptor_demotions` (retired, always 0 since the release
that removed native demotion; the keys stay because the snapshot JSON is
additive and older nodes still report them),
`connect_native_admission_refused` for each native setup it did not admit as
acceptor, `connect_native_refused_decided_udp` for each of those it decided
UDP for instead (all of them while UDP exists), and
`connect_native_setup_declined` for each time, without UDP, it declined a
joiner for that reason so the CONNECT went on or was rejected (#6615;
always 0 while UDP exists, and counted again when a retried request is
declined again),
`connect_native_admission_control_dropped` for each control pair it left out
of the arms as acceptor for lack of setup room,
`connect_native_rescued_by_udp_{joiner,acceptor}` for each UDP dial that
connected after a native setup that failed ON THE PATH (timed out,
handshake failed, Hello lost: `says_native_failed_on_path`; R5: a connection a
node without UDP would not have made). A local refusal (punch budget,
setups full, too late) is not a rescue, on either side: the native outcome
reaches the connect op as `ConnectResult`'s error (`Err(Some(outcome))`,
`Err(None)` for UDP and local failures) and both sides test it with
`op_ctx_task::native_path_failed`.
`connect_native_fallback_connected_{joiner,acceptor}` counts every UDP dial
that connected after ANY failed native setup (path failure, local refusal,
Hello mismatch): the joins a node without UDP would lose. Phase D's gate
reads the SUM of the joiner and acceptor sides of THIS counter: each side
counts the UDP dial of its own that connected, and whichever dial makes the
connection first counts it and the other counts nothing (in
test_quic_native_symmetric_nat_pairs_fail_and_nodes_still_join the joiner
side is 0 and the acceptor side 3, so neither alone is the figure; that test
counts from the run's own wire trace, since the process-wide counters are
shared by every sim in a plain `cargo test` process). It does not
read the rescue counter, which is only the path-failure
subset, `connect_native_both_dials_connected_{udp,native}_first`
for a native dial and the UDP dial beside it that both connected (the native
one kept), `connect_native_survivor_{swapped,udp_dropped}` for each
survivor-rule decision, and the last offer as states
`connect_native_offer_{level,percent,ready}`; see
`operations/connect/native.rs`) and the shadow-mode upgrade
telemetry (below, "Upgrade telemetry"). Each label set is declared once in a
`labelled_counters!` list, so a new variant needs a snapshot field. Hot
path writes are single relaxed atomics; `SentPacketTracker` keeps an
`rto_expiries` count and a bounded per-stream final-ACK watch, both
observation only.

Per-connection inbound concurrency (`inbound_concurrency_*`,
`peer_connection/inbound_concurrency.rs`) estimates, at each inbound short
message and each newly admitted inbound stream, the QUIC uni streams the
connection would hold: open inbound streams plus packets still queued for it
plus short messages that arrived within SRTT + 25 ms. Arrival is when the
listener queued the packet (`InboundPacket::queued_nanos`, on the listener's
clock, which its connections share), stamped at two sites:
`try_send_established`, and `forward_handshake_buffered` for packets a
handshake buffered (those share one stamp, which raises the estimate for a new
connection). Arrivals are remembered for a fixed 2 s horizon (at most
1024), so a growing SRTT can count earlier ones again. Per snapshot window
(`transport_snapshot_interval_secs`, default 30 s) it reports the connections
sampled (only those that received a short message or had a stream admitted in
the window), how many peaked at 8 / 16 / 32 / 64 / 128 / 256 or more, and the
largest estimate (the levels are fixed so the series stays comparable across
releases; `MAX_UNI_STREAMS` is 64 since 2026-10-26, so `ge_64` counts the
connections that would reach it, and `ge_128` / `ge_256` are kept for
continuity); keys are uploaded only when non-zero, and `conns_sampled` is
the only activity term. It is an estimate built to err high, not a strict
upper bound; the known undercounts (a sample skipped at a window boundary,
arrivals older than the horizon or past the 1024 cap, streams the 1024-stream
budget refused) are listed in the module doc. So `ge_T / conns_sampled` can
support LOWERING `MAX_UNI_STREAMS` (`quic/config.rs`), never raising it; a
limit that is too low costs only sender back-pressure. Shadow mode carries no
data, so it measures nothing about the value; rollout step 3 (data on a slice
of pairs, see "QUIC rollout") is the first measurement on real QUIC. The gauge says nothing about the memory
a peer opening streams on purpose can hold (the per-path ceiling's job). `inbound_concurrency_max` is diagnostic
only (one peer can drive it to the cap with a burst or an inflated RTT). The
counts sit under one mutex taken only on a connection's first sample of a
window or a new peak, and by the snapshot, which advances the window and
drains them together; do not split them back into separate atomics, which
let a sample racing the snapshot produce rows with `ge_T > conns_sampled`.

`CONN_RTT_REGISTRY` (`rolling_rtt_stats.rs`) holds one `ConnRttGauge` per live
connection (owned by `RollingRttStatsHandle`) for the snapshot's
cross-connection SRTT / min-RTT percentiles. A connection's snapshot SRTT may
be an unloaded keep-alive value; for bufferbloat analysis use the per-transfer
`final_srtt_ms` vs `min_rtt_ms` on `transfer_completed` (and, for large QUIC
transfers, `transfer_completed_large`). Same rule as the shadow
registry: written from the recv loop, read only by telemetry, NEVER by the
data path.

Transfer events take `final_srtt_ms` and `total_timeouts` from the
connection's sent-packet tracker, not the congestion controller (FixedRate
reports zero RTT/loss), add `min_rtt_ms` and `peak_flightsize_bytes`
(queueing delay), and report cwnd as null when the controller has no
bounded window. `Ring::prune_connection` and `NodeEvent::DropConnection`
take a `DisconnectReason`: pass the real cause (`Timeout` for the idle
timeout, `NetworkError` for transport failures, `Pruned` only for local
topology management; the full list is on `DisconnectReason`). Disconnect
byte totals are this connection's: the ring `Connection` records the
per-peer totals when it joins and the event reports the difference.

### Release census (`join_versions`, #5940)

`transport/join_versions.rs` emits `join_versions` once per
`JOIN_VERSIONS_INTERVAL` (1 h, listed in `PERIODIC_EVENT_TYPES`), only when
telemetry is on, so the QUIC-only plan can see which releases are out there,
including nodes whose own telemetry is off. `gateway_joins` (gateways only)
counts each SUCCESSFUL inbound gateway handshake by transport and the joiner's
version, at the listener's `complete_gateway_handshake` success arm, never at
intro receipt (an intro is spoofable); it is process-wide (`GATEWAY_JOINS`) and
resets at each emission. `neighbours` (every node) is a snapshot of live ring
connections by peer version (`ConnectionManager::live_neighbour_versions`), so
reconnects do not skew it. A version is bucketed relative to this build
(`OWN_VERSION`, `OWN_FLOOR`, the values `PROTOC_VERSION` encodes): the exact
version for this major.minor and a patch in `own_patch - 31 ..= own_patch`;
when the floor is in an earlier series (format 2, #6189), also the exact
version for the floor's major.minor and a patch in `floor_patch ..=
floor_patch + 31`; else `older`, `newer` or `unknown` (no version). That is at
most 67 labels whatever a peer sends (35 while the floor shares this
series), held in fixed arrays. No keys,
no addresses; in `gateway_joins` a count of 1 to 4 is reported as `"<5"`, and
zero counts are omitted in both maps. Transport `legacy_intro` is today's UDP
handshake; `native` is a QUIC-native join, counted by a gateway when its
native dial gives a connection (zero in production until native connects
are on). It is not a `KnownShadowRollup`: its admission and drop
counts are in the per-type `tel_t` row like any other event.
`scripts/gateway_joins_below_floor.sh` reads `gateway_joins` for the
minimum-compatible-version raise procedure in docs/RELEASING.md; a Rust test in
`join_versions.rs` pins the names it depends on.

### Shadow demand / queue / OS-counter / class telemetry (Phase 1.6)

`transport/shadow_demand.rs` adds the *demand* side of the floor
analysis. Three process-wide observation hooks are written from the
hot send path with a single relaxed atomic add each, and read only
by the coalesced 1Hz `telemetry_and_bandwidth_sampler` task:

- **Outbound class counters** (`record_outbound`): cumulative bytes
  split into must-flow / short / bulk. `classify()` keys off the
  `SymmetricMessagePayload` variant — `StreamFragment` is `Bulk`
  (the only class the token bucket meters, i.e. the only slowable
  traffic), `ShortMessage` is `Short` (opaque serialized `NetMessage`
  — small contract op or control plane, unsplittable at the transport
  layer), and `Ping`/`Pong`/`NoOp`/`AckConnection`/`Upgrade` are
  `MustFlow`.
  Tagged at `packet_sending` (covers `ShortMessage` /
  `StreamFragment`) plus the bypass sites `send_pong`, the
  keep-alive `Ping`, and the ack-only `NoOp` (`PeerConnection::noop`,
  untracked since #5795). The split is a classified *subset* of the node
  total: it excludes retransmits, handshake/intro `AckConnection`, and
  standalone connection ACKs, which are still counted in
  `cumulative_bytes_sent` (the `shadow_rate_demand` total) but not the
  per-class breakdown.
- **Broadcast-queue depth gauge** (`record_broadcast_queue_depth`):
  updated by `node/network_bridge/broadcast_queue.rs` under its own
  queue lock, so the shadow reader never contends on the queue mutex.
- **Global-bandwidth handle** (`register_global_bandwidth`): a `Weak`
  to the node's `GlobalBandwidthManager`, registered at construction
  in `p2p_protoc.rs`, so the demand aggregator can read the effective
  aggregate rate `R`: present whenever a node-wide cap is active
  (including the 1 MB/s peer default, #6045); null when uncapped
  (gateways, hosted nodes, explicit `bandwidth-limit`, or
  `total_bandwidth_limit = 0`).

Inside the same coalesced 1Hz `telemetry_and_bandwidth_sampler` task
(spawned from `p2p_impl.rs` and registered with `BackgroundTaskMonitor`),
`DemandAggregator` and `OutboundClassAggregator` run whenever telemetry is
enabled outside test environments and emit `shadow_rate_demand`
(achieved throughput vs `R`, active-connection count, broadcast-queue
depth) and `shadow_outbound_class` (the must-flow / short / bulk byte
split). Same OTLP shape and peer-id tagging as `shadow_rtt_aggregate`.

`transport/shadow_iface_tx.rs` adds the OS-interface counter: a 1Hz
read of Linux `/proc/net/dev` summing non-loopback `tx_bytes`, emitting
`shadow_iface_tx` with the derived `op = total_tx − freenet_own_tx`
(`freenet_own_tx` = `TRANSPORT_METRICS.cumulative_bytes_sent`). It is
**opt-in and best-effort**: gated by `telemetry.iface-tx-enabled`
(default `false`, same gating as reference-ping); if `/proc/net/dev`
is unavailable the tick is silently omitted, never blocking.

The class tagging is the only Phase 1.6 hook that touches the hot send
path; it is a single relaxed atomic add per packet (no allocation, no
lock, no blocking). Everything else is read from the coalesced 1Hz
sampler task (and the opt-in `shadow_iface_tx` task when enabled).

```
NEVER read SHADOW_RTT_REGISTRY, cross_connection_median_inflation,
the reference_ping stats, OR the Phase 1.6 shadow_demand counters /
broadcast-depth gauge / registered bandwidth handle from the
production data path (rate limiter, retry, congestion control). The
hot path only WRITES the cheap class counters; all reads happen in
the aggregator tasks. They exist only for the staged rollout in
#4074:
  Phase 1   → observation only — per-peer overlay RTT (current)
  Phase 1.5 → observation only — adds reference-path RTT + peer_id
              tagging so signals can be disaggregated per node and
              the overlay-vs-uplink confound can be tested
  Phase 1.6 → observation only — adds outbound demand vs R, broadcast
              queue depth, OS interface tx (op = total − own), and the
              must-flow-vs-bulk outbound split
  Phase 2   → shadow controller, still no behaviour change
  Phase 3   → opt-in flag
  Phase 4   → default switch only after Phase 3 shows improvement
```

## Connection Lifecycle Rules

### WHEN establishing connections

```
NAT traversal:
  1. Send multiple intro packets — `NAT_TRAVERSAL_MAX_ATTEMPTS` (40 in release builds, 10 under `cfg(test)`) at a ~250 ms cadence (200 ms receive wait + 50 ms `INITIAL_INTERVAL`), capped by a 3 s `overall_deadline` (so ~12 attempts at production settings)
  2. Use exponential backoff: 50ms → 300ms → 1s → 5s
  3. First relay observes external address (ObservedAddress msg)
  4. Gateway intros from unknown addresses: a global decrypt bucket (400/s, burst 100) before any X25519 decrypt; a group (IPv4 address, IPv6 /64; in `test`/`testing` builds a loopback or unspecified sender is its own group per socket address, because every simulation node shares `::1` and would otherwise be one group held to half of each ramp window) that has caused 32 decrypts in 10 s is demoted (it takes a token only from the upper half of the bucket, plus one per second below it; demotion never stops a group entirely); during the restart ramp an intro arriving once the window's slots are taken is refused before decrypt, and each group takes at most half of each window, so a group can be refused for the rest of a window; at most 1024 pending handshakes, evicting the oldest at the limit (never a restart handshake the remote has answered; if only those are pending, the new one is refused). An intro from an address recently refused for its version takes the same path, after a 1/s per-IP:port limit, when the gateway has no state (or only a closed one) at the address; otherwise (a non-gateway, or a gateway with a live state such as a NAT traversal there) it is decrypted after that limit and a decrypt token, and a compatible one clears the entry and is routed as usual. Any other packet from such an address is dropped, unless this node is dialling the address or has a session there: then it is routed as usual, because a remote that only answers a dial (a gateway) sends no intro. A dial that connects clears the entry; one that fails leaves it
  5. Gateway ramp-up: 5/s for 30s, 20/s for 2min, unlimited after (per path; native admission has its own ramp, see "WHEN admitting native joiners")
     (prevents thundering herd after gateway restart)

Handshake send failures (#5871):
  → In the intro resend loop a failed `send_to` counts as a lost datagram,
    not an abort. When the attempt runs to its deadline, it ends with
    `SendFailed` if the last send failed, and the final warn carries
    `failed_sends` and the last OS error either way.
  → The gateway success ack and the joiner's final ack are one-shot and fail
    via `SendFailed` at once. The best-effort version-mismatch ack only
    logs, so the peer is still recorded as outdated.
  → Never map a send error to `ChannelClosed`.

Hole-punch completion (traverse_nat's RemoteInbound arm, the side that
answered the remote's intro):
  → Completes only on a packet encrypted under this attempt's inbound
    session key. The success ack is unchanged here; a follow-up changes it.
  → Any other packet is dropped and counted once per packet
    (`handshake_unauthenticated_dropped`). The attempt goes back to
    receiving without sending, within the current receive window, so
    dropped packets cause no extra acks and do not delay the paced ones.
    It stays pending until a packet under the key arrives or the
    deadline passes.
  → Every release encrypts the packets that complete this arm under that
    key, so the check needs no version gate and no wire change. Tests run
    a peer with the earlier rule (complete on any non-intro packet)
    through LEGACY_HANDSHAKE_COMPLETION to check interop both ways, and
    REMOTE_INBOUND_COMPLETIONS records which peer completed in this arm.
  → Its logs, like every traverse_nat log, carry direction = "outbound"
    even though this side is answering; the drop log adds
    arm = "remote_inbound".

The completing packet (RemoteInbound and gateway_connection):
  → The remote's last ack is sent once. If it is lost or late, the remote's
    first message completes the handshake instead. The handshake consumes
    and meters only an ack (`packet_for_session`). It returns anything else
    as `completing_packet` in `InboundRemoteConnection`, and the listener
    queues it on the session first. The session meters it, so the handshake
    does not.
  → A failure ack under the key fails the handshake, so a pending restart
    keeps the old session. RemoteInbound reads a version mismatch from its
    text, as StartOutbound does. gateway_connection does not: anyone can
    send an intro, and a mismatch can make this node update.
  → The StartOutbound arm does not keep early data: a remote sends data only
    after a packet of ours under its key, which this side does not have
    until it leaves that arm. The exception is an acceptor before 0.2.164,
    which reused one key per address and day: a stray packet of an earlier
    session could complete its side. Its data is then left to its
    retransmit.

Packets behind the completing one (every handshake: both traverse_nat arms
and gateway_connection):
  → The remote may send as soon as its side completes, and the listener
    queues those packets on the handshake's channel until it takes the
    handshake's result. The task returns that channel, still open, in
    `InboundRemoteConnection`, and the listener empties it into the new
    session's channel (`into_session_sender`) right before registering the
    session.
  → Never empty it in the handshake task instead: packets that arrive after
    the task ends and before the listener takes its result would be lost,
    and the remote would have to retransmit them.
  → Intros queued there are dropped, since a session never receives one.

Ack wait after answering an intro (gateway_connection: a gateway admitting
a joiner, or any peer accepting a restarted peer via accept_restarted_peer):
  → Same rule as the hole-punch arm: completes only on a packet under the
    attempt's inbound key; any other packet is dropped and counted in
    `handshake_unauthenticated_dropped` and the wait continues.
  → The deadline (5 s, GATEWAY_HANDSHAKE_DEADLINE) is fixed when the wait starts and the sleep is
    created once, so dropped packets never extend it.
  → While the wait runs the listener ignores further intros from the
    address as duplicates (uncounted), except on an established address,
    where a pending restart answers a repeat of its intro and a different
    intro may replace it (below). Packets the listener drops because
    the handshake's channel is full (GATEWAY_HANDSHAKE_CHANNEL_CAPACITY)
    are not counted either.
  → On a gateway, a joiner whose ack was lost or rejected starts a new
    handshake only after the deadline, and an eviction at the
    pending-handshake cap still ends the wait early.
  → On the restart path (non-gateway) these waits are tracked in the
    pending-handshake count (`gw_pending`) as on a gateway, but no cap is
    applied to them: a restart needs an established or recently closed
    connection at the address, so there is at most one such wait per
    address. A failed wait on a recently
    closed address clears it, so the remote reconnects through CONNECT
    rather than another intro; on an established address it leaves the
    session as it was. A restart wait that outlived its session (below) and
    then fails puts the address back in RecentlyClosed from when the
    session ended, so a restarted peer can still reconnect directly while
    that entry lasts (until the next sweep). The 1/s slot is recorded when
    the intro arrives, before the decrypt, and the reconnect path never
    clears it, so a late copy of the intro is dropped rather than starting
    a restart on the new session.

Restart detection (all peers, not just gateways):
  → The listener decides every intro for an established address; the
    session never receives one and never decrypts asymmetrically.
  → An intro on an established address is decrypted at most once per
    second per IP:port (on a gateway, also through the gateway intro
    bounds). The 1/s slot is taken, before any decrypt, by the first
    intro-typed packet to arrive in it; on a gateway, only by one of at
    least GW_MIN_INTRO_LEN bytes. Others are dropped. For a second after a
    gateway admits a handshake, further intros from that address are
    dropped.
  → If valid and compatible: the remote may have restarted. Start a
    server-side handshake (same as gateway_connection) and KEEP the
    session until the new handshake is authenticated. The state is
    `Established` with `restart: Some(PendingRestart)`, at most one per
    address, counted (on a gateway) toward the 1024 pending handshakes
    under its own `seq`.
  → A joiner resends one intro, unchanged, until it hears an answer. A
    valid intro carrying the SAME key as the pending restart's intro is a
    repeat: the listener sends that handshake's ack again (same inbound
    key, from its own task) and keeps the handshake, so whichever ack
    reaches the remote first completes it. The first ack completes the
    restart when the round trip is under the joiner's 3 s attempt
    deadline; a lost ack is recovered by a repeat's ack when the round
    trip is under about 2 s. Beyond that, the joiner's next attempt (a new
    intro) recovers.
  → A valid intro carrying a DIFFERENT key (same 1/s limit and, on a
    gateway, the same bounds) REPLACES the pending restart: the old task
    is cancelled and the new handshake takes over its pending-count entry,
    so the replacement evicts no other handshake. A restart the remote has
    already answered (a packet under its key reached it) is not replaced:
    a different intro then is dropped before it takes a ramp slot or a
    session key. Nor is it evicted at the pending-handshake bound: the
    oldest other handshake is, and if every pending handshake is an
    answered restart the new one is refused (each ends when its task next
    runs).
  → The fast restart path answers the intro admitted in the address's 1/s
    slot. Otherwise the old session ends at the idle timeout (120 s) and
    the peer reconnects through CONNECT.
  → While it is pending, the listener tries packets from the address under
    the inbound key from the handshake's ack, within a budget of
    RESTART_TRIAL_BURST (16) refilling at RESTART_TRIAL_REFILL_PER_SEC
    (200/s): one that decrypts goes to the handshake, every other packet
    to the session, and a packet that arrives while the budget is empty
    goes to the session untried. One pending restart therefore costs at
    most 16 + 200 x 5 s extra symmetric decrypts over its deadline. A
    replacement starts with a fresh burst and replacements take the 1/s
    slot, so any one-second window, which can hold the replaced burst and
    the new one, sees at most 2 x 16 + 200 such decrypts from an address.
    Traffic from the address below 200 packets/s never empties the budget,
    so the remote's answer is tried; sustained traffic above 200 packets/s
    from the address while a restart is pending can leave the answer
    untried, and the old session then ends at the idle timeout as above.
  → A dial to the address (start_nat_traversal) while a restart is pending
    is refused, and the restart goes on as an ordinary GatewayHandshake,
    as when the session ends first: the remote is about to use the
    restart's keys.
  → The swap happens when the handshake completes with a packet under that
    key (the same proof `traverse_nat` completion uses):
    complete_gateway_handshake replaces the session's sender, which ends
    the old session, and the new one is delivered. A legitimate restart
    reconnects one round trip after its intro.
  → A handshake that fails, times out (5 s) or is evicted leaves the
    session untouched. If the session ends first (mark_closed, sweep), the
    handshake continues as an ordinary GatewayHandshake.
  → No intro is ever forwarded to an established session. A hole-punch
    intro is built once per attempt, so every resend is identical, and
    this side becomes established only on a packet the remote sends after
    it stopped sending intros, so a remote still sending intros never
    holds the session's keys. Lost handshake packets are recovered by the
    ack paths instead: the side that answered an intro resends its ack on
    its retry timer, an established session answers a repeated connection
    ack once, and, while a restart is pending on an established address, a
    lost restart ack is recovered by the remote's next resend of its intro,
    answered with the pending handshake's ack. Once the restart has become
    an ordinary GatewayHandshake (the session ended, or a dial was
    refused), repeated intros are dropped as for any gateway handshake.
  → This lets restarted peers reconnect via existing NAT holes without
    full gateway re-bootstrap (#3671).
```

### WHEN changing receipts / acks (#5795)

```
Which packets earn a receipt is decided by `receipt_policy` in
peer_connection.rs. A receipt is only useful for a packet the SENDER
tracks for retransmission:
  → Ping / Pong: never acked (every release sends them untracked).
  → AckConnection*: acked on every arrival but NOT recorded for dedup.
    Earlier releases track a gateway's success ack at packet id 0 and need
    the receipt; they also give their first data packet id 0, so recording
    it would drop that packet as a duplicate. Our own data starts at
    FIRST_DATA_PACKET_ID (1) on every path and no handshake ack is tracked
    on a connection, because a receipt for id 0 (sent for every connection
    ack, including a handshake ack resent across our completion) would
    otherwise be credited to our first data packet: a false RTT sample and
    a lost packet never retransmitted. DO NOT start data at 0 again.
    Answering a connection ack with `ack_ok` happens at most ONCE per
    connection: the reply is itself an AckConnection, so answering every
    one loops forever between two peers.
  → ShortMessage / StreamFragment / Upgrade: acked within
    ACK_CHECK_INTERVAL (100 ms), and RE-ACKED when a duplicate arrives (a
    duplicate means our receipt was lost). A duplicate inside the dedup
    window is never delivered (or, for Upgrade, processed) twice. The window
    is RETAIN_TIME (60 s) and at most MAX_TRACKED_PACKETS ids per connection
    (received_packet_tracker.rs); at that count the OLDEST ids are evicted,
    so a busy connection's window is shorter than 60 s. A repeat past the
    window is processed again: stream fragments and Upgrade are idempotent,
    a ShortMessage is dispatched again. DO NOT refuse new ids at the cap
    instead: their receipts would be lost and the sender would retransmit
    them to the end of its budget.
  → NoOp: acked only for a remote below UNTRACKED_ACK_NOOP_MIN_VERSION
    or of unknown version (old releases track their ack-only NoOps).
    From a remote at/above the floor it is fire-and-forget.
  → Receipts that do not fit beside a payload go in separate untracked
    NoOps with FRESH ids; only the payload is tracked under its id.
  → Our own ack-only NoOps (`PeerConnection::noop`) are NEVER tracked
    and never touch flight size. Receipt reliability comes from the
    remote retransmitting + our duplicate re-ack, as TCP does for a
    lost pure ACK.

DO NOT make ack-only NoOps tracked again, and DO NOT ack NoOps from a
capable remote: either restores the ack-of-ack ping-pong that cost
~5 pps per direction on every connection, idle ones included.
DO NOT stop re-acking duplicates: it is the only recovery for a lost
receipt now that acks are untracked.
A receipt for an id we no longer track (an old peer acking our
untracked NoOp, a re-ack of an already-released packet) is routine.
report_received_receipts must keep emitting ack-info ONLY for ids still
in pending_receipts, so such receipts never touch flight size.
NAT keepalive does NOT depend on any of this: the keepalive task's
5 s Ping (and the remote's Pong) keeps every mapping open.
```

### QUIC upgrade control message (#5940 step e1)

```
SymmetricMessagePayload::Upgrade(UpgradeControl) is bincode index 7,
appended after AckConnectionV2. UpgradeControl is Offer { attempt, caps },
Accept { attempt } or Decline { attempt, reason }.

A node that receives one acks it like a ShortMessage, counts it
(upgrade_control_received in transport_snapshot) and never closes the
connection over it. With upgrades (see "Upgrade driver") it goes to the
session's driver. Without them an Offer gets Decline{Disabled} and an Accept
or a Decline is dropped.

At most one Decline per connection per DECLINE_INTERVAL (45 s, below the shortest uncharged retry of 48 s), on the
connection's clock (quic/upgrade/driver.rs DeclineGate; the same type on
PeerConnection with QUIC off and in the driver with QUIC on). A Decline is
tracked and retransmitted, and each Offer under a new packet id would otherwise
get its own. One held back is counted by the gate (upgrade_decline_suppressed)
and costs the offerer NoReply after OFFER_TIMEOUT, which takes a normal backoff,
including where the reason would have been uncharged (Busy, NotReady, Backoff).
With QUIC off the reply is not sent in process_inbound: the Offer is already in
the dedup window, so a cancelled send would lose it. pending_decline holds the
attempt, the top of recv's loop sends it, and it is cleared only once that send
has finished, so a cancelled recv sends it on its next call. A failed send is
not tried again.

Version gate: send it only when may_send_upgrade(remote_version) is true,
i.e. the remote is at or above QUIC_UPGRADE_MIN_VERSION (0.2.149). None
(unknown) fails closed. Peers at or below 0.2.147 panic on a payload they
cannot decode and 0.2.148 drops it, so the decoder must ship in a release
before any release sends the message. A reply to a received Offer needs no
gate. The floor follows the wire-gated-floor rule in docs/RELEASING.md
(QUIC_UPGRADE_SHIPPED_IN marker).

An Offer also needs may_offer_upgrade(remote_version): the remote is at or
above QUIC_UPGRADE_NEGOTIATES_IN, the first release that answers one (a peer
below it decodes an Offer and ignores it). It is (0, 2, 154), recorded in
QUIC_UPGRADE_NEGOTIATES_SHIPPED_IN. Nodes below it report a version below the
floor and do not
offer to each other.

Decline reasons (DeclineReason, wire values): 1 Disabled, 2 Backoff, 3 Busy,
4 NotReady (no peer key from a promotion yet, or an attempt in progress). Any
other value is a decline with no stated reason.

Append only, at both levels: a new SymmetricMessagePayload variant goes
after the last one, and existing variants keep their bytes
(pre_upgrade_variants_keep_their_wire_bytes). A new UpgradeControl variant
cannot be decoded by an e1 node, so it may be sent only behind a caps bit
the receiver advertised; receivers ignore caps bits they do not know.
Never append a field to an existing variant: bincode accepts trailing
bytes, so an e1 decoder silently ignores it. New data goes in a new
caps-gated variant.

Not on the handshake path: in traverse_nat (connection_handler.rs) the
joiner decodes with `?`, so an undecodable packet there still aborts the
traversal. A sender must not send Upgrade, or any other new payload, before
the connection is acknowledged (a constraint for e5).
```

## Rate Limiting Rules

### WHEN using token bucket

```
Rate calculation on every rate update (peer_connection::paced_rate; #6047):
  final_rate = min(cc_rate, global_pool_rate)        with total-bandwidth-limit
  final_rate = min(cc_rate, bandwidth_limit)         else, if bandwidth-limit set
  final_rate = cc_rate                               otherwise
  A configured limit only lowers the rate, never raises it above cc_rate.
  bandwidth_limit is the config after NetworkApiConfig::transport_bandwidth_limit
  (effective_bandwidth_limit, called once in p2p_protoc and pinned there by a
  config.rs test): 0 = unset, ignored when an explicit non-zero
  total-bandwidth-limit is set (0 explicitly disables the node-wide cap; omitted
  total-bandwidth-limit defaults to 1 MB/s on regular peers unless
  bandwidth-limit is set, and stays uncapped on gateways and hosted nodes), and
  raised to MIN_BANDWIDTH_LIMIT (2 x MIN_INBOUND_STREAM_RATE_BYTES_PER_SEC,
  64 KiB/s) if lower: near the receiver's age-limit rate, long streams fail.
  The bucket's INITIAL rate comes from peer_connection::initial_paced_rate at
  the three connection setup sites (global share as is, else cc_rate lowered
  to bandwidth_limit) and fixes the bucket's capacity (initial_rate / 10) for
  the connection's life, so a bandwidth-limit above cc_rate must NOT raise it
  (#3702 burst). The global share is still taken as is, as before #6047.
  Only stream fragments draw on the bucket; short messages, ACKs and
  retransmits are unpaced.
  QUIC has no share of this bucket. With a limit set its data is paced by a
  bucket of its own at the limit (the path pacer, below), and the same rate
  (QuicRateLimit::rate, which calls paced_rate) caps each QUIC connection's
  congestion window:
  recycle::CappedCubic::window = min(Cubic's window, max(rate x RTT,
  window_floor)): the cap never goes below window_floor (two full datagrams
  and one byte, 2401 B: quinn refuses
  a send at in_flight + bytes >= window, so 2400 would admit one datagram, and
  a lone packet waits for the peer's 25 ms delayed ack). With no limit, or
  before the first acknowledgement, it is Cubic's window; for the first batch
  of acknowledgements the RTT is still quinn's 333 ms initial estimate, so the
  cap is loose for that batch. quinn's in-flight limit reads the window, which
  holds a path to about the rate (a_path_under_a_bandwidth_limit_keeps_to_it:
  within 10% at 400 kB/s over a 40 ms round trip); the pacer only spreads the
  sends. While the cap is below Cubic's window, on_ack reports the path as
  app-limited to Cubic, so Cubic does not grow behind the cap and still backs
  off on loss once the cap rises above the capacity (RFC 7661 idea). It
  covers everything the path sends, shorts and control frames included. It
  does not hold where rate x RTT is under the floor: there a path keeps two
  datagrams in flight, about 2400 B per round trip (at the 64 KiB/s minimum,
  any round trip under about 37 ms; pinned by
  the_floor_keeps_two_datagrams_in_flight_both_ways). On loopback a path ran
  at 3.4 to 34 MB/s with 500 kB/s set.
  Path pacer (quic/path/pacer.rs): whenever an effective cap applies
  (including the 1 MB/s default on regular peers via
  `effective_total_bandwidth_limit`, or explicit `bandwidth-limit` /
  `total-bandwidth-limit`; `PeerConnection::path_rate_limit`), the session
  builds a LimitPacer on the path's clock (the one the send deadlines run
  on), and every path of the connection draws its data writes from it: a
  token bucket of the connection's QUIC side at QuicRateLimit::rate (the
  limit, or the share, read again at every reservation; capacity rate / 10,
  at least MIN_BUCKET_CAPACITY_BYTES, recomputed when the rate changes), so
  the limit holds at any round trip. NOT the UDP stream bucket: that runs at
  min(UDP controller rate, limit), and FixedRate's 1.25 MB/s would pace QUIC
  below a higher limit, slower than no limit at all. Charged: each write of
  a Stream or pipe (header, metadata, payload) and of a Short past one
  packet. Not charged, as on UDP: one-packet Shorts and control frames,
  which never wait behind data. With no limit nothing is paced. A write
  reserves with reserve_within, limited to what the send's current deadline
  leaves for its stage (with the stream open, its own gap, never the
  connection's window: bounded::SendProgress::time_left; the window would let
  the queue hold about 10 s of the rate instead of 5 s, refusing more opens;
  a non-empty chunk arriving from a pipe's source marks a step before leaving
  the source wait in `send_stream_chunks_with`, so the subsequent paced write
  is offered a fresh gap instead of inheriting the source-wait elapsed time,
  #5643),
  and waits in the send's own task; a refused reservation takes
  nothing and ends the send NotOpened(Paced) before the stream opened
  (header and metadata are taken before open_uni) or Failed(Paced) after
  (the stream is reset). A message the pacer refused that UDP then sent is
  charged to the pacer in full as debt (QuicPath::charge_fallback, after the
  UDP send succeeds), up to FALLBACK_DEBT (half a second at the rate): an
  unbounded debt refused the next fragment of every stream already open, and
  a refused open stream is dropped. Each refusal counts
  quic_data_event_pacer_refused. A total-bandwidth-limit of 0 explicitly disables
  the cap for both transports (NetworkApiConfig::effective_total_bandwidth_limit:
  no global pool, so no UDP share, no QUIC pacer, no window cap, and a
  bandwidth-limit beside it applies to both); omitted total-bandwidth-limit
  defaults to 1 MB/s (DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT) on regular peers
  unless bandwidth-limit is set, and stays uncapped on gateways and hosted
  nodes (#6045). Bytes taken for a write not
  made go back. A refusal is never a timeout for the stall count (route.rs
  timed_out); a pacer wait is NOT progress, so a dark paced path still goes
  suspect and closes. Residual, accepted (lead, 2026-11-06; the design-B
  residual): a peer whose data is on both transports at once can get up to
  twice its share, for as long as that lasts. That includes a message the
  pacer refused: the charge is booked when its UDP transfer ends and is
  capped at half a second, so for the whole transfer QUIC keeps sending at
  the pacer's rate beside it (a 10 MB fallback at a 100 kB/s bandwidth-limit
  runs about 100 s on the UDP bucket, then 50 kB is charged). Data that falls
  back for any other reason (no stream credit, a deadline) is paced by the
  UDP bucket only. Only a budget shared by both transports would close it;
  the egress cap still bounds the node under total-bandwidth-limit. Pinned by quic::path::tests::pacer,
  pacer_refusals_never_count_and_a_dark_paced_path_still_closes,
  a_paced_send_to_a_dark_peer_times_out_and_the_path_goes_suspect,
  messages_the_pacer_refuses_go_on_udp_and_are_charged_to_it,
  a_session_paces_its_data_only_under_a_limit,
  a_sessions_pacer_runs_on_the_path_clock,
  config::tests::a_total_of_zero_paces_neither_transport,
  a_data_route_is_paced_only_when_the_session_has_a_pacer and
  quic_data_is_paced_only_under_a_limit_and_at_that_limit.
  Under a saturated egress cap, the window cap apportions it only when the
  per-connection share is below the cap. With the minimum per connection set
  below the share (two connections, one flow each, equal RTT),
  a_quic_path_and_udp_streams_each_get_their_fair_share_under_a_saturated_
  egress_cap measured QUIC about 239 kB/s and a UDP stream sender about
  250 kB/s of a 250 kB/s share, over 40 seeds (491 and 12 kB/s with the
  window cap removed). With the DEFAULT minimum (DEFAULT_MIN_PER_CONNECTION,
  1 MB/s, which GlobalBandwidthManager clamps to the total), a total below
  n x 1 MB/s, so nearly every residential cap, gives every connection a share
  of min(1 MB/s, total): each QUIC window cap is total x RTT and apportions
  nothing. The egress cap's admission queue apportions it instead: QUIC and
  UDP stream senders wait in the same FIFO (see "Node-wide egress cap"), so
  each waiting sender gets a turn. Measured the same way with the default
  minimum: QUIC 249362 to 249363 B/s, one UDP stream 250568 B/s (40 seeds;
  before #6112 QUIC 461 to 463 kB/s, UDP 37 to 39 kB/s). With four UDP
  streams on the other connection: QUIC about 100 kB/s, the streams about
  400 kB/s, since the queue serves senders, not connections (with no QUIC
  path, one stream against four on another connection: 100 and 400 kB/s).
  With the minimum below the share the connection buckets bound each side:
  QUIC 239332 to 240057 B/s, UDP 249943 to 250106 B/s, with one or four
  streams. No fragment reached the stream deadline in any case.
  KNOWN LIMITATION on capped nodes: a QUIC connection is one sender in that
  queue, so its ACKs wait their turn behind queued UDP stream fragments. With
  100 UDP streams queued on a 500 kB/s cap, the peer sending to this node over
  QUIC measured srtt 123 ms (41 ms on main, where QUIC won nearly every refill)
  and a 300 kB transfer took 0.74 s (0.21 s); no losses or congestion events.
  No ACK priority: quinn does not mark ACK-only transmits and the poller does
  not know a transmit's size when it polls, so a size rule would be a guess.
  Applies to every node running an active node-wide cap (including regular peers
  under the 1 MB/s default, #6045); gateways, hosted nodes, and nodes with
  `total-bandwidth-limit = 0` or explicit `bandwidth-limit` are exempt.
  CappedCubic::metrics reports the capped window as congestion_window.
  The transport sets the rate when it binds (bind_udp_listener, pinned by
  the_transport_gives_the_endpoint_its_bandwidth_settings); QuicSettings
  from the config carries none.

Token reservation:
  → Reserve BEFORE sending
  → Block if insufficient tokens
  → RTT-adaptive update interval
  → With the node-wide egress cap, capped stream senders also reserve (in
    order) and keep the reservation until the node-wide take succeeds,
    giving it back if the fragment is not sent; see "Node-wide egress cap"
```

### WHEN admitting native joiners at a gateway (#5940, A7b; on since the floor release, `GATEWAY_NATIVE_ADMISSION`)

- **A joiner is charged against the node's QUIC path cap from its admission.** `JoinerIncoming` holds a `JoinerCharge` (a `QuicJoinerPermit` from `QuicPathPermits::try_acquire_joiner`, plus a `QuicJoinerMark`). Dropping it releases both, which covers every exit: the handshake failing, the 8 s window passing (the `establish` future is dropped), the connection closing (end of the join, or of the handed-over connection) and an ignored attempt. `JoinerCharge::promote` re-charges at the full path rate (`QuicJoinerPermit::promote`, one atomic step; on no room the joiner keeps its charge). Do not add a parallel joiner counter: paths and joiners take from ONE unit total in `QuicPathPermits` (`config::PATH_PERMIT_UNITS` for a path, `config::JOINER_PERMIT_UNITS` for the handshake-phase charge, `config::QUIC_HANDSHAKE_PHASE_CHARGE_BYTES`).
- **Joiners together hold at most 1/`JOINER_SHARE_DIVISOR` (a quarter) of the cap's units**, so established peers' path upgrades always keep the rest; refused joiners are ignored as when the cap is full. **The join window counts from the hub queueing the join** (`JoinerIncoming::stamp`, read by `establish_gateway_join`), so waiting for a join slot does not extend the hold. Promotion moves the `Arc` to the path permit (`QuicJoinerPermit` holds an `Option`); never `mem::forget` it.
- **The cap is attached by the hub** (`QuicUpgrades::new` calls `attach_joiner_cap`). Until then every admitted attempt is ignored (`joiner_cap_full`): a missing cap fails closed.
- **Order in `EndpointCore::accept_attempt` and `EndpointCore::admit`**: `accept_attempt` routes to `EndpointAttempt::Allowed` only when the source holds an active `QuicPeerPermit` (`expected_clients.hold` returns `Some`) AND is on the allow-set (`sources.allow_existing` returns `Some`). If either is absent (not on the allow-set, or on the allow-set without an active `QuicPeerPermit`, such as an existing native join, an overlapping second join attempt, an outbound connection, or an established server connection whose `QuicPeerPermit` has already dropped, including `Session::build_path` clearing `Attempt::allow`), the attempt falls through to `admit` when admission is enabled without bumping `sources.allowed` (pinned behaviorally by `a_gateway_admits_a_native_rejoin_from_an_address_already_in_the_allow_set`, `a_gateways_admission_admits_an_overlapping_second_native_join_attempt`, `a_gateway_admits_a_native_join_over_an_existing_upgrade_or_outbound_permit_but_keeps_active_allow_peer`, and `a_live_server_upgrade_session_drops_its_peer_permit_and_admits_native_rejoins`). Inside `admit`: Retry, per-address, global bucket, native restart ramp, THEN the cap charge, THEN the allow-set. A refusal at any step drops the `AdmissionTicket` (refund) and the charge (`admit` order pinned by `with_admission_off_no_joiner_is_charged`).
- **Restart ramp**: in `admit` the native ramp is checked after the global bucket and the bucket is charged only once it accepts; UDP and native admission each have their own `RestartRamp` (`transport::ramp`), up to 2x the ramp combined; native's starts at bind and survives endpoint rebuilds; a ramp refusal (`ThrottledRamp`) starts the 600 s native cooldown. Canonical text: `.claude/rules/transport.md`.
- **Unpromoted joiners share one slice of the established ingress queue** (`demux::QUIC_INGRESS_JOINER_DATAGRAMS`, 64 of 1024), not a per-source share and not per-IP keying (QUIC-NATIVE-CONNECT 10.2 item 23, decided in A7b PR 6): one host on many ports cannot take more than 64 slots, and established peers keep the rest. A joiner never uses the quiet reserve. When a joiner mark coexists with an established (non-joiner) source permit at the same address (`permits > marks`, for example during an overlapping join after promotion or a rejoin over a live established connection), `QuicIngress::queue_from` keeps that address on the established share so established traffic is neither throttled to the 64-slot joiner pool nor allowed to drain `joiner_queued` (`a_joiner_mark_beside_an_established_permit_keeps_the_established_share`). The slot is recorded per datagram (`QuicDatagram::joiner_slot`) so promotion or release cannot leak it. Overflow counts `quic_gateway_admission_joiner_share_full` and `quic_ingress_source_full`.
- **Never `std::mem::forget` a charge or a mark.** A leaked charge shrinks the cap for the life of the process.

### WHEN a joiner dials a gateway natively (#5940, phase B; on since the floor release, `GATEWAY_NATIVE_JOIN_PERCENT`)

- **The joiner alone decides**, in the handshake driver (`handshake::connect_outbound`, `GatewayJoinPolicy`): a UDP dial with origin `Gateway` tries a native join first only if `NativeConnectState::plan_gateway_join` says `NativeFirst` (can dial native, gateway marked `native = true` in the index, pair bucket below the percent, and not cooling down while `breaker::udp_fallback()` is true). Do not move the decision into the connect op or the event loop.
- **Fallback and cooldown are gated on `breaker::udp_fallback()`.** While `breaker::udp_fallback()` is true, a failed native join runs the ordinary UDP dial at once in the same task, and cools that gateway down for `GATEWAY_NATIVE_FAILURE_COOLDOWN` ONLY when the UDP fallback succeeds (if UDP also fails on the wire, such as during a gateway restart, transient outage, or a phase D gateway rejecting legacy UDP, no cooldown is recorded and any concurrent cooldown is cleared). If a wire-level UDP dial during `LegacyCoolingDown` fails, the stale cooldown is cleared immediately so the next join retries QUIC native; local non-wire failures (`ConnectionError::ConnectQueueFull` or an already-exhausted join budget) preserve any existing cooldown. When `breaker::udp_fallback()` is false, `plan_gateway_join` never returns `LegacyCoolingDown`, `record_gateway_join` (including via `gateway_link_closed`) never inserts a cooldown, and a failed native gateway join fails directly (`ConnectionError::Timeout` on `TimedOut`, `ConnectionError::FailedConnectOp` otherwise) without dialling UDP, keeping `DialTransport::Udp` and `native_outcome = None` on `Event::OutboundFailed` so lifecycle peer backoff still applies without affecting P2P native metrics.
- **The emitted event names the transport that connected** (`DialTransport::native_now()` on a native join), so the lifecycle's native arm handles it; `connection_lifecycle.rs` needs no gateway-join special case.
- **`setup::join_native` is the client whatever the key order and never punches**; `NativeDial::join` selects it in `QuicUpgrades::run_native_setup`. Its ends are counted as `gateway_native_join_*` by the driver, never as `connect_native_setup_*` (the peer-to-peer comparison reads only that).
- **A gateway hands a completed native join to the node** (`QuicUpgrades::hand_off_join`, `try_send` onto the listener's `native_joins` queue; full or no node: closed, `quic_gateway_admission_handoff_full`; finished after its stack was replaced by an endpoint rebuild: closed, `stack_gone`). Every stack the listener builds, the first and each rebuilt one, gets the same hand-off (`start_quic_stack`'s `join_handoff`). The connection holds the joiner's charge until the node promotes it under the proven key (`set_peer_identity` calls `JoinerCharge::promote`), and drops it with the connection. Do not mark a gateway in the index before it runs a release with this hand-off: an older gateway closes a completed join after the Hello, and a joiner whose setup succeeded has no fallback.
- The zombie sweep keeps an unpromoted transport its remote still uses (a request within 90 s), up to `link_use_exempt_global_cap` = `max_connections / 2` across all remotes and 2 per IP. A transport whose remote sent a ConnectRequest in the last 120 s (`CONNECT_REQUEST_PROTECTION`) is spared from the global cap, bounded to half the cap so links in use keep the rest. The cap applies to every node, not only gateways. A cap eviction closes a native transport with CONNECTION_CLOSE; a legacy UDP transport has no close message.
- **The node binds a native join to its proven key without promoting it** (`connection_lifecycle::accept_native_join`): the connect op promotes it at ConnectPeer, as for a legacy join, and a ConnectRequest naming another key closes it. A proven native join skips the UDP survivor rule: a newer native join for the same key at the address replaces the older entry, and one beside a UDP entry for its key is held (`hold_native`). A native join that sends no request within `NATIVE_JOIN_REQUEST_WITHIN` (5 s, a one-shot timer; the zombie sweep's 30 s tick is too coarse) is closed, unless this node promoted it (it had dialled the peer, so no request is due). Never pass a native join to `handle_successful_connection` with `Some(peer)`: on a gateway that promotes it into the ring at once, before CONNECT accepts it.

## Socket Abstraction Rules

### WHEN writing socket code

#### Inbound packets pass through `DemuxSocket`

`bind_udp_listener` (`connection_handler.rs`) binds `DemuxSocket<S>`
(`transport/demux.rs`), so every socket the listener reads, real or
`SimulationSocket`, splits inbound datagrams by first byte: `0x01` / `0x02`
(the UDP transport's own type bytes) pass through unchanged, a byte with a
`0xC0` bit set is QUIC-shaped, anything else (including an empty datagram) is
other. QUIC-shaped and other datagrams are counted (`demux_<label>`) and
dropped. The QUIC rule is exact only with QUIC bit greasing (RFC 9287)
disabled. Tests that inject a hand-written socket straight into the listener
bypass the wrapper.

For a QUIC endpoint on the same port (#5940), `enable_quic_ingress` gives the
wrapper a bounded queue (`QUIC_INGRESS_QUEUE_DATAGRAMS`, a declared byte
budget `QUIC_INGRESS_QUEUE_BYTES` in `declared_cache_ceiling`) of QUIC-class
datagrams with their source. The listener stays the ONLY reader of the UDP
socket and fills the queue with `try_reserve`, never a waiting send, so a slow
endpoint costs dropped QUIC datagrams and never stalls the listener. Only
sources on the allow-set (`allow_quic_source`, normalized addresses) are
queued; the rest are dropped, so a prober gets no QUIC reply (except on a
gateway with native admission on, below). One source
holds at most QUIC_INGRESS_PER_SOURCE_DATAGRAMS (a quarter) of the queue, so
one allowed or spoofed-allowed source cannot starve the other connections.
The trade-off: a lone bulk peer, with no other connection competing, still
gets only a quarter of the queue, so a burst larger than 256 datagrams that
the endpoint has not yet drained is dropped (`_source_full`) even when the
rest of the queue is empty. The last QUIC_INGRESS_QUIET_RESERVE (128) slots
are for sources holding fewer than QUIC_INGRESS_QUIET_SOURCE_DATAGRAMS (4):
once only those are free, any other source's datagram is `_reserve_full`, so
a quiet connection's loss probes and acknowledgements still get in. Without
it, a full queue dropped a quiet connection's probes one after another, quinn
doubled its probe timeout each time, and the connection went silent past the
consumers' 5 s gap (256 connections into one node, debug build). The cost:
sources holding 4 or more queued datagrams have 12.5% less room between them
for a burst (896 slots rather than 1024). The 896 is momentary, not a quota:
a source that drains below 4 counts as quiet again. Many sources spoofing
allowed addresses can fill the reserve; the queue then holds 1024, as
without it. Limitation: the reserve helps only while most sources are busy;
with about 256 or more connections each holding a few datagrams, most
traffic counts as quiet and the queue behaves close to a plain FIFO.
Unpromoted native joiners (gateway admission on) hold one separate slice,
`QUIC_INGRESS_JOINER_DATAGRAMS` (64) in all, instead of the per-source share,
and never use the quiet reserve.
`allow_quic_source` returns a QuicSourcePermit: the address stays allowed
while a permit for it is alive, and the set holds at most
QUIC_ALLOWED_SOURCES_MAX addresses (past it, `allow_quic_source` refuses; a
new address reserves its place atomically). `allow_existing_quic_source`
grants another permit only for an address allowed at that moment, in one
step, so `accept` cannot bring back an address whose last permit was just
dropped.
The QUIC endpoint holds one permit per connection until quinn reports the
connection closed, whatever closed it, and dropping its connection handle
closes it; an address on the set is bounded by its connection's life, which
has no time bound if the peer holds that connection open indefinitely. Each
QUIC-class datagram is counted as `quic_ingress_forwarded`, `_not_allowed`,
`_queue_full`, `_source_full`, `_reserve_full` (refused at the quiet
reserve, below) or `_no_ingress` (no ingress enabled, its
receiver gone, or disabled; every node with `transport-quic` off). The QUIC
endpoint enables the ingress through `with_quic_ingress`, which disables it
again (allow-set emptied and closed) if the endpoint cannot be built, so a
failed `shadow`/`prefer` bind leaves the socket as with QUIC off.

Gateway admission of native joins (`quic/admission.rs`, #5940 A7b). ON since the
floor release (no runtime kill switch): `admission::GATEWAY_NATIVE_ADMISSION` is true, and `bind_udp_listener` calls
`QuicEndpoint::enable_gateway_admission` only inside
`admission::enabled_at(is_gateway, bind_addr)` (pinned across every source
file of the crate by `the_node_enables_admission_only_behind_the_switch`; a
test can turn it on for one listener with `admission::force_on_for_test`).
Off, a node behaves as before; what it still carries is an idle second
ingress queue (128 slots) and its poll in the endpoint's receive, one atomic
load per QUIC datagram from a source not on the allow-set, and the
`quic_gateway_admission_*` counters at 0. The switch's doc names what turning
it on waits for (phase B; joiners inside the connection cap are done, A7b PR 6). When on, the
demux gets an unknown-source lane (`enable_unknown_source_lane`): a
QUIC-class datagram from a source not on the allow-set is queued on a
separate queue of `UNKNOWN_SOURCE_QUEUE_DATAGRAMS` (128, in
`QUIC_INGRESS_QUEUE_BYTES`) only if it can open a connection
(`admission::unknown_source_datagram`: long header, at least 1200 bytes, a
known version, and the Initial packet type), and counted as `forwarded`;
anything else stays `not_allowed`. The endpoint reads the established queue
first and the unknown-source queue only when it is empty.
`EndpointCore::accept_attempt` routes an attempt to `EndpointAttempt::Allowed`
only when its source holds an active expected-client `QuicPeerPermit`
(`expected_clients.hold` returns `Some`) AND is on the allow-set
(`sources.allow_existing` returns `Some`). Otherwise (a source not on the
allow-set, or on the allow-set with no active `QuicPeerPermit`, such as an
existing native join, an overlapping second join attempt, an outbound
connection, or an established server connection whose `QuicPeerPermit` has
already dropped), with admission on, `EndpointCore::admit` decides it in order: no Retry token yet -> Retry; an
address admitted within the last second -> ignored; the node-wide rate (50 a
second) spent -> ignored; otherwise admitted, recorded against both limits as
an `AdmissionTicket`; then the joiner is charged against the node's QUIC path
cap at the handshake-phase rate (`QuicPathPermits::try_acquire_joiner`; no
room, joiners already at a quarter of the cap, or no cap attached yet ->
ignored, `joiner_cap_full`); then the address is put on the allow-set, marked
as a joiner (`allow_joiner`), for the attempt and then the connection (the
handshake's later, shorter datagrams take the established path), and the
attempt is accepted with one server configuration built at enable
(`server_tls_proven`). A ticket dropped before the join's handshake
starts gives the admission back (`refunded`): the allow-set full, the attempt
dropped on a full accept or join queue, the node stopping. The attempt router
hands each admitted join to one registered task, `quic_gateway_joins`
(`driver::run_gateway_joins`, a 64-join queue, at most 512 joins at once),
which runs each join (`driver::establish_gateway_join`, then `QuicUpgrades::hand_off_join`) as a future of its own:
handshake, the client's key read from the connection (`proven_client_key`),
the native Hello exchange, all within `NATIVE_WINDOW`. A join that panics is
counted and the task goes on. A join that gets that far is handed to the node
(`QuicUpgrades::hand_off_join`); with the hand-off queue full or no node it is
closed. (`driver::join_gateway` remains only as a `#[cfg(test)]` wrapper that
closes a completed join.) Each outcome is
counted under `quic_gateway_admission_*`: queued, queue_full, short_header,
runt, unknown_version, not_initial, retried, throttled_address,
throttled_global, throttled_ramp, allow_set_full, admitted, refunded, join_queue_full,
handshake_failed, unproven, hello_failed, joined, handoff_full,
stack_gone (a join that finished after a rebuild replaced its stack),
no_connect_request, join_panicked,
joiner_cap_full, joiner_share_full. Joiners are inside the connection cap and
share one bounded slice of the ingress queue (section "WHEN admitting native
joiners at a gateway").

Socket-health signal: the listener reads through `Socket::recv_classified`,
which `DemuxSocket` answers with `Datagram` for a legacy datagram and
`Diverted` for one it consumed. The listener calls
`RecvErrorTracker::on_success` for both, so any datagram the socket delivered
resets the unclassified-error run that would end the listener. Do not move the
QUIC read onto a second reader of the socket; the ingress queue exists so
there is one.

The same wrapper charges outbound datagrams to the node-wide egress cap (see
"Node-wide egress cap" above). A new send site needs nothing to be charged;
it must not wait unless it is a pacing point.

#### QUIC endpoint (`transport/quic.rs`, #5940 step c2)

`transport-quic` (config key: `off`, `shadow` or `prefer`; unset is
`QuicMode::default_mode`, prefer on every platform: the breaker needs no boot
identity, because peers and a gateway without one count short runs) decides whether `bind_udp_listener` builds a quinn endpoint over the DemuxSocket.
`prefer` negotiates data with the share of pairs the ramp gives at the time ("Data
slice" below; `upgrade::policy::log_startup_with_memory` reports the share at INFO once per
node, and each band the ramp enters is logged at INFO), and a pair with both bits
sends its data on the path ("QUIC send route" below). The tree sets the ramp
start for 0.2.158 (#6224), so `prefer` nodes, every node on any platform
that did not set the key, carry data with the ramp's share, and 0.2.158's release
notes say so. With no ramp start (the emergency-stop build) and no
`quic-data-percent` the share is 0, and `prefer` differs from `shadow` only by the
bit, which stays 0. Off: no endpoint, no QUIC ingress, nothing
changes, except that `off` set in the config is deprecated and logs a WARN at
startup (`upgrade::policy::log_startup_with_memory`); the endpoint state telemetry reports it
as `off_config`. Windows had the default first, once its crash-loop breaker was
confirmed on a real Windows machine (#6031); every other platform (in practice
Android and FreeBSD, self-built) has it since a gateway there with no boot
identity decides by short runs too (`breaker::decides_by_short_runs`).
`off_platform` is kept for telemetry stability and no build reports it. The default is
read, never written to config.toml: a node that did not set the key follows the
release it runs, so a default-off release is the kill switch for QUIC as a
whole. Stopping only the data ramp is smaller: `QUIC_DATA_RAMP_START = None`
with the default mode back to 0.2.156's shape, shadow on Linux and macOS and
off on every other platform (RELEASING.md, "Emergency stop": the release edits
`QuicMode::default_mode` and the test `the_default_mode_is_prefer`), which keeps Linux and macOS
endpoints and shadow paths up. Neither reaches
a node that ever ran with `--transport-quic` or `FREENET_TRANSPORT_QUIC`: those
are saved to config.toml like any setting (the Step 1 gateways are such nodes). Shadow or prefer: the endpoint is built
with the node's QUIC identity (below) and an EMPTY allow-set, so nothing
reaches it and it sends nothing; the listener holds it, with the queue of
its accept loop (below), which hands on no attempt while the allow-set is
empty. An upgrade adds a peer to the allow-set ("Upgrade driver" below).

Upgrade state machine (`quic/upgrade/machine.rs`, #5940 step e5a-5a):
UpgradeMachine::step(Inputs { now, sample, policy }, Event) returns
the Actions for the caller to carry out. It does no I/O and reads no clock:
now comes from the connection's TimeSource, sample is a GlobalRng draw in
0..1. The caller sends Event::Tick at UpgradeMachine::deadline(). The module
doc has the transition table.
  Roles: the higher key is the server and the only side that offers. A role
  comes only from Event::Promoted, so a transport holding no peer key, or one
  whose promotion sent no key, is not eligible (it answers an Offer with
  NotReady). Equal keys have no role and the machine is Off.
  Offer: after promotion plus 2 to 10 s, only if may_offer_upgrade, and only
  with a permit from QuicPolicy::admit. allow_peer runs before the Offer is
  sent, and the caller then reports Event::OfferSent, which is what records
  Outcome::Offered, so a refused allow_peer is not counted as an offer. A
  permit is held inside the Setup and Active states, so leaving them returns
  it. At the path limit the server does not offer and is not charged (retry
  after 60 s, jittered); a client answers Busy.
  Timeouts: Offer 10 s, connecting 10 s, waiting for the other side's control
  frame 10 s (two Ready/ReadyAck sends of 5 s each), Protocol{0x1} recheck 1 s.
  Established: the client on Ready, the server on ReadyAck. Ready carries the
  attempt id; a frame or report for any other attempt changes nothing.
  Backoff: 60 s doubling to 1 h, 1 h after an identity mismatch, all +/-20%
  (util::backoff::ExponentialBackoff; TrackedBackoff reads the clock, so it is
  not used here). A longer pending backoff is not shortened. Only a path that
  lasted STABLE_PATH (10 min) clears the failure count, also when the session
  or endpoint ends it, so a path that keeps dying soon after it comes up is
  retried less often.
  Session end: from Setup, Rechecking or an Active path younger than
  STABLE_PATH, SessionEnded takes a normal backoff, because the session of a
  restarted peer is replaced before its old QUIC connection reports anything.
  A failure that already charged left the machine in Idle, so it is not
  charged twice. An endpoint ending, or a SessionEnded with the endpoint read
  as Down, charges nothing. A machine shut off by a session end closes its
  path with SESSION_ENDED (code 6); every other shut-off closes with DOWNGRADE.
  Uncharged: a Decline of Busy, NotReady or Backoff and a full allow-set retry
  after 60 s (jittered) and leave the failure count. So a peer that stays
  NotReady or in its own backoff is offered to once per 60 s while that lasts.
  Disabled and an unknown reason take the normal backoff.
  Across sessions: BackoffSeed { failures, retry_at } carries the count and the
  next attempt's time. UpgradeMachine::backoff_seed reads it, after stepping
  SessionEnded, and Event::Promoted takes it, since an inbound session has no
  key until promotion and its machine must exist before that to answer an
  early Offer. A later promotion's seed is ignored. retry_at is cut to
  SEED_WAIT_MAX (72 min, the longest delay with the most jitter) and the count
  is dropped once retry_at is more than BACKOFF_MAX in the past, since the
  seed may come off a clock with another epoch. A promotion's first offer waits
  for the later of the seed and its own delay. e5a-5b must carry it per peer key
  across a replaced session, or a session that flaps retries at session rate.
  Failures: close codes 1, 3, 4, 5, 6 and 8, a lost connection, an idle timeout and a
  deadline each mean fallback plus normal backoff, then a new offer. Codes 9
  (VERSION_INCOMPATIBLE) and 10 (HELLO_REFUSED) are sent only on native
  connections; on an upgrade path they read as a lost connection. Never a
  permanent downgrade. Identity: close code 2 received, or Event::IdentityMismatch
  (closes with IDENTITY_MISMATCH). A TLS failure during the handshake
  (Refused{Handshake}) takes the normal backoff.
  A failed Ready or ReadyAck send: a lost connection takes the path of
  Event::PathFailed, attributed against the endpoint first (the kind in
  BoundedSend is not attributed; a PathFailed's is), and a stop from the peer
  is one stream's and changes nothing. A send that timed out or never left the
  node is a normal failure.
  Protocol{0x1}: the attempt's resources go at once, then up to 1 s for the
  endpoint to read Down. If it does, fallback_endpoint_down and no backoff; if
  not, a normal backoff.
  Control frames refused during setup: UnknownVersion and UnknownType close at
  once with CONTROL_REFUSED and a normal backoff, so the sender does not wait
  for its setup timeout. WrongLength and Empty wait for the deadline. Once
  active, a refused frame leaves the path alone.

  Off is final for the session, also for a policy that later clears (endpoint
  Down, Released or Disabled, session ended, policy refusing, below the version
  floor, equal keys): no re-offer, and no charge to the peer except from a
  session end (above). A client or a machine with no role answers an Offer in
  Off with Disabled; a server records role_conflict and does not reply. A later
  Promoted changes and records nothing.

  An Offer repeating or older than the highest seen gets no reply. An Offer
  while an attempt is in progress gets NotReady; a client never tears a path
  down because of an Offer, so offers cannot make it dial faster than its
  attempts finish. A server that receives an Offer records role_conflict and
  does not reply.

  Caller contracts (e5a-5b): report OfferSent before stepping any reply to that
  Offer; drop an Offer still deferred behind allow_peer once a TearDown names
  its attempt; read backoff_seed after stepping SessionEnded (None when the machine took no seed: file nothing); end and file any older session for the peer key BEFORE stepping Promoted on the new one, and never let an older session's seed replace a newer one's (a max merge undoes a stable path's clear, so track session order); give every session the listener's clock clone (RealTime::new() starts its own epoch); give the client
  and server machines of a session the session's lifetime, since attempt ids
  restart per session and a client ignores an Offer at or below the highest it
  has seen, with no reply.
  Action::Record(Outcome) carries the outcomes for e5a-6. Local recycle closes
  reach the machine as ConnectionLost; their counts stay in quic_close_sent_*.
  Tests (machine/tests.rs, no simulation): every (role, state, event) against
  a table where anything unlisted must change nothing, including failures,
  retry_at, last_attempt and last_offer, the same for stale attempts, plus
  backoff, jitter bounds, deadlines, each close code through the real error
  mapping, Down as terminal, and the permit count after every step. A harness
  (Pair) runs two machines on one clock and loses each message kind once, and
  asserts both end up active, or both idle with no permits, within a bound for
  that kind (30 s, or 125 s for a lost close, which waits for the idle timeout).
  timeouts_and_windows_have_these_values pins the constants as literals, and
  negotiation_floor_stays_above_every_release_that_ignores_an_offer stops
  QUIC_UPGRADE_NEGOTIATES_IN going down to 0.2.152 or below.

Data slice (#5940 e5b-3): `upgrade/slice.rs`. bucket(a, b) = first 8 bytes of
BLAKE3("freenet-quic-data-slice-v1" || min(a, b) || max(a, b)), big-endian, mod
100, over the two transport public keys, the peer's from the node's record. A
pair is in the slice when its bucket is below the percentage, so 0 holds none,
100 holds all, and slices nest. A test vector pins the function.
  The percentage: a ramp over one release (`slice::ramp_percent`): 5% for the
  first 6 h, then linear 5 to 25% to 12 h and 25 to 100% to 24 h, 100% after,
  from `QUIC_DATA_RAMP_START` in `upgrade/policy.rs` (Unix seconds, or `None`:
  no ramp, share 0). The start is set for 0.2.158 (#6224, 2026-11-16 02:30 UTC),
  in its own reviewed PR at the planned publish time, and left set: past 24 h it
  reads 100%, the steady state. Only an emergency stop sets it back to `None`. A node whose clock reads before the start gets
  5%. Slices nest, so a pair in the slice stays in as the share grows. The config
  key `quic-data-percent` (lenient text like `quic-max-paths`; anything but a whole
  number from 0 to 100 reads as unset, with a WARN when QUIC is on) replaces the
  ramp on one node. Only `prefer` uses it. `QuicPolicy::own_caps` gives
  `caps::DATA` when the mode is `prefer` and the pair is in the slice at the wall
  clock now (`PathClock::wall_now`: real time, or a simulation's VirtualTime),
  otherwise 0. It is read at the start of each attempt (promotion, each Offer and
  each accept), so a pair the share reaches takes data from its next attempt.
  Recycle for data: a path that came up without this node's bit, to a peer that
  advertised `caps::RECYCLES` (2) in its `Ready` or `ReadyAck`, is rechecked every
  `DATA_RECHECK_INTERVAL` (45 s, jittered +/-20% per pair). Once this node's bit
  for the pair is on, the recheck closes the path with RECYCLE_FOR_DATA (7) and
  the pair offers again (a server after the first-offer delay, 2 to 10 s, so its
  UDP offer does not reach the client before the close and get declined
  `NotReady`): no fault, no backoff charge, not a fallback, not churn, not counted toward the stall close and not DOWNGRADE;
  counted only as `quic_close_sent_recycle_for_data` /
  `quic_close_received_recycle_for_data`, and left out of
  `quic_path_age_at_close_<label>` (it comes about a recheck after activation
  and would fill the short buckets). A path with data, or to a peer without
  `RECYCLES` (a release before it reads the close as a lost connection), is never
  rechecked, and the next attempt carries data, so a pair is recycled at most once
  per flip. If the close frame is lost, the peer does not see RECYCLE_FOR_DATA:
  its path ends by idle timeout, which it records as a charged fallback (one per
  lost close, not a recycle). The bit is not tied to a version. A node sets it
  when it is data-capable: `prefer` with any share but one fixed at 0. A shadow
  or off node, or one at a fixed share of 0 (the emergency-stop release), does
  not, so no peer recycles a path to it that could never carry data.
  `QUIC_DATA_RECEIVER_READY` is true: `recv` reads the path's data ("QUIC receive
  flow" below).
  The machine reads no key to decide it.
  A path carries data only with both bits. `Ready` and `ReadyAck` carry the
  sender's own bit. The peer's bit is read from the frame that activates the
  attempt and held in `State::Active` for that attempt, so a later frame changes
  nothing and the next attempt negotiates again. With both set the machine emits
  `Action::EnableData` and `Outcome::DataEnabled`, which has no counter yet:
  `QuicUpgradeOutcome` is at 32, the longest array serde and `Default` take, so a
  new upgrade count needs a labelled set of its own.
    own 0, peer any: refuses inbound data with NOT_ACCEPTING_DATA, may not send.
    own 1, peer 0: accepts inbound data, may not send.
    own 1, peer 1: accepts inbound data, may send (`QuicPath::enable_data`).
  Accepting is set when the path is built, from the own bit alone
  (`QuicPathLimits::SHADOW` or `DEFAULT`), because the peer's first stream can
  overtake the frame carrying its bit. Sending is `QuicPath::send_data`, which
  `debug_assert_carries_data` reads. The Offer's caps stay 0. A release before the
  bit clears it on decode and sends 0, so its pairs stay in shadow.
  With both bits the connection sends on the path ("QUIC send route" below). Frames
  a peer sends to a node with its own bit set reach `recv` ("QUIC receive flow"
  below). A sender needs no version check: 0.2.154 is the first release that can
  set the bit and the first that reads, every earlier one clears the bit on decode
  and sends 0, and a node rolled back has restarted and negotiates again.

Receipt stamp (#6028, e5b-3): `ReceiptStamp` reads the later of two values,
`last_inbound_nanos` (UDP) and `quic_receipt_nanos`, on the connection's clock. The
second is written only by the path's `watch_acknowledgements`, at a tick
(ACK_WATCH_TICK, 2 s) that saw `frames_received` grow, so PINGs count, and only
once the machine reports the path established (`PeerHeard` stays empty before
that). Before any path has been active, as always with QUIC off, it is 0 and the stamp
reads as the UDP value alone; after a path ends it keeps its last write and ages
out. Only `identity::key_holder` reads the stamp: a holder heard
from on its active path within HOLD_WINDOW (30 s) keeps its key against a newer
claim. A holder can read as heard from up to one tick longer than it really was.
`last_inbound_nanos` and `last_received_nanos` stay UDP-only, so the keepalive
backoff and the idle timeout are unchanged, and a holder whose UDP is dead is still
closed by the idle timeout at 120 s.

Upgrade telemetry (#5940 e5a-6). The driver turns each machine `Outcome` into a
counter at `Session::count`, which matches every `Outcome` variant, so a new
outcome does not compile until it has one. All are per-period and reset with the
snapshot except the two gauges.
  `quic_upgrade_<label>` (`QuicUpgradeOutcome`): offered, accepted (the peer
  accepted this node's Offer, by its Accept or, if that was lost, by its
  connection, counted once either way), accept_sent, established (either role),
  established_as_offerer, no_reply, timeout, handshake_failed, identity_mismatch,
  role_conflict, allow_set_full, key_conflict, control_refused,
  ineligible_version, declined_<reason> (the peer's Decline), declined_uncharged
  (the same Decline when the machine spared the peer the penalty; the flag comes
  from `on_decline`), decline_sent_<reason> (counted after the decline rate gate;
  `upgrade_decline_suppressed` counts the held-back ones), setup_downgrade_rx and
  setup_endpoint_down (the same causes as the fallbacks below, before the path
  was active), session_ended_setup and session_ended_active (the UDP session
  ended under an attempt or a path), inbox_overflow (a full inbox only),
  attempt_unrouted (attempts that reached this node and found no session or no
  attempt waiting; a client's retransmitted Initial can count again),
  attempt_retried (attempts answered with a Retry; one per upgrade with no loss,
  and every unvalidated Initial with the address as its source counts), and
  task_panicked (a driver or pump panic, re-raised after counting).
  `identity_mismatch` counts on both ends: a peer's close with code 2 ends this
  node's attempt as `identity_mismatch` too.
  Step 2 gate denominator: established_as_offerer over accepted, reported beside
  offered and declined_uncharged. Both sides count `established`; only the
  offerer's is the numerator. Counts are node-wide; there is no per-pair series.
  `quic_fallback_<label>` (`QuicFallback`): idle, reset, protocol, downgrade_rx,
  endpoint_down, session_ended_rx, over_budget_rx, liveness_tx, closed_tx. Paths that had been active only; an attempt
  that ends in setup is counted in `quic_upgrade_*`. A close this node sent
  reaches the machine as a lost connection; since 0.2.159 the driver counts it
  by the reason the closer recorded (`QuicCloser::close_for`, read at the
  count, `driver::fallback_label`): `liveness_tx` for the acknowledgement
  watch's rules and the stalled-sends count (which rule: quic_stall_close_*),
  `closed_tx` for every other recorded reason (send aborts, a peer over its
  budget, refused data, a panicked receive task). A close with no recorded
  reason, and a real reset, stay `reset`. Releases before 0.2.159 count all of
  these as `reset`. A key mismatch is `quic_upgrade_identity_mismatch`.
  session_ended_rx is the peer closing with SESSION_ENDED (6): its UDP session
  to this node ended (a prune or a restart). It is charged like downgrade_rx.
  In setup this node counts the same close as `setup_downgrade_rx`, since
  `QuicUpgradeOutcome` is full. A peer on a release before the code closes
  with DOWNGRADE in that case (downgrade_rx). A node on a release before the
  code reads 6 as an unknown code, a lost connection: `reset` for an active
  path and `quic_upgrade_handshake_failed` in setup. So during a mixed
  rollout, old nodes show more `reset` and `unknown_code` and fewer
  `downgrade_rx` for the same closes, with nothing broken.
  `quic_churned_fallback_<label>`, the same labels: fallbacks the UDP session's
  end followed within FALLBACK_CHURN_WINDOW (150 s). The window is longer than
  a UDP session takes to end once its peer goes silent (120 s idle timeout,
  plus a keepalive interval, plus a timeout check), pinned by
  the_churn_window_outlasts_a_udp_idle_timeout. The machine remembers each
  fallback's time and cause (at most RECENT_FALLBACKS_MAX, 8; each is followed
  by a backoff of at least 48 s, so at most 4 fit the window) and at
  SessionEnded records Outcome::ChurnedFallback once for each within the
  window, boundary included; the list is then empty, so a later SessionEnded
  counts none again. It is a separate prefix so a sum over `quic_fallback_*`
  does not add it in.
  Reading them: a churned fallback is counted at the session's end, which can
  come up to 150 s after the fallback, so with the default 30 s snapshot a
  per-snapshot `quic_fallback_<c>` minus `quic_churned_fallback_<c>` can be
  negative. Subtract only over windows much longer than 150 s (an hour or a
  day). The Step 2 gate, fallbacks per path-day excluding endpoint and
  restart causes, is then
    (sum over c in idle, reset, protocol, downgrade_rx, over_budget_rx,
       liveness_tx, closed_tx of
       quic_fallback_<c> - quic_churned_fallback_<c>) / path-days,
  with endpoint_down and session_ended_rx left out entirely (session_ended_rx
  is churn by definition). over_budget_rx is in the sum: it is a close that
  counted as downgrade_rx before OVER_BUDGET existed (a peer's second trip
  past the gap cap), and a release before the code counts it as reset. It is a lower bound on fallbacks where QUIC failed
  while UDP kept working: any session end within the window counts, including
  one that the QUIC failure itself caused.
  `quic_close_received_<label>`: one per QUIC connection quinn reports as closed
  by a peer application close, by raw code (counted in `QuicConnection::new`'s
  watcher, because `QuicErrorKind` merges codes 1, 3, 4 and 5); a code with no
  name is `unknown_code`, always the last slot. A new code goes in before it,
  so a reader must take the last slot as unknown and not use a fixed index
  (SESSION_ENDED moved `unknown_code` from index 6 to 7, and
  VERSION_INCOMPATIBLE and HELLO_REFUSED from 8 to 10). A local close is not
  counted.
  `quic_path_age_at_close_<lt_1m|lt_10m|lt_1h|lt_1d|ge_1d>`: age of an active
  path at the teardown that ends it. `quic_establish_ms_p50`/`_p90`/`_samples`:
  from this node's Offer or Accept to active, on the session clock, first 256
  samples per period (`_samples` counts all). Both roles are mixed: a server
  times to its `ReadyAck`, a client to its `Ready`.
  Gauges `quic_paths_offered_or_dialing` and `quic_paths_active` are held by a
  `PathGauge` guard inside the attempt, so dropping the attempt leaves the gauge.
  `quic_paths_active` is also in `resource_utilization` beside
  `memory_rss_bytes`.
  `quic_flow_control_window_bytes`: the window every QUIC connection of this
  node starts with (the floor, per direction), set when the endpoint is built,
  0 without one; a state, not reset and not activity. A data path's windows
  then move within the buffer budget (`quic_window_*`, `quic_budget_*`).
  Not built: the `transport=legacy|quic` attribute on connection, transfer and
  disconnect events; quinn's RTT, min RTT and lost bytes on a QUIC transfer's
  events (those fields are None today); the per-peer byte counters and the
  dashboard for QUIC traffic; a per-path memory estimate.

QUIC data telemetry (#5940 e5b-8, `transport/metrics/quic_data.rs`): node-wide
counts of what paths' data sends and receives did, in one nested
`TransportSnapshot::quic_data` and uploaded flat, a key per non-zero count and the
gauge every period, 0 included (`QuicDataSnapshot::upload_keys`). Each is
recorded where the path decides it, into the path's `QuicPathStats` and the node's
`QuicDataCounters` together (`QuicPathLimits::counters`, `TRANSPORT_METRICS` unless
a test passes its own; tests read their own, never the global).
  quic_data_send_<short|large_short|stream|pipe>_<sent|maybe_delivered|
  not_opened_udp|failed_udp|dropped>; quic_data_event_<short_overflow_udp|
  data_refused|stalled_closed|udp_send_failed|suspect_entered|suspect_left|
  pacer_refused|ack_wait_released|stream_limit_full|not_opened_retried|
  not_opened_retry_sent|native_short_queue_full|native_worker_panicked>; quic_data_stop_<code> (stops a
  peer sent to data sends); quic_inbound_<QuicInboundOutcome> (every receive
  outcome, refusals by frame kind as short_refused_budget and
  stream_refused_budget); quic_enabled_data_paths; quic_live_data_paths (a gauge of
  paths with a route the peer has not refused data on, not reset, not activity;
  lowered once, at the refusal or when the attempt goes); quic_sends and quic_open_uni_waited (opens a
  path tried, data and control, and those that waited for stream credit);
  quic_streamed_sends and quic_stream_permit_waited; quic_bytes_sent and
  quic_bytes_received (quinn's UDP payload counts, reported by change at each 2 s
  tick of the acknowledgement watch and once more when the path's task ends);
  quic_sent_packets, quic_lost_packets, quic_lost_bytes and
  quic_congestion_events (quinn's PathStats, every path including shadow ones, by
  the same tick and once more when the path's task ends, so a path's last tick
  before it closes is counted, sums of the period). A CONNECTION_CLOSE quinn sends
  again after that report is in neither the byte nor the packet counts. A panic
  in the watch, which the path survives, ends nothing: the report is the
  receive supervisor's (recycle::PathReport); quic_loss_rate_<zero|lt_0_5pct|lt_1pct|
  lt_2pct|lt_5pct|lt_10pct|lt_20pct|ge_20pct> (a gauge of live paths that have sent
  at least 200 packets since they started, each in the one bucket of its own
  lost/sent over its life, moved as it changes, out when the path ends; every
  bucket uploaded every period, 0 included; no per-path values) and
  quic_ended_loss_rate_<bucket> (paths that ended in the period, by their final
  bucket, so paths that fail lossy still show) and quic_ended_paths_below_floor
  (paths that ended in the period before 200 packets). The same for paths that
  carry data, counted from the first report that finds the path carrying (the
  path's quic_live_data_paths flag, so a data bit that comes on after the watch
  started starts the count then, and a path refused data keeps its bucket until
  it ends): quic_carrying_loss_rate_<bucket> (gauge, uploaded at 0),
  quic_carrying_ended_loss_rate_<bucket> and quic_carried_paths_ended_below_floor,
  with quic_carried_packets_sent / _lost the subset of the period's sums sent
  while carrying. Shadow = total minus carried is a reconciliation residual:
  both are recorded in one record_path_loss call under the one loss lock, the
  exception the bug-prevention rule on a metric re-derived at the call site
  allows (as for broadcast_payload_mix). The single keys are not under quic_carrying_, which the two carrying
  families share.
  The same per-tick sent and lost packets, with the path's smoothed RTT, are
  recorded per peer into the node's ring::link_quality::LinkQuality (handed in
  through QuicSettings::link_quality), which the router prices and topology
  maintenance reads (.claude/rules/ring.md, "PACKET LOSS"). A tick whose RTT
  stands at 1.5x the path's minimum plus 5 ms is left out of that table,
  whether or not it lost packets, as a tick our own sending queued, up to
  half of the path's recent packets; the minimum is never forgotten.
  Two more gauges of live paths, moved at each watch tick under the same lock and
  left by the window's drop: quic_srtt_<bucket> (quinn's PathStats::rtt) and
  quic_tx_bps_<bucket> (UDP payload bits per second over the last tick), every
  bucket uploaded at 0; both are one tick's reading, so they describe the fleet's
  distribution, not a path's throughput. Packets in flight at close are dropped by quinn, not declared
  lost, so a final bucket can understate the loss at the end. The rate is quinn's lost over
  sent (quinn-proto 0.11.19), not a measurement of the link: sent counts every
  packet quinn built, acknowledgement-only ones included; lost counts quinn's
  loss declarations, and a packet declared lost and later acknowledged is not
  taken back; lost PLPMTUD probes are left out of lost while sent ones are in
  sent, and MTU discovery is off, so no path sends any. A shadow path's packets
  are mostly keepalives and acknowledgements, so its rate may not hold for
  data-sized packets. The sums and the buckets are updated and reset under one
  lock;
  quic_session_ended_with_data_path_<age> (sessions that ended while their
  path's route still carried data); quic_streams_sampled_paths,
  quic_streams_open_ge_<8|16|32|48> and quic_streams_peak_max (per path and period,
  the peak of inbound streams read at once, counted as inbound_concurrency counts
  connections); quic_send_resets (sends a path reset on this side, counted by
  recycle::SendAborts while the connection is open) and quic_path_ms (time QUIC
  paths were up, shadow ones included, added at each tick of the acknowledgement
  watch; the last tick to a path's end is not counted), whose ratio over a long
  window is resets per connection-hour (a path whose acknowledgement watch is
  off or panicked stops adding time but not resets, so the ratio errs high;
  each is logged, at WARN and ERROR); quic_send_resets_reached_<64|512|2048|4096>
  and quic_send_resets_path_max (paths whose lifetime reset count reached each
  level in the period, and the highest count a reset in the period took a path
  to). They are for the fixed charge, which takes quinn's stopped map at
  SEND_ABORT_LIMIT x QUIC_STOPPED_ENTRY_BYTES until field data justifies less.
  quic_pipe_source_<quic_fed_sent|quic_fed_dropped|udp_fed_sent|
  udp_fed_dropped>: pipes that ended sent or dropped, by what fed the
  inbound stream (each pair sums to quic_data_send_pipe_<result>), and
  quic_pipe_dropped_<source_error|source_stall_timeout|own_path>: the
  dropped ones by cause (quic_send::pipe_drop_cause).
  quic_short_dropped_<not_opened_exhausted|timed_out|paced|connection_lost|
  peer_refused_data|budget_refused|stopped_other|invalid_frame|source_error|
  queue_full|path_ended|no_udp_session>: Shorts counted in
  quic_data_send_short_dropped, by cause; they sum to it, because
  QuicPathStats::record_short_dropped is the only place a Short is counted
  dropped. The cause is chosen where the drop is decided (route::
  short_drop_cause in QuicPath::settle, DataRoute::queue_short, and the route
  worker's send_elsewhere). Causes seen only on a native path (no UDP session):
  not_opened_exhausted (no stream opened: the peer's credit after the native
  retries, or a wait on this side's own resources, which is not retried),
  timed_out, paced, connection_lost, peer_refused_data,
  budget_refused, queue_full, path_ended, no_udp_session, since a path with a
  UDP session sends those on UDP; stopped_other, invalid_frame and source_error
  can occur on either. A full native queue is native_short_queue_full, not a
  drop. transfer_failed, transfer_completed and transfer_completed_large
  events carry `transport`: udp or quic.
  quic_ack_wait_expired_<stream|short|control>: ack-wait expiries that
  counted as strikes (path::StrikeCheck), by kind; expected 0 on honest
  paths. quic_stall_close_<not_acknowledging|dark|credit_starved|
  stream_credit_withheld|ack_waits_expired|late_ends>: paths the acknowledgement
  watch closed, by why (recycle::Stall). quic_stall_would_close_<same
  labels>: times a rule that only observes would have closed a path:
  ack_waits_expired, dark and late_ends, each on paths with a UDP session
  (recycle::ACK_WAITS_EXPIRED_CLOSES_WITH_UDP, DARK_CLOSES_WITH_UDP,
  LATE_ENDS_CLOSES_WITH_UDP).
  quic_late_end_<stream|short|control>: sends whose end was acknowledged
  late, or not at all, though the peer had wholly acknowledged enough
  data-stream bytes since the end to have carried it (path::LateEndCheck),
  by kind; expected 0 on honest paths.
  quic_late_end_judged_<stream|short|control>: sends whose end reached the
  proof point of that check (the later data streams the peer wholly
  acknowledged outnumber the bytes ahead of the end), by kind; counted once
  per end, and the denominator for quic_late_end_<kind>: a late-end count of
  0 says little where this is also near 0.
  quic_dark_episode_<recovered_lt_5s|lt_10s|lt_30s|lt_120s|recovered_ge_120s|
  unrecovered|cap_held|closed_at_window>: dark episodes (recycle::AckWatch:
  packets outstanding, nothing acknowledged, nothing heard) by how they ended;
  read at the watch's 2 s samples, so none recovers in under 2 s, and
  `cap_held` is an episode ended by the egress cap holding this side's sends
  (the watch cannot tell then whether the peer is dark). The
  dark-path rule closes only a path that carries data (QuicPath::enable_data)
  and has no UDP session (a native path, recycle::DARK_CLOSES_WITH_UDP);
  on every other path (shadow paths, pairs outside the ramp's share, and data
  paths with a UDP session) it only counts, so the field shows how long real dark spells last. A spell is read
  up to when the peer is next heard from, which waits for quinn's backed-off
  probes after the outage ends, so it reads longer than the outage (in
  a_path_without_data_is_not_closed_by_a_dark_spell a 30 s outage read about
  45 s and a 100 s one about 200 s), and an outage whose backoff runs past
  quinn's 120 s idle timeout ends the path and counts `unrecovered`. The dark
  threshold (the 10 s window) was not revisited before 0.2.158: the ramp passes
  5% at T0 + 6 h with it as is. The release watch reads carried against shadow
  dark episodes (rule 14) through the 5% plateau, and the window is to be
  revisited from those numbers.
  quic_gate_loss_<queue|share|persistent|ecn|no_sample|ignored> (congestion
  events by the loss gate's verdict, recycle::loss_gate, reported by the path's
  report at each tick; over a path's life they sum to its quic_congestion_events,
  since quinn counts an event where it calls the controller, while one period's
  sums can differ by the events between a tick's two reads) and quic_gate_ended_queue_<lt_10pct|lt_50pct|
  ge_50pct> (paths that ended in the period after at least 20 verdicts, by the
  share passed as a queue). A path whose losses mostly read as a queue runs as
  plain Cubic, from a real queue or from jitter; with the path's loss rate this
  sizes how often jitter defeats the gate in the field.
  A family is the keys of one label list under one prefix
  (`QuicDataSnapshot::keys_by_family`). No other key starts with a family's
  prefix or with the prefix sibling families share (`quic_data_` for the send,
  event and stop families, `quic_streams_open_` for the levels), and no key starts
  with a prefix two of the snapshot's other keys share (`quic_send_`,
  `quic_paths_` and the rest), so a prefix sum never adds two kinds of count. The
  tests read the families from the keys and the other keys from the snapshot's
  serde fields, not from a list (`no_key_is_under_another_family`). The step-3
  stream-limit bars read quic_open_uni_waited over quic_sends,
  quic_stream_permit_waited over quic_streamed_sends (both counts of attempts),
  and quic_streams_open_ge_48 over quic_streams_sampled_paths.

Upgrade driver (`quic/upgrade/driver.rs`, #5940 step e5a-5b): QuicUpgrades is
per node (endpoint, policy, routes by address, live sessions by peer key, backoff
store), and exists only with an endpoint, a policy and a task registrar.
QuicPathState is a PeerConnection field; with none, as with QUIC off, there is no
task, no select arm and no GlobalRng draw. It owns one task per connection, which
runs the machine, so nothing of a negotiation runs inside `recv`, which only
`try_send`s a received Upgrade to it.
  Sends: UDP Upgrade messages are tracked packets, sent by the driver through
  UdpSender, which holds only what a send needs. It charges flight size and
  tracks the packet only after the socket took it, with no await between, so a
  send that fails or is dropped leaves nothing in flight. Control frames go through
  send_control_bounded in a task per send. Data goes by "QUIC send route" below.
  Paths: QuicPath::with_budget(.., SHADOW or DEFAULT by this node's data bit, the
  connection's inbound budget, the session's data channels), on the clock quinn runs on (PathClock: RealTime, or
  the network's VirtualTime in simulation). The machine reads the connection's
  time_source, the listener's clock. A data send on a path without both data bits
  is a debug assertion. The field is declared before inbound_budget.
  Liveness: nothing on the QUIC side, the two data arms of `recv` included, writes
  last_received_nanos or last_inbound_nanos, so QUIC inbound does not refresh the
  UDP session. An active
  path writes only quic_receipt_nanos ("Receipt stamp" above).
  With QUIC on, a UDP session differs by those Upgrade packets: they use packet
  ids, enter the sent tracker and flight size, are retransmitted and earn
  receipts.
  Promotion: the machine's Promoted is stepped from set_peer_identity on Set or
  Same only, so a dialled key alone does not start an upgrade. It first ends any
  older session of the key, through that session's lock (never held across an
  await): its path closes and its seed is filed. An older session arriving after
  a newer one ends itself. The compare and the write are one step inside
  by_key.entry(), after checking that this session has not ended, so an ended
  session adds no entry and an ended session's entry is replaced. Lock order: a
  by_key shard, then a session's state; nothing holding a session's state takes
  by_key. Session numbers order sessions in BackoffSeed filing.
  Backoff store: an LRU of SEED_STORE_ENTRIES (4096) peer keys with fixed-size
  values; the least recently used goes first.
  Attempts: the listener's attempt queue goes to a registered task
  (quic_attempt_router), which holds the upgrades weakly and routes by normalized
  address with try_send. An attempt nobody waits for is ignored and counted. The
  machine's deadline bounds a dial or an establish: its TearDown aborts the task.
  Address validation: only an attempt that returned a Retry token takes the live
  attempt's slot (Session::on_incoming, establishing). An attempt without one is
  answered with a Retry (QuicIncoming::retry), counted (attempt_retried) and given
  up with its permit and key hold; the session's own permit keeps the address on
  the allow-set. An attempt with no slot to take is ignored before this check, so
  no Retry goes out for it. Each upgrade costs one more round trip on the same
  OFFER_TIMEOUT and CONNECT_TIMEOUT, and quic_establish_ms includes it. The Retry
  and the token-bearing Initial are QUIC-class datagrams from an allowed source on
  both sides, the client having allowed the server's address when it dialled.
  Clients handle a Retry inside quinn, so any release can dial a node that sends
  one. The token is sealed with the endpoint config's token_key and bound to the
  source address, and is good for RETRY_TOKEN_LIFETIME (15 s, above
  CONNECT_TIMEOUT); past that quinn answers with a close and no attempt appears.
  quinn sends a Retry with try_send, so with the socket or the egress cap short it
  is lost like any datagram and the client's retransmitted Initial is answered
  again. A token proves the sender reads datagrams sent to that address; a sender
  that does can still take the slot, and fails the key pin.
  A connection for anything but the live attempt is closed with DOWNGRADE.
  Cleanup: ending a session removes its route and its by-key entry, each only if
  it is that session's, and drops its attempt. It runs at connection drop and if
  the driver panics. e5a-6 reads the machine's Outcome where Action::Record lands.

Upgrade policy (`quic/upgrade/policy.rs`):
`QuicPolicy::from_config(QuicPolicyConfig::new_with_memory(network_api, breaker, quic_memory_limit), availability)`
takes the config, the breaker's decision (`breaker::gate` returns it beside the settings, as
`Gated`) and the endpoint's availability. `QuicPolicyConfig::allows_native()` is true only when
`transport-quic` is `prefer`, `quic-max-paths > 0`, and the breaker is not suppressing QUIC; it
gates native-connect readiness, native-first gateway joins, and gateway native admission.
`disabled_by()` names the first rule that stops upgrades: `Mode` (off), `Breaker`, `NoPaths`
(`quic-max-paths` = 0) or `Endpoint(availability)` (not `Up`); `allowed()` is
true when none does. `admit()` returns a `QuicPathPermit` or
`PathRefusal::{Disabled(cause), Busy}`; `admit_native()` additionally refuses any mode other
than `prefer` as `Disabled(Mode)` before delegating to `admit()`, and `QuicUpgrades::setup_native`
holds the returned permit across setup and on `NativePeerConnection` until drop (separate from
`joiner`, so `native_joiner_key()` stays `None`). `Ok` does not prove the endpoint is
still up. `QuicPathPermits` holds at most `quic-max-paths` paths (upgraded and native) and, on a gateway
with admission on, native joiners, together in memory units (a path
`PATH_PERMIT_UNITS`, a joiner `JOINER_PERMIT_UNITS`, joiners at most a quarter
of the total); each permit is released on drop.

`quic-max-paths` is stored as text (`lenient_count`), like `transport-quic`,
so any value loads: an integer or string is kept as written, a bool or float
as its text, and an array, table or datetime as a placeholder. A value that is
not a whole number is ignored with a WARN at startup (only when
`transport-quic` is not off) and reads as the default, so a typo or a later
release's value cannot stop the node. On the command line a negative value
needs `=` (`--quic-max-paths=-1`): with a space clap reads `-1` as a flag and
refuses the command line, as for every numeric option.
The default is the node's connection limit (`Config::connection_limit().max`:
`max-number-of-connections`, lowered to the QUIC connection cap while the
node may carry data, with desktop peers capping effective QUIC memory at
2 GiB / 80 connections without raising smaller hosts), and a larger value is
lowered to it. Without data the limit rarely binds at the default (a permit is
held from the offer, so a path still closing can briefly hold a slot). With data
on a desktop peer whose host is under ~1.33 GiB (or with
`max-number-of-connections` above 80), on a gateway under about 5 GiB, or on a
hosted-mode server whose configured limit exceeds its host's QUIC cap, the
connection limit is itself the QUIC cap, so the ring and `quic-max-paths` are
bounded by the same number. A rollback to a release before
the key drops it: the older binary rewrites `config.toml` without it. It is
kebab-case from the start, so it has no `CONFIG_KEY_SPELLINGS` entry.

An unknown `transport-quic` value is off with a warning, never an error: a
crash-loop rollback
reinstalls an older binary, which must start with a value a later release
wrote, and keeps it in config.toml. `off` itself is deprecated: it still turns
QUIC off and logs a deprecation WARN at startup, since QUIC is to replace the
UDP transport (#5940).

```
QuicSocket (quic/socket.rs) is quinn's AsyncUdpSocket:
  → receive: reads the ingress queue only, one datagram per call, NEVER an
    error (quinn's endpoint driver stops on one); an IPv4 source is given
    as ::ffff:a.b.c.d on an IPv6 socket, the form quinn connects to there
  → send: one datagram per transmit (max_transmit_segments 1, no GSO);
    with a cap, try_take(len) first: short → WouldBlock, nothing charged;
    socket WouldBlock → the take is returned; any other send error is
    counted and reported as sent (quinn's connection driver stops on one)
  → UdpPoller: Ready when the socket can send AND poll_admit(1200) is
    Ready; its AdmissionWaiter sits in a Mutex only so the poller is Sync
QuicRuntime (quic/runtime.rs): now/new_timer on the TimeSource, spawn on
  GlobalExecutor. A timer reset to a later deadline keeps its armed sleep
  (VirtualSleep has no Drop deregistration) and re-arms when it fires.
config.rs sets every quinn and rustls value; tests pin each one quinn
exposes (its module doc lists the few it does not):
  grease_quic_bit(false) (the demux rule depends on it), versions [1],
  max_udp_payload / initial and min MTU 1200, no MTU discovery, no GSO,
  keepalive 15 s (None when the TimeSource disables keepalive), idle = the
  TimeSource's connection idle timeout, Cubic behind the loss gate
  (recycle::loss_gate::LossGate, see below) with its window capped to the
  configured bandwidth (recycle::CappedCubic; QuicRateLimit::without_loss_gate,
  test-only, gives plain capped Cubic), 4 uni / 0 bidi streams and a
  16 KiB receive window until a path takes data (a data path raises the
  streams to 16, then toward 64 with load, and its meter the windows), send window the floor (128 KiB,
  64 KiB under 2 GiB), stream receive window 8 MiB, no unreliable datagrams, no
  spin bit, migration off, max_incoming 64, incoming buffers 64 KiB / 1 MiB,
  no NEW_TOKEN tokens (Retry only), rustls ring, TLS 1.3, key exchange groups
  X25519MLKEM768 (0x11EC, quic/hybrid_kx.rs: RustCrypto ml-kem + x25519-dalek,
  since rustls ships it only with the banned aws-lc-rs) first, then ring's
  X25519, P-256 and P-384, one ALPN per attempt
  (freenet-quic/1 for an upgrade, freenet-quic/2 for a native connection; see
  "QUIC-native setup"), no SNI, no
  resumption, no early data. Keys and seeds (reset key, token key, CID key,
  quinn's rng_seed, initial destination CIDs): keys from the OS, seeds and
  CIDs from GlobalRng (see below).
Connection IDs (quic/cid.rs) carry a keyed BLAKE3 MAC, so quinn drops a
  short-header packet with a forged ID silently; quinn's own hashed
  generator can be spoofed and would answer it with a stateless reset.
```

QUIC loss gate (quic/recycle/loss_gate.rs, every QUIC path by default): Cubic
cuts its window on every loss, so under a few percent of random loss (Wi-Fi,
cheap routers) its window collapses and large messages take minutes. The gate
passes a congestion event to Cubic only when: quinn declares persistent
congestion; it is an ECN mark (lost_bytes 0; the socket reads no ECN today);
there is no RTT sample yet; the queue estimated around the lost packet's send
time is at least queue_threshold = max(10% of min RTT, 2 ms) (QUEUE_FRACTION,
QUEUE_FLOOR); or the smoothed per-round loss share is at least 0.25
(LOSS_SHARE_CEILING). Otherwise the loss is ignored (quinn still retransmits,
the window stays). Limits, all known and measured in the e5b-9 lab (tables in
#6185 and #6183, which tracks the follow-up):
- min RTT is never forgotten (deliberately: a windowed minimum would let the
  gate's own standing queue become the baseline). A route that grows longer
  reads the extra delay as a queue and the path runs as plain Cubic.
- On a drop-tail queue deeper than the threshold, with no random loss, it is
  exactly Cubic. On a queue shallower than the threshold (or an AQM such as
  CoDel/PIE whose target is below it, the common case for 100-250 ms node
  RTTs) congestion losses look random and only the 0.25 share ceiling stops
  the flow, so it holds a standing queue near the threshold and a competing
  flow keeps less of the link than next to Cubic (still far more than next
  to legacy UDP).
- Jitter above the threshold reads as a queue, so the gate passes random
  losses and the path behaves as Cubic (30 ms of jitter on a 100 ms path;
  10 ms of jitter there is still absorbed).
Verdicts are exported as quic_gate_loss_<verdict> and
quic_gate_ended_queue_<bucket> (see the telemetry keys above). Do not raise
the threshold, add a threshold cap or a windowed min RTT without lab cells
for jitter, AQM and shallow queues: each was tried and broke one of them.

QUIC FloorGate (quic/recycle/floor_gate.rs, #6641; on the share of
connections `quic-floor-gate-percent` selects, default 10%, the rest run the
loss gate): measures the path's random-loss floor p0 and does not pass that
much loss to Cubic. Mechanism:
- Rounds one smoothed RTT wide (at least 10 ms) are judged FINAL_LAG_RTTS (2)
  after they close, once they hold at least 4 RTT samples. A round is empty
  when its median RTT is within thr = clamp(5% of min RTT, 2 ms, 4 ms) of the
  lowest round median in the last 10 s (round medians, not the minimum
  sample, so jitter that moves every sample does not read as a queue) AND
  within LONG_SLACK (10 ms) of the lowest round median ever judged on the
  connection, so a queue that builds and stays flat, however long, does not
  become the baseline. That minimum is never forgotten, as the loss gate
  never forgets its minimum RTT, so after a lasting rise in the base RTT
  FloorGate is no worse than the loss gate: every round reads busy and the
  connection runs as Cubic. quinn connection migration is off in Freenet, so
  an address change (Wi-Fi to cellular) ends the connection and the next one
  starts fresh; a lasting rise on the same addresses (a route change) is the
  known limit shared with the loss gate. A queue already standing at the
  connection's first round is not detected; its drops read as random loss,
  bounded by the 6% cap and the per-round budget.
- Units: sent and lost are read as full-size datagrams (bytes / MTU; sent at
  the MTU in force when it was sent, lost at the MTU in force when the loss is
  reported, so across an MTU change they can differ for about a round trip). quinn calls on_sent for every datagram,
  ACK-only ones included, while lost bytes and acknowledgements cover
  ack-eliciting packets only; an average of on_sent sizes made one lost
  1200 B datagram count as up to ~20 packets after a receive-heavy spell. A
  small ACK-only datagram now adds only a fraction of a datagram to a round's
  sent, a slight undercount of p0. With small packets the 3-sigma margin,
  counted in datagram equivalents, is more generous than for full-size
  packets, and ten small lost packets give fewer veto samples than ten full
  ones.
- p0 is a decayed (0.97 per empty round) loss share over empty rounds, used
  once 100 packets are counted, capped at 6%. After 10 s with no empty round
  p0 is 0 and the totals start again at the next empty round. A round
  excuses at most p0 x sent + 3 sqrt(p0 x sent) lost packets; the rest pass
  to Cubic. In a small round that is a large share (2 of 10 at p0 6%); a
  2 p0 x sent + 1 cap was measured and rejected (it doubled completion time
  at 2% random loss in the lab). What is not excused goes to Cubic as one
  congestion event, and Cubic cuts its window once per recovery period
  whatever the byte count: any excess at all is a full Cubic
  decrease ("partial" counts budget use, not a proportional response).
- Policer veto: losses sitting at the top of the window (Mann-Whitney z >= 3.5
  over the last 384 samples, at least 8 lost and 16 delivered) hold p0 at 0
  for 20 s; nothing is learned while it holds.
- Queue-correlation cap: when losses sit in high-RTT rounds (z >= 3.0 over
  ~1500 error-diffused samples, at least 8 rounds and 8 lost), p0 is capped
  to the loss share of the lowest 25% of packets by round median, and is 0
  when those hold fewer than 100 packets. This is what keeps an AQM's drops
  (CoDel, PIE) from reading as a random floor.
- Persistent congestion, ECN marks (lost_bytes 0) and a loss from a round no
  longer kept always pass whole.
Lab results and residuals (Reno-style competitor, no real-path validation;
untested: FloorGate vs FloorGate, different RTTs, reordering, ACK
compression): #6641 and the PR that added it. Selection is per connection
and per direction (BLAKE3 of own key and remote address), so the two ends of
a connection may run different filters. Telemetry: controller `cubic_floor`,
`floor_<label>` in a transfer's gate_verdicts and `floor_p0_ppm`, node-wide
`quic_floor_<label>` and `quic_floorgate_pool_full`. Each FloorGate's state is
bounded by FLOOR_GATE_STATE_BYTES and held only by connections that run it.
A node-wide pool of slots (`floor_gate::FloorSlots`,
`quic::config::quic_floor_slots`: twice the selected share of the QUIC
connection cap, at most the cap) bounds how many do; a selected connection
that finds the pool full runs the loss gate. The pool is paid for out of the
buffer budget (`quic_window_budget_for`: memory / 16 less the pool, at most a
quarter of it), so QUIC_CONNECTION_CHARGE_BYTES and the connection cap are
unchanged and percent 0 costs nothing. The budget exists only while the node
may carry QUIC data (`may_carry_data`), so a shadow node, or one with a data
share of 0, runs the loss gate everywhere. `quic-floor-gate-percent` unset
means the default; a value that is not a whole number from 0 to 100 means
0 (off), with one WARN per process. The regression lab rows are
`scripts/lab_floor_regression.sh` on the `lab/floor-gate-regression-v2`
branch, not on main: it drives the `quic_lab` bench and lab hooks in the
transport (about 6,700 lines on that branch), so it cannot land on its own.
Run it from that branch with this tree's `floor_gate.rs` copied in.

QUIC memory: every connection starts with a 16 KiB receive window and 4 uni
streams (`config::INITIAL_RECEIVE_WINDOW_BYTES`, `INITIAL_UNI_STREAMS`): quinn
cannot take a grant back. A path that takes data raises
the streams to 16 at build (`config::DATA_START_UNI_STREAMS`, in tests and
simulations too), doubling toward 64 once the peer has had every stream busy
at once (holding a slot with its end not yet read; a stream whole and
waiting on this node's consumer is not busy) and as many again have
completed with no gap (a hole between received runs, or a first packet
read after a later one; a lost LAST packet leaves no hole and is not
counted), with none failing (any end but a completion, a reset by the
sender, the connection ending, or an end of this node's own doing: a
consumer that cancelled, or a consumer of new streams that is gone; through
the reader's `inbound::LimitTicket`), the connection not throttled and the buffer budget
charged at most 3/4 (`budget::QuicBudget::has_room`) at the completion that
would raise (`inbound::StreamLimit`, never lowered; a waiting one-packet
Short takes one off while it waits), and its meter raises the receive window to the
floor (128 KiB, or 64 KiB under 2 GiB, `budget::floor_window_bytes`); the
send window starts at the floor, and the stream receive window is the
largest a connection grows to (`budget::MAX_WINDOW_BYTES`, 8 MiB); all are capped at
`MAX_INBOUND_STREAM_BYTES_PER_CONNECTION`, which does not bind today
(`windows_never_exceed_the_reassembly_allowance` guards future constant
changes). A shadow path keeps the initial window. A data path registers a
`budget::ConnMeter` with the node's `budget::QuicBudget` (memory / 16,
`quic_buffer_budget_for`), which charges it (W + debt) + max(staging_cap(W +
debt), the staging cap as set) (3 x (W + debt) when the cap follows the
credit; the cap is never set below the bytes staged) + send x 9/8 + R_conn x
70 B + CONTROL_BUFFER_BYTES (144 KiB) and sets its windows at runtime
(`quinn::Connection::set_receive_window` / `set_send_window`). The charge at
the floor windows (`budget::floor_grant`) is part of the data path's fixed
charge, not of the budget: the budget holds only each path's growth above
it, so a path that arrives never pushes the budget over, whatever the
others hold. The bound is
memory <= data paths x (QUIC_CONNECTION_CHARGE_BYTES + floor grant) + budget.
The fixed charge includes the acknowledgement waits a path's dropped sends
leave (`path::ACK_WAITS_WITHOUT_PERMIT` 64 + STREAMED_SEND_LIMIT 48, each
QUIC_ACK_WAIT_BYTES 384 B: task, boxed stopped() future and map entry,
measured 296 B), 952,320 B in all.
Data paths are bounded by the connection limit, which is lowered to the QUIC
connection cap (`quic::config::quic_connection_cap`: an eighth of effective QUIC
memory, less the budget, over fixed charge + floor grant, every connection
counted as a data path) while the node may carry data
(`upgrade::policy::may_carry_data`: prefer with a data share above 0, and
quic-max-paths not 0; `Config::connection_limit`, applied in `NodeConfig::new`,
never below min-number-of-connections; the configured value is kept, so
config.toml is unchanged). Desktop peers cap effective QUIC memory at 2 GiB
(`DESKTOP_QUIC_MEMORY_LIMIT_BYTES`, cap 80 >= the 64 peer default, never raising
a smaller host). Cap 48 / 80 / 161 / 323 / 300 at 1 / 2 / 4 / 8 GiB / the 7600
MiB gateway (not monotonic across 2 GiB, where the floor window doubles: about
96 just under it), so the gateway default 200 is lowered below about 5 GiB and
the regular peer default 64 is lowered below about 1.33 GiB; QUIC then holds at
most an eighth of effective QUIC memory (128 MiB at 1 GiB).
A lowered default logs INFO, a lowered explicit setting WARN, and a limit
min-number-of-connections holds above the cap WARN, lowered or not.
With data off nothing is lowered, and the bound is per shadow path:
QUIC_SHADOW_CONNECTION_CHARGE_BYTES (498,152 B), derived from what a shadow
path GRANTS the peer, not what an honest peer sends (4 uni streams, the
16 KiB window and its staging cap, 256 gaps, the control channel full, the
ACK-only tail, and its own single control send: upgrade::machine::CONTROL_SENDS_PER_PATH;
`a_shadow_path_is_charged_for_what_it_grants` pins each input). At the
default 200 that is about 95 MiB. A node set to more connections with data
off holds proportionally more (1,000: about 475 MiB); that is stated, not
clamped. Below about 760 MiB the data-off bound is above an eighth of memory,
and the aggregate is checked from 1 GiB up: at 512 MiB with data off,
caches + hosting + 200 shadow paths come to about 431-464 MB depending on
pool size (1/4/16) against 75% of memory (403 MB). Stated, not clamped; lowering connections with data off is
a separate decision. The aggregate test sums the larger of the two cases
(`quic_memory_ceiling`: data on at the cap, or shadow at 200) with the caches
and the hosting budget in
`declared_caches_plus_hosting_budget_leave_room_for_the_runtime`, within 75%.
The clamp does not know whether QUIC actually runs (the breaker, a failed
bind): a node that runs without it keeps the lower limit.
  → W + debt: quinn records a shrink as debt paid by later credits; the
    meter mirrors it from the bytes the reader reads (where it can differ,
    it over-estimates). Every window change and every read
    of a connection happens in its receive task: a shrink another path asks
    for is applied in the shrunk path's own evaluation, after its pending
    reads are counted, and quinn is told after the budget's lock is
    released. Keep it so, or the mirror under-estimates.
  → Growth only when window-limited on CONTIGUOUS delivery (the in-order
    prefix of each stream, `RangeMirror::prefix`, at least 75% of a window
    per round trip), at most doubling, up to 8 MiB, while the path's charge
    stays within its share C (floor grant plus the budget split over the
    paths growing) and the node's growth within the budget. Bytes read above a gap are credit, never growth.
  → A grow that does not fit asks the paths furthest above C to shrink
    toward it; the room comes as their debt is read, never by taking credit
    back.
  → A path delivering under a quarter of its window per round trip for
    budget::IDLE_DECAY (10 s) halves its receive window toward the floor,
    once per period. Credit already granted stays charged until the peer
    uses it, so a peer that grew and went silent keeps its charge while it
    stays silent: that limits other paths' growth, not memory.
  → The send window follows 2 x cwnd within the same share, lowered only at
    half. A path whose sends filled at least 75% of its send window per round
    trip while 2 x cwnd is above it counts as growing for C, and a send grow
    held back by the budget below C asks others to shrink as a receive grow
    does (budget::tests::a_later_sender_reaches_its_share). A window lowered while streams opened before it are open stays
    charged until they end, at the largest window set while they are open
    (the stream's epoch, held until its data is acknowledged). Streams
    opened before the lower window is applied to the connection take the
    old epoch.
  → The gap cap R_conn is max(256, (W + debt) / 1 KiB), set as the window
    changes (`ConnRanges::set_cap`) and never below the gaps held; it is
    charged at the cap; a path without a meter keeps 256.
  → The staging cap (below) is 2 x (W + debt), set with it.
  → Evaluated from the receive task at most once per round trip (10 ms at
    least): on reads, at each 2 s acknowledgement-watch tick, and when the
    path's sends progress (`ConnMeter::note_send` wakes the receive task).
  → A running total: an evaluation does no work proportional to the number
    of paths, except counting the paths growing (at most once per 10 ms
    node-wide) and asking others to shrink.
  Telemetry: quic_budget_bytes, quic_budget_charged_bytes and
  quic_budget_charged_peak_bytes (growth above the floor grants only: a node
  with every path at the floor reports 0, so uploads neither),
  quic_window_grew, _grow_refused, _shrank, quic_staged_peak_pct.
  Staging (path/inbound.rs, `ConnStaging`): every stream is read unordered
  from its first byte, so quinn holds nothing for a stream beyond the chunks
  its reader has not polled yet. Bytes read for a stream before its header,
  metadata or control body has been taken are staged in one buffer per
  stream, from the read position to the highest byte staged, charged at its
  allocation size against the connection's staging cap (2 x (W + debt); 2 x
  the initial window on a shadow path), checked before the buffer grows. A
  read that would pass the cap stops its stream (EVICTED, evicted_staged); a
  second within 30 s closes the path with OVER_BUDGET
  (closed_staged_over_cap). A control body stays charged to staging until
  its stream's end arrives. The factor 2 is provisional until the 3c harness
  measures honest stops under loss.
  Not metered: unread chunks between two polls of a reader (bounded only by
  how long the reader task waits to run; 3c measures it under CPU load), and
  the fixed per-connection terms (`QUIC_CONNECTION_CHARGE_BYTES`).
`quic/config.rs` pins MEASUREMENTS of named terms under stated conditions
(`quic::memory_tests`, jemalloc-rounded on linux-gnu), not a ceiling on what
a connection can hold: `QUIC_CONNECTION_FIXED_BYTES` (64 KiB, an idle
connection with its path) and `QUIC_ACK_TAIL_BYTES` (240 KiB, the
acknowledgement-only packets tracked after the last ack-eliciting send, up
to quinn-proto's cap of 1000; M2 must re-check this term against
quinn-proto's behaviour). Not measured: datagram sizes other than 1200 B,
quinn's endpoint-to-connection datagram queue, send-side packet records and
the buffers behind sent data, allocators other than jemalloc, CRYPTO-frame
reassembly (`crypto_buffer_size` 16 KiB, charged in the fixed charge). Some quinn terms depend on
traffic rate and time rather than configuration, as the UDP transport's
dedup window (capped by count, `MAX_TRACKED_PACKETS`, but rate-dependent
below the cap) and sent-packet tracker do, so the per-path ceiling (memory
gate M2, #5940) cannot be the sum of these measurements alone. The node
aggregate sums this memory as the fixed charge and floor grant per connection
at the QUIC connection cap, plus the buffer budget (above). Shadow paths carry no data, so
what they hold is the fixed per-path terms, and Step 2's gate watches that as
RSS against `quic_paths_active`. The fixed
node-wide endpoint buffers are summed whatever `transport-quic` says:
`INCOMING_BUFFER_TOTAL_BYTES` (quinn's pending attempts) and
`QUIC_INGRESS_QUEUE_BYTES`.

The cap's `poll_admit` and `give_back` publish through Release/Acquire
atomics, not SeqCst, so a give-back racing a waiter's registration can miss
its wake (the store-buffer pattern); the waiter's own timer bounds the delay
to its deficit plus its stagger (one datagram's refill per waiter ahead of
it). Known and accepted.

The dual-stack test skips (printing SKIPPED) on a host without dual-stack
IPv6; set REQUIRE_DUAL_STACK=1 to make that a failure. Nothing sets it in
CI, so CI does not check that the test ran.

Key material (stateless-reset key, token key, CID MAC key) comes from the OS
entropy pool, never GlobalRng; quinn's rng_seed and the CID nonces stay on
GlobalRng. With `shadow` or `prefer`, a failed endpoint build logs a WARN and the node
runs with QUIC off. `accept` returns the attempt without awaiting its
handshake (QuicIncoming::establish), so one stalled handshake does not hold
back the next. QUIC integration tests run under a watchdog thread
(`bounded`), so a quinn driver that spins fails the test instead of hanging
`cargo test`.

In tests, two endpoints on SimulationSocket with one VirtualTime and a
seeded GlobalRng repeat the same event trace; the bytes differ, because
rustls's key exchange and the XEdDSA nonce use the OS RNG.

In SimNetwork: `with_transport_quic` / `with_node_transport_quic` set the
config value per node (`prefer` at a 100% data share unless set, whatever the
node default: the harness writes both into every node's config and pins native
connect and native gateway join to the release's own percents
(`QUIC_NATIVE_PERCENT`, `GATEWAY_NATIVE_JOIN_PERCENT`) with every gateway
marked native, the index once gateways are marked, so joiners try native
gateway joins; `with_unmarked_gateways` runs today's index, which marks no
gateway (gateway joins over UDP), for a test whose premise is a UDP join,
`with_udp_connect` turns native connects off for a test of the UDP connect.
The version ack (#5161) is on, as in production, so default simulations
connect natively; `disable_gateway_ack_version()` turns it off for a test of
the pre-#5161 behaviour. In a test build a loopback punch destination is
counted per socket address, since every simulated node is `::1` and one
shared per-host budget would refuse most native setups;
`"off"` opts a test back to legacy UDP,
`with_release_quic_data_share` reads the release's own share instead; an unknown value panics;
tests that start nodes outside SimNetwork, in `crates/core/tests` and through
freenet-test-network, get the platform default on purpose, as production does,
except where a restart after SIGKILL would trip a gateway's breaker on Linux or macOS; a
peer's short-run rule does not count a SIGKILL), and the
endpoint runs on the network's VirtualTime (`get_socket_virtual_time`;
RealTime in production, pinned by
`the_transport_endpoint_runs_on_virtual_time_only_in_simulation`). Its
bind-time GlobalRng draw (quinn's rng_seed) runs on
`GlobalRng::with_side_stream`, so an endpoint that is bound and idle does not
shift the run's main random stream. That is all the determinism tests cover:
once connections open, quinn's connection-ID draws
(`initial_dst_cid_provider`, the CID generator) take from the main stream
inside quinn's tasks. With endpoints idle, the one difference from QUIC off
is scheduling (one endpoint driver task per node), which changes some
connection choices, so a QUIC-on run is compared with QUIC off by the peers
that join, not by the exact edge set. Every runner moves that VirtualTime: the
direct runner from tokio's clock, the turmoil runners after each step
(`run_turmoil_on_virtual_time`); before that the turmoil runners left it at 0, so
no QUIC timer fired there. A record's `at` is on its host's own clock; under
turmoil each host's starts when its runtime is built. `probe_quic_endpoints_at` sends each
node a stranger's QUIC datagram during a direct-runner run, so a test can
check every endpoint was live (`not_allowed`) rather than failed to bind.
`SimNetwork::quic_upgrade_trace` returns a handle (`quic/upgrade/sim_trace.rs`,
tests only) with what each node's upgrades did, readable after the run,
including what arrived on the path and on UDP (`received a short on the path`,
`data arrived on UDP`, noted at the receiver whichever code sent it) and what each
send ended as (`sent a short on the path: ...`). It also
injects: `send_initial_on_each_attempt` (the node receives an Initial with the
peer's address as its source each time it allows that address, and records
`injected an Initial`), `make_record_wrong` (the key compared after the
handshake disagrees, so the path closes with IDENTITY_MISMATCH),
`fail_endpoint_at` (the endpoint
driver dies, recorded as `failed the endpoint at <ms> ms` on VirtualTime) and `run_as_release` (a peer reporting the crate's version reads
as a given release, since this tree reports a version below the negotiation
floor until the release bump). The first offer is 2-10 s after promotion, so give a run tens of
virtual seconds.
Other knobs: `with_node_advertised_version` (the version a node advertises
in its intro and AckConnectionV2, to emulate an older peer of the same
major.minor; compatibility checks keep the real version),
`with_quic_idle_timeout`, and `drop_quic_datagrams_between` (drops
QUIC-class datagrams, by the demux classifier, for one pair from a virtual
time; `simulation::QuicDatagramDrop`, kept across `with_fault_injection`).
`quic/test_tls.rs` holds only a plain Ed25519 identity for tests where a
peer presents a key that is not its transport key.

#### QUIC rollout (#5940)

There are no opt-in stages; releases do the rollout. An unset `transport-quic`
means `prefer` on every platform, Windows included (`QuicMode::default_mode`,
#6261). Windows first got a QUIC endpoint by default, in shadow mode (#6174),
once its breaker (a short run counts only if it panicked in QUIC code)
was confirmed on a real Windows machine (#6031: Windows Server 2022, kills, a
reboot, a logoff, `service restart`/`stop` never counted; injected aborts and a
crash loop under the run wrapper tripped). Not run on a machine, covered by the
rule that only a QUIC panic counts: Fast Startup, sleep, tray Restart/Stop/Quit
and an update exit. What it never catches: a crash not preceded by a QUIC
panic, a crash loop with runs of 10 minutes or more, and a fault that crashes
once a day. Every step watches: peers disappearing per version
against the previous rollout (a node that dies before reporting is absent from
every rate), endpoint-down, panics and breaker trips, RSS against
`quic_paths_active`, CPU and egress, and NAT success, connections and transfers.
From the first release with the Windows default, the release watch also reads
Windows separately: `quic_adapter_panicked` and `quic_breaker_trips` by version
against the previous release, and peers with `quic_breaker_suppressed`. Since
unix peers moved to the short-run rule (#6151), it also reads
`quic_breaker_start` by version: trips with their `quic_panic_at`, and on unix
peers how often `legacy_verdict` and `verdict` disagree. A
Windows QUIC panic in the field is read (location, version) before the next
release goes out.

- Step 0: the first negotiating release ships with QUIC off. Its nodes answer
  offers (`Decline{disabled}` with the key off); `upgrade_control_received`
  stays near 0 and UDP metrics do not change.
- Step 1: nova gateways and framework in shadow for 24-48 h. The 24 h gateway
  A/B runs only if something looks odd. Rollback: set the key to off and restart.
- Step 2: shadow on by default on Linux and macOS, then Windows once its
  breaker was confirmed on a real machine, then every other platform once no
  platform lacked a breaker (`QuicMode::default_mode`). Gate: at least 95% upgrade
  success by `established_as_offerer / accepted`; fewer than 1 fallback per
  path-day excluding endpoint and restart causes; memory within the measured
  terms (about 0.3 to 0.5 MiB per idle path). An abort spike stops the step.
  Shadow carries no data, so it does not measure `MAX_UNI_STREAMS`.
- Step 3 (e5b): data on a slice of pairs chosen by a hash of their two keys, so
  both sides agree with no extra message, ramped within one release over 24 h
  from its start (5% for 6 h, then to 25% at 12 h and 100% at 24 h; "Data slice").
  QUIC's memory is bounded by the buffer budget ("QUIC memory" above) and summed
  in the node aggregate at the QUIC connection cap, to which the connection
  limit is lowered while the node may carry data. Pairs outside the slice are
  the control while it grows. Started by 0.2.158 (#6224, T0 2026-11-16 02:30
  UTC), with the release watch and the emergency-stop branch beside it. Keep
  the stream limits if permit waits plus
  `quic_open_uni_waited` stay below 0.5% of sends and ge_48 below 0.2% of
  path-windows.
- Going to 100% is default-on. Per slice against its control: fewer transfers
  that hit an RTO; p90 queueing at 1 MiB or more no worse than 262 ms; timeout
  disconnects no worse; CPU per byte at most 1.5x; OS egress at most cap + 5%;
  memory no worse than UDP; zero panics or endpoint-downs attributable to QUIC;
  over the slice's release; and the kill switch rehearsed once (a default-off
  release through the stagger). The stream-limit bars are re-derived from real
  data, not loosened.
- Rollback at any step is a release through auto-update's 0-4 h stagger: for
  the data ramp, no ramp and 0.2.156's defaults (shadow on Linux and macOS, off
  on every other platform, including Windows); default-off when QUIC itself is at fault. Per-path fallback to UDP and the breaker work without a release. A
  node in a broken state may not self-update.

Simulation scenarios (`tests/simulation_integration.rs`, `test_quic_*`): two
nodes established with traffic on UDP; data bits on each side, where only both
enable data; data at a test percentage, where messages go on the path, come out of
`recv` and decode as real messages, with no data on UDP once the path carries it; a
state past the streaming threshold as a Stream end to end, stored by the receiver;
QUIC-off peers decline `Disabled`; peers
below the version floor are never offered; blackholed and idle paths fall back
and are re-offered; a wrong key closes with IDENTITY_MISMATCH; endpoint-down
closes every path; an Initial the peer did not send is retried and the real dial
establishes; a replaced or restarted session closes its path and keeps the
backoff; a mixed shadow / off / below-floor network forms paths only between
shadow nodes; `quic-max-paths` = 1 declines `Busy` without a charge.

#### QUIC identity (`transport/quic/identity.rs`, #5940 step c3)

```
A node authenticates in the TLS 1.3 handshake with a raw public key
(RFC 7250) made from its EXISTING X25519 transport key. No new key, no file,
no extra message, no exporter proof.
  → Signing: XEdDSA (Signal's spec, the `xeddsa` crate) with the X25519
    secret, as Ed25519 (scheme 0x0807). Nonce randomness from the OS
    (SysRng), NEVER GlobalRng (code-style.md OsRng exception). Debug of the
    signing key, signer and identity shows the public key only.
  → Presented key: the Edwards form of the X25519 public key with SIGN BIT 0,
    in an Ed25519 SubjectPublicKeyInfo. Sign bit 0 is XEdDSA's convention:
    the signer negates its scalar when its natural Edwards key has sign 1.
    PeerKey::of refuses (UnusableKey) any key no node can hold: a
    non-canonical encoding (bit 255 set or u >= p), a small-order Edwards
    point (forgeable without a secret, since Ed25519 verification does not
    check the key's order), a point with a torsion component (would let one
    secret authenticate as up to 8 keys), and u = -1 (no Edwards form).
  → Verification is PINNED to the key the caller expects: the presented
    SPKI must equal the expected key's exactly (public bytes; ct_eq only
    for uniformity; no chain), the scheme must be Ed25519, and the
    signature is checked with ring against the EXPECTED key. Anything else fails the handshake.
  → Client: connect(addr, &expected_server_key) builds TLS pinned to it.
  → Server: allow_peer(addr, &expected_client_key) puts the address on the
    allow-set AND records the key and the connection's kind (QuicPeerPermit;
    a second key for an address already held, or the same key for the other
    kind, upgrade or native, is KeyConflict). accept() looks the key and kind
    up by the attempt's (normalized) address and accepts with a per-attempt
    server config whose TLS is pinned to the key and offers that kind's one
    ALPN (Incoming::accept_with); an attempt
    with no recorded key is ignored. The endpoint's own server config
    (needed so quinn passes Initials to accept) refuses every client.
  → When the SERVER refuses the client, the client may see connect()
    succeed: TLS 1.3 lets it finish before the server's verdict, and the
    server's CONNECTION_CLOSE ends the connection at once. The server never
    gets a connection from an unexpected key.
  → The expected key comes from the node's own record, never from an
    upgrade message. A connection's transport (PeerConnection) holds its
    peer's key: the key it dialled, for an outbound connection, and, only
    when the transport has a QUIC endpoint (TransportHandle::quic_endpoint),
    the key the node promoted the connection into the ring under. The
    bridge sends that as ConnEvent::SetPeerIdentity when the ring takes the
    connection (P2pConnManager::tell_transport_peer_identity: after
    handle_successful_connection adds it, and when
    promote_existing_connection returns Promoted, once the connection is
    bound), with the key the node bound to it (identity::bind). With QUIC
    off nothing is sent. Counters (conn_identity_*): transport_key_sent
    (handed to the connection's task), transport_key_undelivered (not handed
    over within the 1 s fallback; not re-sent), transport_key_set / _same
    (the transport took it), set_proven (a QUIC-native connection's key,
    proven in its handshake, bound as IdentitySource::Proven), and
    promotion_key_mismatch (promoted under a key
    that is not the bound one; nothing sent) and transport_key_refused (the
    transport holds another key and keeps it), which must stay at 0 (the
    simulation tripwire and test_quic_prefer_forms_a_mesh_of_the_same_peers_as_quic_off
    assert it).
    A ring member's transport can still hold no key: a key not handed
    over within the fallback is not re-sent, and a promotion that finds
    the address already in the ring (AlreadyInRing) sends none. The
    upgrade (e5a-5b) must treat a transport with no key as not eligible,
    never as "any key". An inbound transport's key is the key the node
    bound from the peer's claim, not one the transport authenticated; the
    QUIC handshake is what checks it.
  → A client nobody named (a gateway admitting a native join, A7b; called
    only from the gateway admission path): ProvenClientKey takes the key the client
    presents instead of pinning one. peer_key_presented accepts only an
    exact Ed25519 SPKI (prefix + 32 bytes) with sign bit 0, no chain, a key
    PeerKey::of accepts, in its canonical encoding; the signature must be
    Ed25519 under that key (scheme and bytes checked before ring). The
    verifier keeps no state, so one server_tls_proven configuration serves
    any number of handshakes; the identity is read after the handshake from
    the connection's peer_identity() (proven_client_key, which parses it
    with peer_key_presented again), so it belongs to that connection and a
    completed handshake. Read it only on a fully established connection,
    never one from Connecting::into_0rtt(): rustls records the client's
    certificate before the client's Finished. server_tls_proven offers
    freenet-quic/2 only. It proves possession of the key's secret, nothing
    more.
Tests: conversion vs curve25519-dalek 5 (random keys, bit 255 set, u = -1),
signer key == verifier key over many keypairs with both natural sign bits,
signatures verified by ed25519-dalek and refused with any bit flipped,
nonce differs under one GlobalRng seed, handshakes in both directions, and
refusal of a wrong server key, a wrong client key, a plain Ed25519 key on
either side, and a man in the middle with its own key on either leg.
```

#### QUIC-native setup (`quic/native/`, #5940 QUIC-native connect, A4)

`setup::connect_native`, `setup::accept_native` and `setup::join_native` (a
gateway join, phase B) are `pub(in crate::transport)`, called only by the
upgrades hub's
`QuicUpgrades::setup_native` (A5b, below); the endpoint's native side
(`native/endpoint.rs`: `allow_native_peer`, `dial_native`, `send_punch`)
stays `pub(in crate::transport::quic::native)`, and registering a native
waiter is private to `setup`. Since the floor release the connect op asks
for a setup for every ready pair (`QUIC_NATIVE_PERCENT` 100; it was 25 in A+ step 1), gated
on `operations::connect::native::NATIVE_DIAL_READY` (true). There is no
runtime kill switch: the acceptor decides on `min(offered, own)`, so a
reversal takes effect for a pair once either side has updated.

```
ALPN per attempt: an address allowed with allow_native_peer is accepted with
  freenet-quic/2 only; every other address keeps freenet-quic/1. An address
  is allowed for one kind at a time (KeyConflict for the other). dial_native
  offers /2 only, with a 100 ms initial RTT (NATIVE_INITIAL_RTT).
Router: an attempt from a native-allowed address goes only to
  native::waiters (QuicUpgrades::dispatch), never to an upgrade session. The
  only production registration is in accept_native. Handing an attempt over
  counts it against the waiter (up to MAX_IN_FLIGHT, 2: a client's first
  attempt and its overlapping second) until its InFlight guard drops;
  further ones are ignored.
  An attempt without a Retry token gets a Retry first (one more round trip
  in the window).
Hello (native/hello.rs, frozen layout) is exchanged on one uni stream each
  way (native/exchange.rs). A malformed one closes with HELLO_REFUSED; a
  version this node cannot talk to closes with VERSION_INCOMPATIBLE and this
  node's 8 version bytes as the reason (close_with_reason). Version rules
  are the UDP handshake's (connection_handler::native_version).
Punches (native/punch.rs): byte 0x03 + 8 GlobalRng bytes, sent on the
  endpoint's socket with try_send (charged unpaced), at once and every
  250 ms, at most 32 per setup (288 B). A client also sends at most 14
  padded Initials (INITIALS_PER_DIAL): the hybrid ClientHello takes two
  Initials, and quinn sends two probes per timeout, so 10 in 8 s and a
  close; a Retry does not reset the probe count and the ClientHello is sent
  again in two Initials, so 13 of 14 after a Retry. A client setup is
  charged 17088 B per attempt (twice, 34176 B, when it starts its
  overlapping second attempt) and a server setup 288 B,
  each charge before anything is sent. PunchBudget: four client dials
  (4 * CLIENT_BYTES_PER_DIAL, 68352 B) per destination
  per minute (an IPv4 address, or an IPv6 /64), and 1 MiB per minute for the
  node (provisional); 4096 destinations remembered, and a new one replaces
  the least recently charged only once that one has refilled (else
  refused, PunchRefusal::Table), so forgetting never gives bytes back early.
  Proven peers: a peer is proven by a completed native setup (Hello
  exchanged, as dialer or acceptor) or a successful gateway hand-off
  (`hand_off_join`; a failed hand-off proves nothing), never by a UDP
  connection. A proof is keyed on (IPv4 address or IPv6 /64, peer key), so a
  peer whose NAT rebinds its port keeps it, and lasts PROVEN_TTL (6 h) from
  the last completion. A setup to a proven peer is charged to an allowance
  instead of the shared budgets: ALLOWANCE_BYTES per peer (two client
  dials a minute), IP_ALLOWANCE_BYTES for all proven peers at one address
  together (four dials), NODE_ALLOWANCE_BYTES for the node (1 MiB). A spent
  allowance falls back to the shared budgets, so a proven peer is never worse
  off than an unproven one. Dialed proofs hold 1024 peers and joined proofs
  a separate 256, so join volume cannot forget a dialed proof. A full set
  forgets an expired proof, else the least recently used, only once its
  allowance has refilled, and a joined peer that is later dialed moves
  across with its allowance as it stands: forgetting or migrating a proof
  never refills an allowance. All allowance figures are provisional until the
  refusal counters (`connect_native_punch_*`) have field data.
  The silent-peer test checks a client sends no more than it was charged
  (twice CLIENT_BYTES_PER_DIAL, as its second attempt starts).
Setup (native/setup.rs): one window, 8 s cut to the caller's deadline, not
  started with less than 4 s left; punching, the handshake and the Hello
  exchange all inside it. The server waits 4 s more
  (SERVER_WINDOW_ALLOWANCE), so a client that starts late still finds it. The budget is charged after the checks that fail
  without sending (window, key, waiter, allow). Roles by key order are the
  caller's decision.
Not decided here (A5): fairness between the requesters that steer setups,
  for both budgets. A client setup that overlaps (a silent or lossy
  destination) is charged CLIENT_BYTES_PER_DIAL (17088 B: punches plus
  INITIALS_PER_DIAL 14, sized for the two-Initial hybrid ClientHello) twice,
  34176 B, so a requester steering two such setups a minute at one
  destination empties that destination's budget (PUNCH_BUDGET_BYTES, four
  dials, 68352 B; four a minute when each setup takes one attempt), blocking native
  setups to every peer behind it; steering about 31 a minute (about 61 with
  one attempt each) empties the node budget (NODE_PUNCH_BUDGET_BYTES, 1 MiB), blocking native
  setups to every destination. Both must be fair before UDP is removed.
  The proven-peer allowance changes who is starved, not whether: setups to
  proven peers no longer draw on the shared budgets while their allowance
  lasts, so steered setups starve unproven destinations first, and the
  allowance pools are finite rate limits of their own.
```

Native connection (`peer_connection/native_connection.rs`, A5a): the
`PeerConnectionApi` over a native connection, built by
`QuicUpgrades::setup_native` once a native setup gives a connection.

```
Path: QuicPathLimits::NATIVE (DEFAULT with udp_fallback off) and data
  enabled at once. A send whose next step would be UDP is given up (counted
  Dropped, a stream's completion told Dropped), and a quiet timeout never
  makes the path suspect (suspect only diverts data to UDP); a dark path
  ends by the stall close or the acknowledgement watch's dark rule. A peer
  refusing data (NOT_ACCEPTING_DATA) closes the native path at once
  (QuicPath::stop_sending_data); left open it would drop every later send.
  Upgrade paths keep udp_fallback on and are unchanged, unless
  breaker::UDP_FALLBACK is false (not yet: D-3, dark): QuicPathLimits::
  effective_udp_fallback then turns it off for every path, which removes the
  PATH-level fallback only. The connection still sends on its UDP session
  when it has no route.
Shorts: DataRoute::native, no UDP sender. queue_native_short refuses a full
  queue with TransportError::SendQueueFull (Transient: the connection
  survives, the message is counted quic_data_event_native_short_queue_full,
  not Dropped, and no ShortOverflowUdp), and an ended path with ConnectionClosed. The worker drops and counts a short it
  cannot put on the path (ended, or refusing data while it closes).
Receive: recv reads the path's inbox through InboundDispatch, the same record
  a UDP connection keeps (metadata dispatched once, stream ids not reused).
  When the connection ends, both inbox channels are drained before recv
  fails.
End reasons (close_reason after recv fails): quinn's idle TimedOut is
  CloseReason::IdleTimeout; everything else is CloseReason::QuicPath with a
  QuicPathEnd. A close this node makes records its cause at the close site
  (QuicCloser::close_for: Stalled, NotAcknowledging, SendAborts,
  PeerOverBudget, RefusedData, PeerRefusedData, ReceiveTaskPanicked), first
  cause wins; a
  local close with none is ClosedLocally, the peer's close (application or
  transport level) ClosedByPeer, and any other end Lost. The disconnect label is QuicPathEnd::label.
Pacing: the bandwidth limit paces its data with a LimitPacer on the path's
  clock, as an upgrade session's does, except that a message the pacer
  refuses is dropped (no UDP to send it on) and nothing is charged as
  fallback debt. A native connection counts in the node's shared bandwidth
  pool (GlobalBandwidthManager) while it lives, as a UDP connection does, so
  its share of the total limit shrinks with the connection count.
Drop: closes with NODE_DROPPED_PEER at once (send tasks hold the path) and
  cancels its unclaimed inbound streams, as PeerConnection's drop does.
send_bytes_observed is always Unobserved: no message is a stream it reports.
A route worker panic is counted on the path and node-wide as
  quic_data_event_native_worker_panicked, then raised again (an upgrade's
  worker counts as quic_upgrade_task_panicked).
The transient-send warn in peer_connection_listener is throttled per
  connection (1st, 2nd, 4th ... failure, with the count), since a backed-up
  short queue refuses every send with SendQueueFull.
```

Native connect (`operations/connect/native.rs`, `quic/upgrade/driver/native.rs`,
A5b): the connect op asks for a native connection when the acceptor decides
`Native`. On in production at `QUIC_NATIVE_PERCENT` 100 (25 in A+ step 1), for
`transport-quic = prefer` nodes only (gates above); a simulation sets the
percent per node with `SimNetwork::with_native_connect` /
`with_node_native_connect` (`NodeConfig::native_connect_override`). Native
gateway joins to a gateway marked native in the index are on
(`GATEWAY_NATIVE_JOIN_PERCENT` 100).

```
Readiness: NativeConnectState, one per node in the ConnectionManager. Ready
  when dialling is on (NATIVE_DIAL_READY, or the override), this node's own
  QUIC endpoint is up (its QuicAvailabilityWatch from TransportHandle, read
  per node: the process-wide quic_endpoint metric is shared by simulated
  nodes), and QuicPolicyConfig::allows_native() is true (set_endpoint's
  `allows_native`: mode is prefer, quic-max-paths > 0, and the breaker is not
  suppressing QUIC; a native connection carries application data, which shadow
  keeps on UDP, so a shadow, off, zero-path, or breaker-suppressed node is
  never ready in any role, including gateway joins). The joiner's offer reads
  readiness(); the relay's decision reads acceptor_readiness() (the same,
  except that a node whose joiner role is off in a simulation still decides).
Dial: NodeEvent::ConnectPeer and HandshakeCommand::Connect carry a
  DialTransport. A native dial registers no UDP expectation and runs
  OutboundConnector::connect_native -> QuicUpgrades::setup_native: first
  checks QuicPolicy::admit_native() (refusing local policy disables as
  `disabled` and a full `QuicPathPermits` cap as `paths_full` before touching
  `native_setups` or `punch_budget`, holding the `QuicPathPermit` until setup
  fails or the resulting `NativePeerConnection` drops); the
  higher key is the server (accept_native), the lower the client
  (connect_native); one PunchBudget per node shared by both roles; at most
  NATIVE_SETUPS_MAX (64, lowered to the connection limit) setups at once,
  refused at once past that (setups_full). Each end is counted once as
  connect_native_setup_<label> by an exhaustive match on the setup error.
Joiner: joiner_response_action gives Native when it offered and can still
  dial. Acceptor: dispatch_expect_connection_from takes the response's
  decision; every accept site passes it (source-scrape pin).
Fallback: a failed native setup is followed by today's UDP dial to the same
  peer (joiner: before anything counts the acceptor failed; acceptor:
  expectation plus dial). Both sides start it NATIVE_FALLBACK_AFTER (12 s,
  the server's window) after their own reference, never earlier: the
  acceptor's decision, the joiner's receipt of the response. Both setups
  have ended by then, and the references are the response's travel time
  apart, so the two hole punches (NAT_TRAVERSAL_DEADLINE, 3 s each) overlap.
  Falling back as each setup ended would not: the client's window ends 4 s
  before the server's (behind port-restricted NATs every peer fallback then
  misses, test_quic_native_blocked_pairs_connect_over_udp_behind_nats).
  The joiner plans each dial (op_ctx_task.rs plan_acceptor_dial): a native
  dial carries an absolute deadline, the common fallback time
  (DialTransport::Native { deadline }), and the setup takes what is left of
  it when it starts, so time spent reaching the transport comes out of the
  window. It dials native only while at least NATIVE_MIN_WINDOW_LEFT (4 s)
  of the ACCEPTOR's window is left, by the acceptor's role
  (native_setup_window: 8 s as client, 12 s as server, from the response's
  arrival); otherwise it dials UDP at the fallback time with no native
  attempt, which could only time out. A UDP dial waiting
  for its fallback time holds no dial slot: the queue moves on at once, so
  a joiner with a connection can briefly have two dials in flight (the next
  acceptor's and a fallback). A UDP dial asked for while a native dial to
  the same address is pending (another CONNECT's) runs BESIDE it
  (EventListenerState::udp_beside_native): not merged into it, which failed
  it with the native dial, and not held back, which punched late. An
  outcome answers only its own transport's callbacks, except that a kept
  connection answers both dials' requesters, since all asked for a
  connection to that peer (never answered Ok without a kept connection).
  It is promoted first if ANY of them needs a ring connection (ConnectPeer
  with transient = false: EventListenerState::awaiting_promote,
  BesideUdpDial::promote), and they get Err if the ring refuses it
  (answer_with_open_connection). If a connection at another address holds
  the peer's key, that one is promoted and is the answer. An inbound
  connection with no peer_id (unexpected, or a native join) does not settle
  a pending dial; the dial's own outcome does, with that connection if the
  peer has since been bound to the dialled key. (If the transient budget
  closes that connection, the dials waiting at its address are failed with
  it.) Dials are merged by address alone: two keys dialled at one address
  share one outcome.
  SURVIVOR RULE (design note 10.2 item 18): when a node holds, or is handed,
  a native and a UDP connection to one peer key, it keeps the native one,
  whichever came first and whether the UDP one was dialled or arrived
  inbound (matched key looked up by key, else the address:
  native_holds_peer), as long as the native entry is LIVE (heard from within
  identity::HOLD_WINDOW, 30 s). A quiet native entry (peer restarted, NAT
  rebound) does not hold the peer: the UDP connection takes the ordinary
  replace, or it would be refused until the 120 s QUIC idle timeout. Both
  ends apply the rule, so they normally agree with no message. Residual:
  each end judges liveness on its OWN receipt stamp, so a UDP connection
  arriving just as one end's native connection crosses HOLD_WINDOW can be
  kept at one end and dropped at the other; that needs the native
  connection silent for about two keepalive intervals (HOLD_WINDOW >= 2 x
  KEEPALIVE_INTERVAL is a const assert in identity.rs), so about two lost
  keepalives. Rare; measured in the first enable step by joining both ends'
  setup outcomes (gate 22) before native goes wider (design note 10.2 item
  18). Native only wins once it has carried a frame from the peer (option
  (b), #6294): each native connection sends one probe when it starts
  (send_native_probe) and its listener reports its first decoded message once
  (ConnEvent::NativeFirstFrame), because only one end may have finished the
  native setup. Native second: kept beside the UDP entry (hold_native,
  P2pConnManager::held_native, one per address, a newer one replaces it) and
  swapped in on its first frame by promote_held_native, which replaces only
  the transport (sender, connection id, receipt, remote version) and keeps
  identity, ring membership, transient status, ReadyState, connected-since
  and health (no promotion, prune or budget call). UDP second: dropped if the
  native entry has already carried a frame; otherwise it becomes the entry
  in place (swap_udp_in_beside_native) and the native connection is held,
  the same way. A held native connection is dropped after HELD_NATIVE_WINDOW
  (15 s, the event loop wakes for it) with no frame, when it closes, or with
  its entry (remove_connection); a frame after the deadline does not
  promote. If the UDP entry closes while a native one is held for the same
  key, the native one becomes the entry (the peer may have promoted it and
  dropped UDP). A holder at another address keeps the drop. A native dial
  onto an entry bound to ANOTHER key takes the ordinary replace (the entry is
  stale). Two UDP connections keep the old later-replaces-earlier behaviour.
  record_success runs before any
  keep/swap/drop. A dropped UDP dial's requesters are answered with the
  native holder's address, and an unused reservation at the dial's own
  address is released. Counted: connect_native_survivor_{swapped,udp_dropped}
  (swapped is counted at promotion, not at arrival),
  connect_native_both_dials_connected_{udp,native}_first (beside pair only).
  One-sided native setups (one end connected, the other's setup failed;
  10.2 item 20) are NOT counted locally: no counter at one end can see them
  (a "native won then closed soon" counter was tried in #6255 and both
  missed them and counted unrelated closes). They are measured by joining
  both ends' setup outcomes by the CONNECT transaction (in simulation, the
  native wire trace's native_setup_pairs).
  A UDP dial beside a native one that fails while the native dial is
  pending neither backs off (a 30 s backoff would refuse the native dial's
  own fallback) nor marks anything; once the native dial has ended without
  a connection it takes the ordinary failure path, backoff included. A
  native failure marks
  no failed address and records no peer backoff, so the fallback is not
  refused. Until UDP is removed a failed native setup never costs the join
  (test_quic_native_failed_setups_fall_back_to_udp, which also checks that
  each failure is followed by a UDP dial from that node to that peer).
  The server waits longer than its client, so the client's fallback can
  connect the pair before the server's setup ends; a native failure for an
  address that is already connected is only reported (its failure must not
  be recorded against the live peer), and a requester still waiting gets
  that connection if it is the dialled peer's, else the failure. A UDP dial that fails for an address with a live transport
  (any key; the ring entry and the failed-address marks are address-keyed)
  leaves the ring entry in place and releases only the pending reservation,
  with no failed-address mark, gateway-failure record or backoff (#6227).
  With no transport at the address the handler behaves as before: the
  in-transit prune runs (skipped while a UDP dial beside a native one is
  pending).
Success: the connection's key is bound as IdentitySource::Proven; a
  gateway records a JoinTransport::Native join.
Rescues, and no demotion: a RESCUE is a native setup that failed on the path
  (timed_out, handshake_failed, hello_lost:
  NativeSetupOutcome::says_native_failed_on_path; a refusal by the node's own
  limits or a Hello the peer answered says nothing about the path) and then
  UDP to the same peer connected. It is counted
  (connect_native_rescued_by_udp_{joiner,acceptor}) and nothing acts on it.
  Native-connect demotion, a per-role streak of three distinct-peer rescues
  that turned a node's offer (joiner) or decisions (acceptor) off for 6 h,
  was removed: field data for 0.2.167 at 100% native showed ~6% of acceptors
  and ~4% of joiners demoted within hours, each costing a node 6 h of UDP,
  against about 7 s of extra setup per node-hour for a demoted node that
  keeps trying native (healthy nodes ~3 s, bounded at 20 s by
  NATIVE_CONNECT_WITHIN). A node with repeated native failures keeps
  offering its percent and keeps deciding Native; each failed setup falls
  back to UDP as before. connect_native_demotions and
  connect_native_acceptor_demotions stay in the snapshot JSON as always 0.
  Known residual of the rescue counters: a joiner whose plan for an acceptor
  was UDP at the fallback time (UdpAt, the response arrived late in the
  window) never dials native but does dial UDP, so that acceptor counts a
  rescue it did not earn; likewise a joiner whose own native setup was
  refused locally (TooLate, OverBudget*, SetupsFull, AlreadyWaiting,
  AllowSetFull, KeyConflict, UnusableKey) and fell back to UDP.
Setup admission: before deciding Native, the acceptor admits the setup
  (NativeConnectState::admit_acceptor_setup, through
  RelayContext::admit_native_setup), by joiner ADDRESS, the unit native
  setups, allow-set slots and dial coalescing all use: at most
  acceptor_pending_setups_max(max_connections) addresses pending (half of
  the node's native setup slots, NATIVE_SETUPS_MAX lowered to the connection
  limit as QuicPolicy::native_setups_max is, so the node's own dials as
  joiner keep the rest), at most ACCEPTOR_PENDING_SETUPS_PER_SOURCE (4) from
  one source (put::stream_admission::Source: an IPv4 address or an IPv6 /64;
  loopback counted per port for local test networks), and only with a known
  address. Another CONNECT to a pending address shares its entry (a
  refcount). While UDP exists (breaker::udp_fallback()) a refusal decides
  Udp at once (counted connect_native_refused_decided_udp), so a joiner
  never waits out the native fallback because the acceptor had no room.
  Without UDP a Udp decision cannot be dialled, so the node reads its native
  plan BEFORE should_accept (RelayState::plan_acceptance; should_accept
  reserves a connection slot) and a refusal (Full or SourceFull, this
  node's own state; NoAddress cannot occur there, since a node plans only
  once the joiner's address is known, and is declined too) makes it decline
  the joiner as a node that cannot accept does (#6615,
  connect_native_setup_declined): a near-terminus relay only forwards, a
  terminus routes uphill, and with no uphill hop, budget or TTL left the
  joiner is rejected and retries later. A declined private joiner is
  rejected as out of scope (no other hop may take it); the decline, not
  the #6378 scope line, records it. An admitted plan that should_accept
  then refuses is dropped, releasing its slot. A gateway answering its own
  direct joiner holds a transport to it, so that pair is Held: no setup is
  admitted and the joiner is never declined there. Only an acceptor that
  runs this rule declines; an older acceptor still decides Udp for a
  refused setup, which a node without UDP cannot dial. A refused pair is
  in neither arm, and a control pair at an acceptor with no room
  (acceptor_setup_room) leaves the control arm too. The admission is a
  SetupTicket carried in the AcceptOutcome into
  dispatch_expect_connection_from and dropped at the acceptor's native
  dial deadline (NATIVE_CONNECT_WITHIN after the dispatch,
  which ends every window the setup can run in, however late it starts), not
  at the dial's answer, which can come before the setup ends (a UDP
  connection beside it or from the joiner, a transient-budget refusal) or
  never (a native request queued behind a stalled UDP dial); an accept never
  dispatched or a failed dispatch drops it and releases it. The source is the
  address
  the CONNECT carries, which the joiner or a relay on its path chooses, so
  the per-source cap bounds honest crowding (one host, one CGNAT line), not
  a sender that forges addresses; what holds either way is the node cap,
  and, while UDP exists, that a refused pair dials UDP at once. A control
  pair dropped for lack of room is counted
  (connect_native_admission_control_dropped), so step 1 sees how much of
  the control arm load removed, beside the treated
  refusals (connect_native_admission_refused). Residuals: the cap bounds
  distinct pending addresses, not decisions; the node's own native dials as
  joiner take setup slots uncapped; loopback is counted per port only in
  test builds. Without UDP: connect_native_admission_refused also counts
  refusals for joiners the node would have refused anyway (the plan is
  read before should_accept), and so does a joiner should_accept would
  have refused for being blocked, which is then counted as a decline and
  not logged as blocked; a declined joiner lands on an uphill acceptor,
  farther from its target, and a SourceFull source's joiners spread over
  up to DEFAULT_UPHILL_BUDGET uphill hops, as a should_accept capacity
  refusal already does; a joiner rejected at or above min_connections
  takes the escalating location backoff (30 s to 600 s), so a cap full
  for seconds can hold a region off for minutes; and a node whose pending
  setups are held full turns joiners away rather than taking them over
  UDP, whoever holds them (the setups are keyed by the address the CONNECT
  carries), so the node cap then limits how many joiners it takes, not
  only how they connect. Review these before UDP is removed (D-9).
Existing transport: a native dial does not drop a connection the node
  already has to that peer; the joiner may have connected another way since
  the acceptor decided.
Simulation: every node shares [::1], so the per-destination punch budget
  is one bucket for all of a node's peers, and a joiner dialling several
  acceptors at once refuses some setups (over_budget_destination) and their
  servers time out. The fallback covers them. SimNetwork::new_with_nat
  (SimNat) instead gives every node an address of its own in a ULA prefix
  (fd00:<network tag>:<node + 1>::1; the node number is in the third
  segment, the last one Location::from_address reads) and puts the regular
  nodes behind NATs (transport::nat_model: endpoint-independent mapping,
  full, address-restricted or port-restricted filtering, bindings refreshed
  by outbound datagrams, 30 s lifetime; or Symmetric, a fresh external
  port per destination admitting only that destination, the node's own
  address closed). The sender's NAT opens its binding (and, if symmetric,
  rewrites the source) at send; the receiver's decides at DELIVERY
  (in_memory_socket deliver_packet_to_network), so a punch crossing one the
  receiver sends is admitted. A native setup with a symmetric peer never
  connects, whatever the other side's class: the setup admits only the
  peer's known address, and a symmetric peer's port toward anyone else is
  not it (test_quic_native_symmetric_nat_pairs_fail_and_nodes_still_join). The 6.2 matrix
  (quic/native/setup/matrix_tests.rs) runs connect_native/accept_native
  behind NATs over classes, late side and skew, punch loss and round trip;
  every cell of that original matrix establishes. The gate rows added
  beside it (gates 14, 15, 17) follow. With 10% loss on Initial and Handshake packets too
  (gate 15) one attempt established 72-91% at 800 ms (a lost late Handshake
  packet leaves the next probe past the window), so the client makes
  OVERLAPPING ATTEMPTS: a second dial (new connection, charged
  CLIENT_BYTES_PER_DIAL again) OVERLAP_BEFORE_END (5 s) before its window's
  end, at least OVERLAP_MIN_DELAY after the first; neither is cancelled, and
  each attempt is the dial plus its Hello exchange, so a first attempt
  established on the client but not on the server does not end the race.
  A first attempt that ERRORS before the overlap point ends the setup with
  that error and starts no second (a hard error is a refusal; loss shows as a
  timeout, which the overlap covers).
  The server takes up to MAX_IN_FLIGHT (2) attempts per waiter and runs
  their handshakes at once. Gate 15 then 96-100% per cell (100 seeds), and
  90-100% once the hybrid X25519MLKEM768 ClientHello made each first flight
  two datagrams (#6566; floor lowered to 0.90 and the jitter-edge floor to
  0.15 by Ian's decision, 2026-12-03). Cost:
  a client setup can spend two charges, so about two overlapped setups per
  destination per minute fit PUNCH_BUDGET_BYTES instead of four
  (PUNCH_BUDGET_BYTES is derived as four dials, so this holds when
  INITIALS_PER_DIAL changes, as it did from 12 to 14 for the hybrid
  ClientHello). Jitter at
  the window edges (gate 17) still fails mostly one-sided (PR-4, option b;
  the hybrid cost there is tracked in #6577).
  Gate 17's binding-expiry half is NOT demonstrated: at a 5 s lifetime no
  binding expires inside a setup (measured), and a lifetime short enough to
  expire one (200 ms) is under the round trip, so it fails every setup
  whatever the setup does and says nothing about it; those rows were dropped.
Determinism: a plain tokio::select! draws its arm order from tokio's RNG,
  which the seed does not set. bounded_send's loop (every QUIC path, upgrade
  ones included: a send and its deadline ready together now resolve as the
  send) and the native setup's four selects (connect_native, race_attempts,
  and accept_native's accept loop and accept/deadline select) are `biased`
  with a documented order, so one seed runs the
  same twice (test_quic_native_connect_is_deterministic). Not
  deterministic_select!: it draws from GlobalRng, which shifts the seed's
  stream for every QUIC test after it.
```

#### QUIC framing and path (`quic/framing.rs`, `quic/path.rs`, #5940 step e3)

The upgrade driver builds a `QuicPath` and sends control frames on it. Data goes on
it by "QUIC send route" below.

```
One message per QUIC uni stream: an 18-byte header, then metadata, then
payload, then the stream's end.
  version u8 (1) | kind u8 (0 Short, 1 Stream, 2 Control) |
  stream_id u32 BE | total_len u64 BE (payload) | metadata_len u32 BE
FrameHeader::decode refuses, never panics: unknown version or kind;
  total_len 0 or > MAX_STREAM_TOTAL_BYTES (check_declared_stream_length)
  for Short and Stream; Control 0 or > MAX_CONTROL_BYTES (4 KiB);
  metadata_len > MAX_METADATA_BYTES (1120, what UDP embeds in fragment
  #1, the shared embeds_metadata predicate; the sender leaves larger
  metadata out of the frame, and the caller sends the announcing message
  separately as a short message, as on UDP; empty metadata arrives as
  None, deliberately); metadata or a nonzero
  stream_id on Short or Control; a Stream id that is not caller-named;
  fewer than 18 bytes. The sender builds headers through the same
  checks. New header fields need a new version; a new kind (StreamZstd,
  kind 3, total_len > 8) is refused with UnknownKind by older peers and
  must be version-gated (WIRE_ZSTD_MIN_VERSION).
Sending (QuicPath::send_short_bounded / send_stream_bounded /
  send_stream_chunks_bounded / send_control_bounded; the forms without a
  deadline are #[cfg(test)]): returns when the peer's QUIC stack acked every byte, or
  Stopped(code). A message that fits in the flow window can be acked
  before the receiver reads its header, so a refusal may read as success
  at the sender, as on UDP, and so may one dropped for a full channel:
  sent is NOT delivered. send_stream_chunks_bounded resets the stream if the
  source fails or delivers a different length, and takes nothing before the
  source's first chunk (no permit, no stream; a source that ends or fails first
  opens no stream). The peer's current uni-stream limit (16 on a data path,
  rising to 64, MAX_UNI_STREAMS) is the back-pressure (open_uni waits; quinn
  returns credit only after more than an eighth of the limit is freed).
  Slot reservation: send_stream_bounded / send_stream_chunks_bounded, and
  send_short_bounded for a message past one packet (fits_one_packet), each
  take one of the path's STREAMED_SEND_LIMIT semaphore permits before
  open_uni. The stream holds it until it is acknowledged, stopped or reset,
  also past a deadline that reported MaybeDelivered: Outgoing's drop hands
  the wait to a small task (at most 48 per path, each ending with the
  connection). A one-packet Short holds no permit but its send epoch, and
  waits the same way, at most ACK_WAITS_WITHOUT_PERMIT (64) per path, each
  for at most SHORT_ACK_WAIT (150 s), after which its stream is reset,
  freeing the epoch, and may count as a strike (liveness rules, below); a
  control frame's wait is bounded the same way; past
  that its epoch is released at once and counted
  (quic_data_event_ack_wait_released) and its stream is reset, so quinn
  discards the unacknowledged packet with the epoch (the reset counts toward
  SEND_ABORT_LIMIT, for its stopped-map entry), and a peer withholding some
  acknowledgements cannot make the path hold a task or data per Short. A streamed send past the limit waits for a permit without
  opening a stream, and that wait races connection.closed(), because the
  semaphore never closes. One-packet shorts and control sends take no
  permit. The limit divides as STREAMED_SEND_LIMIT 48 + UNANNOUNCED_CREDIT_SLACK 8 +
  RESERVED_UNI_STREAMS 8 = MAX_UNI_STREAMS 64 (quinn leaves up to
  MAX_UNI_STREAMS / 8 freed slots with no MAX_STREAMS frame written). The
  reserve holds on a steady path: every streamed send still holds its permit
  or its stream was freed at the receiver, no MAX_STREAMS frame is lost,
  queued or in flight, and short and
  control messages hold no more than the reserve (pinned by
  a_short_still_sends_while_streamed_messages_are_blocked).
  Constraints on a path that carries data (none arises in shadow, which sends only
  control frames):
  → A permit can return before the slot does: on a reset or a stop from the
    peer (about one round trip), and on an ack, which is about receipt and can
    come before the receiver has read the stream to its end. That is short
    while the consumer keeps up. With a full channel the readers wait for room,
    up to the age limit, each holding a slot, so a slow consumer can use up the
    reserve: one-packet messages then fail to open and go another way. Accepted;
    quic_open_uni_waited measures it.
  → Credit the sender does not know about can exceed 8 while a MAX_STREAMS
    frame is lost, queued or in flight: quinn counts credit as announced
    when it writes the frame (sent_max_remote), so 9 freed slots on their way
    plus 8 freed since are 17 the sender cannot use, with nothing lost.
  → One-packet shorts are uncapped, so many at once can use up the reserve.
    Each holds a slot for about one round trip, and SendDeadlines::short
    gives one second to open.
  → A slot is not send capacity: a control frame with a slot still waits on
    the connection's shared flow control and send window (quinn-proto
    write_limit).
  → The division uses this node's MAX_UNI_STREAMS, not the limit the peer
    advertised (freenet-quinn 0.11.13 does not expose it). A data path's peer starts
    at DATA_START_UNI_STREAMS (16) and raises toward 64 only once its streams
    are all busy, so the sender keeps its 48 permits: capping it below the
    peer's limit would stop the raise. Until the peer has raised, the reserve
    does not hold: a send past the peer's limit, streamed, one-packet or
    control, waits in open_uni until its open deadline (2 s streamed, 1 s a
    one-packet Short) and ends NotOpened(NoCredit); on an upgraded path it goes
    on UDP, on a native path (no UDP session) it is sent again on the same path
    up to NOT_OPENED_RETRIES (2) times and dropped after that
    (QuicPath::retry_not_opened, only while the path still takes data; the
    short worker, send_large_short_with, send_stream_with and pipe_stream_with
    retry, with pipe_stream_with creating a fresh WatchedSource over
    inbound_handle.chunks() on each attempt so chunk #1 is not lost), so a
    short waits up to 3 s and a stream, large short, or pipe up to 6 s. It
    never ends MaybeDelivered, since nothing was written. Each attempt is counted
    quic_data_event_stream_limit_full when its open deadline ends the wait
    (a send cancelled earlier, by a teardown or shutdown, is not counted;
    pinned by sends_past_a_fresh_peers_stream_limit_end_not_opened), so a send
    retried twice and dropped counts 3; each retry counts not_opened_retried
    and a retried send that goes through counts not_opened_retry_sent. A wait
    on this side's own resources (stream permit, control-frame turn, pipe first
    chunk) ends NotOpened(TimedOut) and is not retried. Control
    frames are sent only during setup, but a client's ReadyAck goes out in
    the step that enables its data, so it would race its own data for the
    peer's slots: the driver reserves the frame's stream before the send
    runs (QuicPath::control_first), and no data send opens a stream until
    the control frame has one or its send ended (pinned by
    a_reserved_control_frame_opens_ahead_of_data_at_a_full_limit).
  → A native path already has no UDP to go to, so it retries (above) instead.
    Once the UDP transport is removed, an upgraded path would too, or wait
    longer for a slot, bounded by its send deadline. Not built for upgraded
    paths; the stream_limit_full and not_opened_retry_sent counts are what size
    that wait.
  → Each bounded send arms TimeSource::sleep_cancelable, which VirtualTime
    removes (wakeup and waker) when the future is dropped; plain sleep
    keeps its wakeup until the deadline (VirtualSleep has no drop
    deregistration, and advance_to_next_wakeup relies on that). The trait
    default is sleep; PathClock forwards it.
  → Failed(TimedOut) is a reset and counts toward SEND_ABORT_LIMIT, so
    repeated timeouts close the path. NotOpened opened nothing, so it does not
    count.
  → A NOT_ACCEPTING_DATA stop means the sender's gating is wrong: log it and
    send the message on UDP, do not retry on this path (a native path, with no
    UDP, closes instead). A sender cannot rely on seeing it (see the stop
    code).
  Sends have no deadline of their own: open_uni, a flow-blocked write
  and the final wait for acks can wait as long as the connection lives
  against a peer that does not cooperate. Every node send MUST go through
  a QuicPath::send_*_bounded method (short, control, stream, stream_chunks;
  path/bounded.rs), under SendDeadlines: open (from the start of the send to
  the stream being open, permit included), gap (between two writes or chunks
  while the stream is open, and not during the ack wait, which includes a send
  window of backlog) and total. SendDeadlines::short(len) is 1 s and 5 s, or
  a stream's for a message past one packet; ::stream(len) is 2 s, 5 s
  (STREAM_INACTIVITY_TIMEOUT) and STREAM_AGE_LIMIT (2 h, below), with an
  ack wait of inbound_stream_age_limit(len) after the end is sent, and a
  node sends with QuicPath::stream_deadlines (the gap from the path); a plain
  Duration is one deadline for all of it. A send from a source waits for the
  first chunk for `SendDeadlines::first_chunk_gap` (falling back to
  `source_gap` / `gap`), counted in total, and open runs from when it arrives.
  The gap is judged on CONNECTION progress (bounded::ConnectionWatch): a node
  send runs out of gap only once its own gap has passed AND nothing on the
  connection was newly acknowledged (recycle::AckProgress) for
  STALL_PROGRESS_WINDOW (10 s), the stall count's rule. An egress cap hold of
  this connection's transmit (recycle::cap_held, its own record) also counts,
  but only within route::hold_credit of the connection's last acknowledgement:
  the window, or socket::cap_transmit_wait (the longest one transmit can wait
  at the cap, the derivation cap_hold_validity also uses) if longer. That is
  10 s at 1 MB/s, about 13.3 s at 100 kB/s, about 19.8 s at 64 KiB/s, about
  124 s at 10 kB/s and about 6.8 h at 50 B/s. The last acknowledgement is the
  path's record (QuicPath::last_acked), kept by the stall count at settles and
  by every send's watch at its wakes, so a new send whose first transmits wait
  past its gap in a deep cap queue on a live path is credited. The record
  holds the count with the time (bounded::AckRecord), so a count it has not
  seen (an acknowledgement after the last settle or wake) is dated at the new
  send's start rather than missed. A connection
  nothing has acknowledged for the credit gets nothing from holds: a dark
  connection's own probes wait for a saturated cap too, and counted without
  that limit they kept a dark send going for 32 s. For the
  credit after its last ack a dark path's own held probes do still count (on
  main they counted for as long as they were held). Under random loss that reaches Cubic (plain Cubic before
  the loss gate, or a loss the gate passes: a queue, jitter, a loss share at
  or above 0.25) a send window (384 KiB when this was measured; set per path
  from the buffer budget since) drains at Cubic's window per round trip, so
  writes wait past 5 s while acks still arrive; failing them reset streams the
  peer was receiving (E5B9-LAB, plain Cubic, 8 MiB at 5% loss and 200 ms
  failed). The connection is read at the timer's wakes, so a send that stops
  moving ends at its own gap or within 2 x STALL_PROGRESS_WINDOW of the last
  move, never past total. It gives nothing until a wake during the send has
  seen a move, so a path dark before the send fails it at 5 s with no cap
  holding its transmits; where the cap holds them, at most at the record's
  last acknowledgement plus hold_credit plus one window (after an idle
  spell, a capped path that went dark gets one such credit from its first
  new send, whose start dates the keepalive acknowledgements from before it
  went dark); a path that
  goes dark mid-send fails it at 12 to 22 s (its own early acknowledgements
  are a move; 22 s when one lands just after the 2 s first wake; pinned at
  12 s by
  a_path_dark_mid_send_fails_within_two_windows_and_goes_suspect). Nothing
  while the send waits for its own source (the connection is not what holds
  it; a stalled source is bounded by the send's source gap,
  SendDeadlines::source_gap, which a QUIC pipe sets from the source's
  fragment_gap_limit: 5 s for a UDP-fed source, the source path's gap for a
  QUIC-fed one, below. Two SeqCst flag handshakes wake the loop to re-arm:
  when a source wait starts and drops an extended deadline (once: a timer
  already armed at the own gap is not re-armed), and when a source wait ends
  while the timer is armed at a source gap longer than the own gap; a non-empty
  chunk marks a step (`source_wait.step()`) before `waiting_on_source(false)`
  so `bounded_send` re-arms from the chunk's arrival and `SendProgress::time_left`
  offers a fresh gap to the pacer (#5643), while empty chunks do not refresh
  inactivity), and nothing
  without a CappedCubic controller.
  QUIC-fed streams (streaming::StreamHandle::new_quic, QuicSource): the
  reader sets the stream's path (its PathRtt, kept current at each stream
  admitted and each ack-watch tick, and its own idle limit) and records why
  it stopped (QuicSourceEnd: Idle, Age, Ended), which wakes every clone and
  fork. Consumers wait quic_fragment_gap between pieces:
  QUIC_GAP_RTT_MULTIPLE (24) round trips, at least 5 s, at most the reader's
  idle limit (30 s in production); 5 s before the reader set the path.
  assemble() applies it as its timer, read at each wait, and also ends at
  once on a recorded end; chunks() yields the end as an Err. A QUIC pipe
  uses the source's full `fragment_gap_limit` (`SendDeadlines::first_chunk_gap`)
  while waiting for chunk #1 before opening the outbound QUIC stream (since the
  downstream receiver is not yet running its inter-fragment gap timer), and
  clamps post-open inter-chunk waits (`SendDeadlines::source_gap`) to
  min(the source's gap, QuicPath::receiver_gap: the gap the next hop's
  receiver allows, estimated from below from this path's minimum round trip,
  since this end's srtt includes its own queueing) once, when it starts, so a
  slow upstream feeding a fast downstream still fails at about the downstream
  gap once opened and rarely pipes into a stream its receiver gave up on; the GET drain window
  also takes the gap once. A pipe whose sink is UDP (pipe_stream, and a QUIC
  pipe's fallback to UDP) keeps 5 s whatever its source, because its UDP
  receiver gives up at 5 s. End to end, a fast last hop still fails a slow
  chain at its own gap: the receiver does not learn the upstream gap. Control sends have no gap. A receiver reads every announced
  stream to its end whatever its consumer does (push_fragment does not wait);
  its one wait is announcing a stream into a full channel, bounded by the
  stream's age (inbound_stream_age_limit(len), extended while the
  connection reads at 32 KiB/s, at most STREAM_AGE_LIMIT; see the stream
  age under the liveness rules), which never ends before the sender's ack
  wait would and never after the sender's 2 h total. With keepalive PINGs (15 s apart) as its only acknowledgements, at
  most two wakes in a row (10 s apart) can each see a new one, so they alone
  extend a stopped send by at most two wakes. Argued, not tested.
  One timer per send, re-armed when it fires, as BodyReader. Messages are
  written in pieces of at most FRAGMENT_PAYLOAD_SIZE, each returning when quinn
  has buffered it, and each is a step of the gap and, for a stream, one
  StreamProgressObserver tick, so a slow upload does not read as stalled. A
  message that fits the send
  window is buffered at once, so its gap never applies and only total ends its
  wait. quinn gives a write all the free credit without yielding, and send
  fairness orders packets, not writes, so a streamed send yields before each
  piece but the first while another streamed send holds a permit
  (Outgoing::take_turns). Without it streams run one after another and one
  waits past the 5 s the receiver allows. Never yield after the last piece:
  the driver would send the data before the end is queued, and the end would
  take a datagram of its own. Pinned on one thread by
  streams_on_a_path_take_turns_with_their_fragments, for streams and for shorts
  past one packet; a multi-thread runtime is unmeasured, and more writers than
  a step of credit has fragments can lag (quinn wakes blocked writers last in,
  first out; about 14 fragments a step at the smallest window). A send returns
  Sent (every byte acked), MaybeDelivered(TimedOut | ConnectionLost) (the
  whole message was written and FIN queued, SendProgress set in
  Outgoing::finish, then the deadline passed or the connection was lost
  during the ack wait: the peer may have it, do not treat it as Failed),
  Failed(NotOpened(TimedOut | NoCredit | ConnectionLost)) (no stream ever existed, so the
  message can go another way), or Failed(TimedOut | Error) (the stream did not
  finish, or a stop from the peer, or a source that ended or failed before its
  first chunk). After MaybeDelivered or any Failed but NotOpened the receiver
  may remember the id and may have dispatched the metadata, so a resend needs a
  fresh id: under the same id it drops UDP fragments while still acking them,
  and cancels a QUIC stream.
  Dropping a send future resets its stream (Drop on Outgoing; quinn's own
  drop would FINISH it, which the receiver reads as a stream that ended
  early). A send dropped while waiting for acks after finish is not reset
  and may still be delivered, except when its own deadline ended the wait
  (a stream's ack wait or total, SendDeadlines::ack_wait), and a one-packet
  Short or control frame whose background wait reaches SHORT_ACK_WAIT:
  those are reset (liveness rules, below).
  Each locally reset stream leaves one Arc<Notify> in quinn's per-
  connection `stopped` map until the connection closes (quinn 0.11.12:
  stopped() registers it, and a local reset produces neither the Finished
  nor the Stopped event that removes it; freenet-quinn 0.11.13 also removes
  it when the stopped() future is dropped, so a reset stream whose waiter
  was cancelled leaves none, measured 0 B, and only a waiter still alive
  across the reset, such as an ack-wait task, keeps one). Bounded by the sends aborted on
  the connection: the path counts its own resets (a stop the peer sent,
  surfaced through a write or through stopped(), is not one; nor is a reset
  on a closed connection) and closes the connection past
  recycle::SEND_ABORT_LIMIT (4096) with close code SEND_ABORT_LIMIT (M6).
  The fixed charge per connection (config::QUIC_CONNECTION_CHARGE_BYTES,
  930 KiB) takes the map at that worst case, 4096 x QUIC_STOPPED_ENTRY_BYTES
  (104 B, an upper bound: 88 B with quinn 0.11.12, 0 B with
  freenet-quinn). Polling stopped() only after finish() would not
  avoid the entries: a writer blocked on connection credit must still race
  stopped() (below), so the poll stays on every wait and the common resets
  register anyway.
  Every write, and the wait for a source's next chunk, races the
  stream's stopped() future and resets on a stop:
  quinn-proto 0.11.19 does not report STOP_SENDING to a writer blocked on
  CONNECTION flow control, so without the race a stopped stream keeps the
  connection's window and blocks every other stream on it. Do not write
  to a quinn SendStream without that race.
Shadow mode (QuicPathLimits::SHADOW, accept_data = false; DEFAULT
  accepts): a Short or Stream frame is stopped with NOT_ACCEPTING_DATA
  right after its header decodes, before the budget lock and before any
  metadata or payload is read, and counted (refused_not_accepting_data,
  per path). Nothing is charged to the shared inbound budget and no budget
  refusal is recorded, so QUIC in shadow can neither take UDP's room nor
  leave UDP a sticky refusal. Control frames are read as usual.
Receiving: one task per connection reads every stream (FuturesUnordered,
  no task per stream) and only uses try_send. If that task panics it is
  counted (receive_task_panicked) and the connection is closed with
  close code DOWNGRADE (the peer falls back to UDP). Short
  and Control go to bounded channels (full: dropped and counted); Stream
  goes through the INBOUND ADAPTER (path/inbound.rs).
Unordered reads: every stream is read with read_chunk(_, false) from its
  first byte, so quinn hands over each piece as it arrives, gap or not, and
  each byte once. Until the header (and metadata, or control body) has been
  taken, pieces are staged under the staging cap (above); then a Short's body
  goes into one buffer at each piece's offset (growing to the highest offset
  received, exact at the end), and a Stream's payload into the charged buffer
  at its offset (the Rechunker stages a fragment until it is whole and holds
  the one that completes the stream until its end).
  → NEVER read a QUIC stream in order (read_chunk(_, true)) on a path: every
    bound here assumes unordered reads, and a stream must not switch from
    in-order to unordered reads.
  → NEVER keep bytes read before the header outside the staging cap: an
    unordered read returns the peer's credit for every byte read.
  → A reader never stops reading, including while it waits for channel room:
    a byte past the declared end is Overlong at once, and the end may be read
    before the stream is announced, which frees quinn's slot. A charged
    message that waits is bounded by its charge; an uncharged one-packet
    Short lowers the peer's stream limit by one while it waits
    (inbound::StreamLimit), so at most the peer's current stream limit
    wait.
  → NEVER charge or refuse a one-packet Short after its body is read: its
    sender may already read it as Sent, and a refusal then loses it.
  A gap is charged as one received range (~70 B, budget::GAP_BYTES);
  gaps are counted per stream as ranges past the first, and a connection's
  streams may hold at most R_conn (budget::gap_cap, max(256, (W + debt) / 1 KiB); 256 without a meter), past
  which the stream is stopped EVICTED and counted too_many_ranges. A stopped
  stream's gaps stay counted (inbound::ConnRanges::keep), since nothing tells
  us when the peer ends it; it gains no gaps after the stop, and at most
  MAX_UNI_STREAMS stopped streams count at once: the count takes
  the sum of the MAX_UNI_STREAMS largest frozen gap counts, not of all of
  them, so it does not grow with the connection's age; after KEPT_GAPS_GRACE
  (30 s) each counts 32 less (an honest peer ends a stopped stream well
  within it). A second trip past the cap within 30 s
  (inbound::STAGED_TRIP_WINDOW) closes the path with OVER_BUDGET
  (closed_too_many_ranges). A Stream waiting for room in the
  delivery channel reads on, its end included (its charge bounds how many
  wait); one that ends short fails Truncated at once. While it waits it
  is evicted idle if its payload stops arriving; once the payload is all
  here only the age limit applies. A byte past the
  declared end is Overlong as soon as it arrives, so an overlong stream can
  fail before it is announced. GRO stays off (QuicSocket::max_receive_segments
  is 1, pinned): with GRO a 1-byte chunk would keep a whole batch. quinn-proto
  must be 0.11.17 or later within 0.11 (pinned from Cargo.lock).
Inbound adapter: a Stream's payload goes into an ordinary StreamHandle,
  re-chunked to the UDP fragment shape (fragment i = bytes
  [(i-1)F, iF), F = FRAGMENT_PAYLOAD_SIZE), so fork / assemble / pipe /
  StreamIdentity / registry are unchanged. The handle is announced
  (InboundStreamArrival, with the metadata) before the payload.
  → Before allocating: header checks, then the path's
    InboundStreamBudget check and charge (same cost and limits as UDP;
    one lock from check to charge).
    Short messages are charged too (a token rides with the message until
    its payload is taken). Refusal: STOP_SENDING (stop_code), counted in
    the shared InboundStreamOutcome counters, path and process-wide.
  → Completion by BYTES: exactly total_len, then the stream's end. The
    fragment that completes the buffer is held until the end is seen.
    Ends early (Truncated), more bytes (Overlong), reset by the sender:
    the handle is cancelled (consumers get Cancelled) and it is counted.
  → Charge released only when all state is gone (Weak), as on UDP. The
    reader's guard owns its only clone, so the charge goes when the
    reader ends if no consumer holds one; a consumer that drops later is
    not observed, and the charge goes at the next check() that needs
    room or when a stream with the same id arrives (release_if_gone
    before the StreamIdInUse test). An id is held from admission until
    then, and is free again afterwards (completed ids are not
    remembered).
  → No chunk is kept: a chunk may share an allocation larger than itself,
    so header, metadata, short and control reads copy into one buffer that
    grows to the highest offset received (doubling, never past the declared
    length, exact at the end; a declared length is not allocated up
    front). Stream payload goes into fragments, each a fresh buffer of
    exactly its length (Rechunker::feed always copies; no fragment shares
    an allocation with a quinn chunk, so a fragment Bytes keeps nothing
    larger than itself alive). Streams
    with no charge have an age limit too: inbound::HEADER_PHASE_AGE (30 s,
    at least the idle timeout) until the header is read, then
    inbound_stream_age_limit(0) (control frames, one-packet Shorts).
  → Idle and age eviction: streaming_handle_idle_timeout and
    inbound_stream_age_limit, counted EvictedIdle / EvictedAge, checked by
    one timer per stream on the path's clock (not the timeout_check
    tick). Every QUIC chunk is new bytes, so every chunk is progress.
    While the buffer budget throttles the connection
    (budget::ConnMeter::throttled_since), a stream that made progress in
    the idle period before the throttle began has its idle timer paused
    (the slowdown is ours); its age limit still applies and is counted
    ThrottledPastAge, never EvictedIdle / EvictedAge. A pause covers a
    slowed stream, not a stopped one: a paused stream that receives no byte
    for inbound::THROTTLED_IDLE_PERIODS (4) idle periods ends anyway,
    counted ThrottledIdle (#6607; before it, a stream whose sender stopped
    was held until the throttle lapsed or the age limit came). A stream
    with no byte received is never paused, and a pause ends with the
    throttle, so an age limit reached after it lapsed is EvictedAge. A consumer in
    assemble() waits another gap while the throttle lasts
    (streaming::ThrottleProbe on QuicSourcePath), so a throttled stream
    does not fail at its consumer either; the reader still ends it if the
    peer is idle. The probe holds the connection's meter weakly: a handle
    that outlives its connection (orphan registry, an op, a pipe fork) does
    not keep the connection charged in the budget, and reads it as not
    throttled. A relay pipe (pipe_stream_on_path) does NOT wait out a
    throttle of its upstream path: it fails at its source gap as before.
    The pipe's post-open source gap is already capped at the downstream
    receiver's gap (QuicPath::receiver_gap), and the downstream node cannot see
    this node's throttle, so it would give up on the stream at that gap anyway;
    waiting longer would write into a stream nobody assembles. The throttle cannot tell why a connection was held back:
    a peer sending flat out into the window it was given marks its own
    connection throttled and pauses its other active streams' idle timers,
    so it can keep a stream open on one byte per THROTTLED_IDLE_PERIODS
    idle periods (each stream still ends at its age limit), and such holds
    are counted ThrottledPastAge or ThrottledIdle too.
    In simulation each stream's last armed timer stays in VirtualTime's
    pending wakeups until its deadline (VirtualSleep has no drop
    deregistration); the timer is replaced only when it fires.
  → Progress floor (streaming::STREAM_PROGRESS_GRACE /
    STREAM_PROGRESS_HORIZON / STREAM_PROGRESS_AGE_MULTIPLE): after a 30
    s grace from admission an incomplete stream must have received at
    least `declared * (t - grace) / (4 * 2 h)` bytes (about 5.75 KB/s
    for a maximum-size stream; a compressed QUIC stream's wire bytes are
    measured against its uncompressed length). Below it the transport
    ends the stream (UDP: the inbound-stream sweep,
    `EvictionReason::BelowRate`; QUIC: the reader timer), counted
    `EvictedBelowRate`, and consumers see
    `StreamError::BelowMinimumRate`. If this node's budget is throttling
    the QUIC connection AT the cut it is counted `ThrottledBelowRate`
    and GET does not blame the sending hop. Exempt once every byte is
    read. Under simulation the grace becomes the 24 h idle timeout, so
    the floor is off there.
  → Refused ids are NOT remembered: a stopped QUIC stream cannot deliver
    more bytes, and a new QUIC stream with that id carries the whole
    stream. A Stream id already held on the path is refused
    (StreamIdInUse). Dropping the path cancels streams in progress.
One budget per peer (QUIC memory gate M3): QuicPath::with_budget charges
  the SharedInboundBudget of the peer's UDP connection
  (PeerConnection::inbound_budget), so a peer with both paths has ONE
  allowance; with_limits gives a path its own budget and is for tests.
  QuicPath::new and with_limits are #[cfg(test)]; with_budget ignores
  limits.max_streams/max_bytes. Charges are keyed by InboundKey:
  Udp(StreamId), Quic(StreamId), QuicShort(u32). The same numeric id on
  both paths is two charges; never charge or release one path's
  stream under another path's variant. The other path's variant is tested
  only to refuse an id it holds: the stream arm refuses one held as Udp, and
  UDP admission (admit_inbound_stream_locked) one held as Quic. That refusal
  (HeldOnQuic) is counted once (inbound_stream_stream_id_on_both_paths) and
  remembered in RefusedStreams, and neither fails the id's waiter nor touches
  the QUIC stream, whose waiter it is. A legitimate resend on UDP under the
  same id never meets it: route::next_step sends a stream on UDP only when no
  QUIC stream was opened or the peer stopped it with NOT_ACCEPTING_DATA, both
  before the receiver charges anything. UDP's take_expired sees only Udp keys
  (QUIC evicts by its own timers). live_buffer_streams yields Udp and Quic keys,
  so connection drop cancels unclaimed streams of both; the same id can appear
  twice, and StreamIdentity tells them apart.
  A gone UDP charge is released ONLY by UDP code (its check and sweep,
  Releaser::Udp), so UDP's release timing is exactly main's; a UDP-only
  node releases as before. (The dedup against restarting a stream is
  completed_inbound_streams, not the held charge.) A QUIC admission
  (Releaser::Quic) releases gone QUIC charges only. UDP's check and sweep
  also release gone QUIC charges, since QUIC reads its own gone charge as
  free; otherwise one would hold UDP's room until the path next needed
  room, or for good once the path is gone. Pinned at the call sites by
  udp_and_quic_paths_share_one_inbound_allowance (read_stream and
  read_short refused on room a gone UDP charge holds),
  a_quic_guard_releases_only_its_own_charge,
  udp_admission_releases_its_own_gone_charges_for_room,
  the_udp_sweep_releases_a_gone_quic_charge and
  quic_admission_holds_one_budget_lock_from_check_to_charge (which also
  pins Releaser::Quic in both QUIC checks). The lock is parking_lot,
  never held across .await, and not reentrant (do not call the handle's
  stream_count/charged_bytes while holding lock()); it may be held while
  taking the StreamRegistry (DashMap) locks, never the reverse. UDP
  admission holds it from check to charge, so a QUIC charge cannot take
  the room between (pinned by
  udp_admission_holds_one_budget_lock_from_check_to_charge).
  Node paths are built with with_budget. What sharing costs, each accepted as
  stated:
  → If the UDP PeerConnection is replaced (reconnect or fallback), its session
    ends and closes the path, so the path never outlives its connection's
    budget handle.
  → A UDP stream refused because QUIC filled the budget is remembered as
    refused (sticky), and MAX_REMEMBERED_REFUSALS (4096) outstanding
    refusals close the UDP connection. Same as UDP's own overload, but the
    other path can now cause it. The operation retries with a fresh id.
  → A QUIC charge whose consumer never releases it blocks UDP admissions
    too: the UDP sweep does not evict QUIC streams. An incomplete stream ends
    at the path's own timers. A complete one held by a stuck consumer also
    blocks on UDP. inbound_stream_complete_charge_past_age counts those, either
    path, once per stream. It is not a refusal, an eviction or a limit being hit:
    it counts consumers slow to take what they were given.
  → A gone UDP charge holds room against QUIC until UDP's next 5 s
    timeout_check sweep (or UDP's own admission under pressure), so QUIC
    can see BUDGET_REFUSED for up to about 5 s on room that is free.
  → The shared Arc can keep UDP charges (and their room) alive after the
    PeerConnection drops, and no QUIC code releases them. Its drop ends the
    session first, so the path and the handle go with it.
  Telemetry and logs that read the budget (sample_inbound_concurrency's
  outstanding count, the refusal warning's open_streams/charged_bytes)
  are peer-wide once shared and include QUIC charges.
  With one allowance, a large UDP stream still draining can make a QUIC
  stream refuse (BUDGET_REFUSED) where two allowances admitted it; that
  is the intended semantics, retried like any transfer failure.
Path recycling (quic/recycle.rs, #5940 step M6): besides the send-reset
  limit above, the path's receive task samples the connection every
  ACK_WATCH_TICK (2 s) and closes it with PEER_NOT_ACKNOWLEDGING when, for
  ACK_WATCH_WINDOW (10 s), this side had ack-eliciting packets outstanding,
  the peer acknowledged none of them, and the peer kept sending (no two
  samples in a row without anything from it). A peer that keeps sending but
  acknowledges none of our packets is not a conforming QUIC peer (RFC 9000 13.2.1). Newly acknowledged packets
  are counted by CappedCubic, which wraps Cubic in transport_config;
  ConnectionStats has no such counter. Two samples in a row with nothing
  from the peer end the window, and so does a sample with nothing
  outstanding (in flight after the latest acknowledgements, minus losses,
  or a send since), so recovery from an outage does not close the path.
  quinn counts a transmit's frames, and its bytes in flight, when it builds
  it, before the egress cap admits it. Guard 2 is therefore inactive on a
  connection while the egress cap holds its transmits: while the cap holds
  one of this connection's (or held one since the previous sample;
  socket::CapHolds, one record per connection since #6128, handed to the
  poller quinn creates inside connect_with / accept_with by
  socket::with_poller_holds, which relies on freenet-quinn 0.11.13 building that
  poller synchronously on the calling thread; a poller built elsewhere is
  counted per endpoint, CapHolds::fallback_pollers, and the path tests
  assert 0) no window runs on that path (pinned per connection by
  a_held_connection_does_not_pause_another_connections_ack_watch). Never node-wide:
  on a node whose cap binds, some connection is nearly always held, and a
  node-wide record kept every path's guard 2, stall count and send gap from
  firing. Do not narrow this to the sends counted since the hold:
  a held transmit is also in quinn's bytes in flight. A hold whose poller
  is not polled again within socket::cap_hold_validity of the cap's rate
  (a poller left by an ended connection) stops counting.
  Liveness rules (#5940 PR 4, recycle::AckWatch, all closing with
  PEER_NOT_ACKNOWLEDGING; why is in recycle::Stall and the log):
  → Not acknowledging (above): the peer keeps sending and acknowledges
    none of ours for ACK_WATCH_WINDOW (10 s).
  → Dark: this side's packets outstanding at every sample for the window,
    from a send, nothing acknowledged and nothing heard from the peer, AND
    two rounds of sends made after the window gone unanswered: the first
    send made a window after the spell began, then a send seen at a later
    sample (quinn's next backed-off probe), the second for its grace (3 x
    the round trip from before the spell, at least one 2 s tick, at most
    DARK_GRACE_MAX 10 s, so an inflated round trip cannot postpone it).
    After an outage quinn sends again only at its next backed-off probe,
    and an ack-only peer (keepalive 15 s) sends nothing until then, so
    darkness for the window alone would close paths after 5-7 s outages
    at high round trips; with the post-window rounds every outage shorter
    than the window is survived whatever the backoff, and so is one lost
    probe round (a probe pair or its acknowledgement: at 15% loss a round
    is lost 5-17% of the time). Worst close latency for a path that stays
    dark (recycle::dark_close_bound): about 67 s at 50 ms, 69 s at 300 ms, 74 s
    at 800 ms; measured 35.9 s, 41.6 s and 53.1 s
    (the_dark_rule_waits_out_the_probe_backoff_of_an_ack_only_peer, which
    also keeps 6.5 s, 13 s and 30 s outages at 800 ms open; the 30 s one
    swallows the first post-window round, and with one round outages of
    26-40 s closed there). New sends leave a dark path far
    sooner: a send that times out with nothing acknowledged for 10 s makes
    the path suspect (route::StallCount), and new data then goes on UDP at
    once, about 10-15 s after the silence began
    (a_dark_path_takes_no_new_data_and_the_watch_does_not_close_it). So a
    dead path costs new traffic seconds; the close only frees the path.
    Closes only a path that carries data (QuicPath::enable_data) and has no
    UDP session (a native path); every other path only counts its dark
    episodes (quic_dark_episode_*, above). On a data path with a UDP session
    (recycle::DARK_CLOSES_WITH_UDP false, since 0.2.159) it counts the close
    it would make (quic_stall_would_close_dark, once per episode) and quinn's
    idle timeout (120 s, recycle::UDP_PATH_DARK_END_MAX) ends a path that
    stays dark, as fallback `idle`. The stalled-sends close (route::StallCount)
    leaves such a path alone only once the dark rule would itself have closed
    it (the watch publishes that, WatchShared::dark); a stall before that, or
    one with the peer still heard, closes as before, so a busy path can still
    close about 15-25 s into an outage, as on 0.2.158. The stream-credit rule
    is not gated: in an outage where streams were cancelled while sends wait
    for stream credit it can still close at about 60 s, as
    stream_credit_withheld. Why: on 0.2.158's shadow paths about a
    quarter of the dark episodes lasting past the rule's close (30-75 s)
    recovered within 120 s, and the close dropped the one-packet Shorts still
    waiting for their acknowledgement (MaybeDelivered is never resent), which
    a path that recovers delivers
    (a_data_path_with_udp_survives_outages_past_the_dark_close,
    a_data_path_with_udp_that_stays_dark_ends_at_the_idle_timeout).
    A sample more than two ticks after the previous one counts as one tick
    for every rule of the watch (its own clock skips the rest), so a stall
    of this side's runtime or a suspended host, which stops quinn's driver
    too, does not read as darkness, starvation or withheld credit. A peer
    cannot make this side's runtime late, so it gains nothing from that.
  → Credit-starved (recycle::CreditWatch): sends waited on the peer's
    flow-control credit (a send still writing, quinn sent DATA_BLOCKED or
    STREAM_DATA_BLOCKED with no STREAM frame since, no egress cap hold),
    counted only on affirmative evidence: an interval whose ack batches
    were all application-limited counts toward CREDIT_LIMITED_MIN (two
    2 s intervals); an interval with nothing outstanding at either end
    ("settled": nothing in flight after the latest batch, and no send since
    it, which no batch counts yet; everything acknowledged, only credit is
    awaited) counts
    only once such intervals fill the whole window, as the dark rule's
    outage must. An interval with packets outstanding and no
    acknowledgement counts nothing (silence is the dark rule's). Closed
    when the peer acknowledged under its floor over the counted time:
    credit_floor_rate = min(32 KiB/s, 64 KiB / round trip), the round trip
    capped at CREDIT_FLOOR_RTT_MAX (4 s), so the floor is at least
    16 KiB/s and a peer cannot lower it at will by acknowledging late. An
    honest receiver never lowers its window below 64 KiB and reads every
    byte as it arrives, so it returns at least that per round trip. What
    bounds a peer that acknowledges slowly on purpose is the stream age on
    its streams (below) and the ack wait on ours. A path held back by its
    congestion window, a shared uplink or the egress cap never counts
    (a_congestion_limited_path_under_the_floor_rate_is_never_closed,
    a_send_held_by_the_egress_cap_for_part_of_the_window_is_not_starved).
    quinn's blocked-frame behaviour this relies on is pinned on a real
    connection (quinn_reports_a_write_blocked_by_the_peers_credit_and_only_that,
    quinn_reports_application_limited_batches_as_the_credit_rule_needs).
  → Stream credit withheld (recycle::StreamCreditWatch): judged by
    credit granted, not frames (quinn 0.11.19 never sends STREAMS_BLOCKED,
    and a MAX_STREAMS may repeat an old limit). A grant is a stream of this
    side opening. A withheld spell starts at a sample where a send waits in
    open_uni for stream credit with nothing opened since the previous
    sample, survives samples with no waiter for up to STREAM_CREDIT_DEMAND
    (20 s: a send waits at most its 2 s open deadline, then goes on UDP),
    and ends at a grant or past that. Closed when the spell has lasted
    STREAM_CREDIT_WINDOW (60 s) and enough of this side's streams ENDED
    during it, in any way (wholly acknowledged, stopped by the peer, reset
    by this side: recycle::LiveStream): STREAM_CREDIT_FREED (9), or every
    stream live when it began if fewer (quinn grants once more than an
    eighth of its limit, at most 64, is freed; at the spell's start every
    slot is taken by this side's live streams). A stream that ended long
    before is not live, so a peer cannot pin the threshold by stopping one
    stream. A stream this side reset counts as ended though the reset may
    never reach the peer (during an outage nothing does), so "ended" is
    not always a slot the peer has freed. Corner, recorded: in-flight
    streams reset by cancellation during an outage, before any send
    timeout counts (so the path never goes suspect), with sends still
    waiting to keep the spell alive, close the path as
    StreamCreditWithheld at about 60 s: on a native path before the dark
    rule's 67-74 s (the path should close, under the wrong label); on a
    path with a UDP session, which the dark rule does not close
    (DARK_CLOSES_WITH_UDP), where only quinn's idle timeout would have
    ended it (residual, not gated). Residual, recorded: with
    streamed sends more than 20 s apart the spell ends between them
    (STREAM_CREDIT_DEMAND), so a withholding peer is never closed; each
    such send waits its 2 s open deadline and goes on UDP. 60 s, not 10 s: an honest
    receiver lowers its limit by one per one-packet Short waiting for its
    consumer, and a consumer stalled a minute is not worth keeping the path
    for (a_consumer_that_stalls_45_s_does_not_close_the_path engages the
    rule and drains in time). Residual, accepted: a peer that grants one
    stream just before each 60 s mark keeps the path open while starving
    it; each starved send waits its 2 s open deadline and then goes on UDP,
    so it costs latency, not data. Mixed versions: releases before this
    one (v0.2.154-156) ship with the data share at 0, but quic-data-percent
    can force data on by hand, and those releases' receivers hold a
    stream's slot while waiting for their consumer; against such a node a
    consumer stalled 60 s closes the path and that connection falls back
    to UDP, the same outcome as a current receiver whose consumer stalls
    with one-packet Shorts waiting.
  → A send timeout before its stream opened (a wait for its source, for a
    permit or for the peer's stream credit) is back-pressure and does not
    count toward the stall close (route::timed_out); withheld stream
    credit is the rule above's.
  → Ack wait (SendDeadlines::ack_wait): once a stream's end is sent, its
    acknowledgement is awaited for at most its first age
    (inbound_stream_age_limit(len): its length at 32 KiB/s, at least
    5 min), or, on a node's sends (QuicPath::stream_deadlines), the longer
    of that, the stream's length at the credit floor at the path's round
    trip (credit_floor_rate, at least 16 KiB/s), and the time the rest of
    the stream may take, read when the end is sent: at most its length
    (and MAX_WINDOW_BYTES) is left, going round-robin at a share of one in
    the streamed sends in flight, so the sends in flight (their permits)
    times that, at the floor (QuicPath::backlog_wait); and at most the 2 h
    total. Multi-packet Shorts (SendDeadlines::short) hold a permit and
    take the same backlog term. With many large sends in flight a wait
    can run to the 2 h total, so the expiry rule below can take up to
    that long to fire there. When
    a stream send's deadline runs out after its end was sent (the ack wait,
    or the total), the send ends MaybeDelivered(TimedOut) and the stream is
    reset, counted as an abort toward SEND_ABORT_LIMIT, freeing its permit
    and send epoch. A one-packet Short has no ack wait: its send reports
    MaybeDelivered at its 5 s total and its acknowledgement is waited for
    in the background, holding its send epoch, for at most SHORT_ACK_WAIT
    (150 s), then its stream is reset, freeing the epoch; a control frame
    is waited for the same way. A send with a permit cancelled before its
    own deadline (no caller does this today) waits on in the background
    for at most the rest of its ack wait, then is reset and judged as one
    that ran out.
  → Ack waits expired (#6205, recycle::AckWatch, Stall::AckWaitsExpired):
    closes a path with no UDP session (a native one) with
    PEER_NOT_ACKNOWLEDGING; on a path with a UDP session it only observes
    (recycle::ACK_WAITS_EXPIRED_CLOSES_WITH_UDP is false): strikes and
    would-closes are counted and the path is not closed, so the field
    counts calibrate the rule before UDP removal without this node's own
    closes in them (the same split as the dark rule). #6205 stays open as
    the gate before UDP removal for the late-acknowledgement residual
    (below). A reset at an expired wait (above) is a STRIKE when there is evidence
    the end went out and the peer is alive (path::StrikeCheck): ack batches
    came after the end was sent and the latest came while quinn was
    application-limited (quinn-proto app_limited = nothing built and not
    held back by the congestion window or pacing), whatever the rate, so a
    peer that withholds only stream ends on a quiet connection is struck;
    or the connection acknowledged at least the credit floor at its round
    trip over the wait, less the time the egress cap held this
    connection's transmits (this node's own throttling; CapHolds::held_time,
    summed from each hold's start to its release on the cap's clock). While
    the cap holds a transmit now neither evidence counts. Neither counts
    either when the expiry's timer woke more than LATE_WAKE_SLACK (2 s)
    past its deadline: this node's runtime stalled or its host slept, and
    acknowledgements already in the socket may not have been read
    (an_expiry_whose_timer_woke_late_is_not_a_strike). Nor when the path
    was dark for at least the watch's window (10 s) at any sample since the
    end was sent (AckWatch::publishing_long_dark, WatchShared::long_dark_at):
    through an outage that ends, a send can outlast its wait with an honest
    peer, because quinn resends only at its next backed-off probe; the
    common case is a one-packet Short's 150 s bound on a path with a UDP
    session, which the dark rule leaves to the idle timeout since #6239.
    Short strikes per data path-hour rose about 4x from 0.2.158 to 0.2.159
    (1.27 to 4.98 per 1000), consistent with that. A peer that withholds
    acknowledgements while it keeps sending is heard at every sample, so the
    exclusion never covers it. A genuinely
    slow path (every batch congestion-limited, under the floor) is not
    struck (the_strike_check_needs_evidence_that_the_end_went_out,
    ack_wait_expiries_on_a_congestion_limited_slow_path_are_not_strikes,
    ack_wait_expiries_under_this_nodes_egress_cap_are_not_strikes). Strikes are counted in
    quic_ack_wait_expired_<stream|short|control>, and each time
    ACK_WAIT_EXPIRY_LIMIT (3) of them come within ACK_WAIT_EXPIRY_WINDOW
    (30 min) is counted in quic_stall_would_close_ack_waits_expired, and
    the window starts afresh. Acknowledgements never reset the count: an
    honest peer's QUIC stack acknowledges a packet on arrival (quinn-proto
    on_packet_authenticated), whatever its app reads, so a send's end is
    acknowledged within a few round trips of being sent. A peer that
    acknowledges every packet except stream ends (its connection-level
    acknowledgements are high), acknowledged multi-packet Shorts between
    included, or one end in three, would be closed at about its third ack
    wait, not after SEND_ABORT_LIMIT (4096) resets
    (ack_wait_expiries_count_a_would_close_whatever_else_is_acknowledged,
    whose native cases close at the third strike). Flow
    control cannot hold bytes back after the end is sent (every byte
    written before it was within the peer's credit; a peer whose app stops
    reading blocks the write before the end, which the gap and credit
    rules handle). One narrow honest strike remains: on a slow,
    congestion-limited path whose backlog drains within about a round
    trip of the expiry, the batch acknowledging the bytes before the end
    can be application-limited while the end's own acknowledgement is
    still on its way. Streams started after an end slow its drain, so the
    ack wait reads its backlog again once, when it first runs out
    (bounded::LaterBacklog, QuicPath::backlog_wait, path::later_backlog):
    the bytes ahead of the stream's last byte under quinn's round-robin
    (the rest from each send in flight at the end, this one included, plus
    each send started since at its own bytes but at most the rest, from
    QuicPath::stream_opens, read before the permits in use so a concurrent
    open is counted twice rather than missed), at the floor; nothing once
    the peer has wholly acknowledged that many bytes of data streams
    opened after the end (StreamOpens::acked_after: stream-only progress,
    not control frames or quinn's own packets, and not a stream already
    open at the end, which may have had most of its bytes acknowledged
    before it; the last
    byte went out with them, so a busy path that acknowledges quickly is
    judged at its first wait). If that moves the deadline past now, the
    wait goes on, within its total, and is then judged
    (streams_started_after_an_end_extend_its_ack_wait: before this, a 1 MiB
    stream followed by fifteen more on a 40 KiB/s link expired;
    an_ack_wait_reads_its_backlog_again_once,
    the_later_backlog_counts_bytes_ahead_until_they_are_acknowledged). Lateness is
    measured against the deadline only: a stall that ended within the
    slack of the deadline still has its stale evidence judged. Merely slow
    paths do not expire
    (a_path_at_the_floor_rate_and_a_4_s_round_trip_sees_no_expiry,
    concurrent_large_streams_on_a_slow_path_see_no_expiry); a stream too
    long for its receiver's first age at the floor is evicted by the
    receiver first, as on UDP (#6209). Older receivers (before #6173) hold
    a stream's slot while waiting for their consumer, which delays the
    peer's credit, not its acknowledgements. A one-packet Short's end is
    in its one packet, acknowledged on arrival in every version, so its
    150 s bound does not fire on an honest peer: through an outage up to
    quinn's idle timeout (UDP_PATH_DARK_END_MAX, 120 s, the longest a path
    with a UDP session stays dark) plus a keepalive (15 s), it is
    acknowledged with 15 s to spare (asserted at compile time; one_packet_shorts_through_a_tolerated_outage_do_not_expire covers
    virtual time, which has no keepalive). A peer that keeps this node
    congestion-limited at every acknowledgement, by pulling data and
    acknowledging it under the floor, looks like a slow path and is not
    struck; it pays by sustaining a transfer.
    Residual, open (#6205, a gate before UDP removal): a peer that
    acknowledges each stream's end (or stops it) just before its ack wait
    runs out holds the 48 permits (each for at least 5 min) and the 64
    one-packet Short epochs (about 150 s each) indefinitely, with no
    expiry and no abort; every further streamed send waits its 2 s open
    deadline and goes on UDP, or, on a native path, is sent again on the
    same path (route::NOT_OPENED_RETRIES times) and then dropped. The ack
    wait cannot judge it (its threshold is the backlog-sized wait, hours on
    a busy slow path), so a separate check judges SOME such ends by the
    connection's progress (path::LateEndCheck, late_end_verdict): once
    the peer has wholly acknowledged data streams opened after the end
    totalling the bytes ahead of the
    end's last byte under quinn's round-robin (path::bytes_ahead) plus the
    congestion window when the end was sent (at least 64 KiB), the last
    packet has been sent, and an honest stack acknowledges it within
    late_end_grace (seven probe timeouts of at most 5 round trips and 25 ms
    each, at least 2 s), and then, the connection having acknowledged more
    data streams since (the peer is alive), for a second grace in which it
    must still be acknowledging (growth seen within the last half grace, at
    least 4 s; growth coming back after a longer stall restarts the second
    grace). An outage acknowledges nothing, so one that has outlasted that
    is not counted. An end still unacknowledged then is a LATE END: counted
    in
    quic_late_end_<stream|short|control> (the stream is not reset), and
    three EPISODES within 30 min (late ends within 60 s of the last counted
    one are one episode, recycle::LATE_END_EPISODE_GAP) count a would-close
    (quic_stall_would_close_late_ends) on every path. The rule closes a
    native path (no UDP session) under late_ends only once
    recycle::LATE_ENDS_CLOSE_NATIVE is set; it is NOT set yet (it ships dark
    until the phase D-3 flag day), and recycle::LATE_ENDS_CLOSES_WITH_UDP is
    false (a path with a UDP session is never closed by it). The field had no late end when this closed (no positive
    for the rule), so its detection rests on the scripted-record tests and
    its false-positive bound on the honest-path tests below. Not judged while the egress cap holds a transmit or after a late
    wake (the proof restarts), nor once the path was dark for the watch's
    window since the end. Honest paths see none
    (concurrent_large_streams_on_a_slow_path_see_no_expiry,
    a_slow_lossy_path_stays_within_its_consumer_gap and the other no-expiry
    tests assert it); the check itself is tested with a scripted
    acknowledgement count (the_late_end_check_polls_until_the_end_is_late),
    since the test harness's peer acknowledges every packet, and the calls
    that run it are pinned (the_late_end_watch_runs_wherever_an_end_waits).
    NOT covered: a path whose later streams are acknowledged at gaps longer
    than the recency window is judged only after one restart of the
    liveness baseline (sparse acknowledgements). An end is judged only once the later data streams
    acknowledged outnumber the bytes ahead of it. With all 48 permits held
    by withheld ends no new permit stream starts, so only one-packet Shorts
    advance that, and a peer that acknowledges Shorts promptly and holds
    large-stream ends until just before their ack wait runs out is caught
    by neither this check nor the ack-wait rule (every further streamed send
    on a native path is retried and then dropped).
    Residual: a peer that goes fully silent for at least the watch's window
    (10 s) after each end excuses that end from both the expiry strike and
    the late-end check, and on a path with a UDP session no dark close
    follows; it stops all of its own traffic for each spell.
    Closes by the watch are counted by why in quic_stall_close_<label>.
  → No false close at 800 ms round trip and 15% loss with the loss gate on
    (a_slow_lossy_path_stays_within_its_consumer_gap: the send ends Sent on
    a node's deadlines and no watch fires), nor at 25% loss with consumers
    that keep up (a_lossy_path_is_not_closed), nor on a slow uplink below
    the floor (a_slow_uplink_below_the_floor_rate_is_never_closed).
  → A node's streamed send takes its gap from the path
    (QuicPath::stream_deadlines: the receiver's gap from the path's round
    trip, at least 5 s), not a flat 5 s, so a slow path's send is not
    failed at a gap its receiver still waits through.
  → Stream age (BodyReader::set_stream_age): an admitted stream's first
    age is inbound_stream_age_limit(len), as on UDP (its length at
    32 KiB/s, at least 5 min). When it is reached the stream is kept only
    while its CONNECTION has read at least 32 KiB/s since the stream was
    admitted, its deadline moved to when the connection would fall under
    that, up to STREAM_AGE_LIMIT (2 h). quinn shares a connection between
    its streams round-robin, so a per-stream rate fails honest streams on a
    busy connection; the connection's rate does not. Invariant: to keep
    streams open past their first age a peer must keep its connection
    delivering at the age-extension rate, 32 KiB/s, and 2 h ends even that
    (distinct from the per-stream progress floor above). The bound
    is per connection, not per stream: one stream at 32 KiB/s keeps every
    other stream of its connection, so holding a peer's charged streams
    (up to about 170 MB) costs it 32 KiB/s on average, as on main, where
    one large stream's own age already allowed it
    (a_trickle_holding_many_streams_is_evicted_at_their_first_age: 64
    streams at about 2 KB/s in all go at their first age;
    a_slow_stream_on_a_busy_connection_is_kept_past_its_first_age). Memory
    is not bounded by time: held streams are bounded by their charges, at
    most the per-peer inbound budget
    (MAX_INBOUND_STREAM_BYTES_PER_CONNECTION), and by the stream limit,
    with no node-wide allowance; what the age changes is what holding
    costs the peer.
  → Once the UDP transport is removed, a close by any of these rules ends
    the peer's only connection: the node reconnects to it, with the
    upgrade's backoff (60 s doubling to 1 h, +/-20%), and data to it waits
    or fails meanwhile. Not built; the dark-episode counts are what the
    10 s window is to be checked against. 0.2.158 passes 5% with the window
    unchanged, so the check runs on the ramp's own carried episodes.
  e5 constraint: SEND_ABORT_LIMIT and PEER_NOT_ACKNOWLEDGING ask the peer to
  fall back to UDP for THIS connection only. They are not a permanent
  downgrade: e5 must allow a new upgrade after its normal backoff.
Control payload (quic/control.rs), the body of a Control frame, one per
  uni stream:
    version u8 (CONTROL_VERSION 1) | type u8 (0 Ready, 1 ReadyAck) |
    attempt u32 BE (the UpgradeControl attempt) | caps u32 BE
  Exactly CONTROL_LEN (10) bytes. QuicControl::decode checks the version
  first (a later version is UnknownVersion at any length), refuses an
  unknown type and a v1 payload of any other length (bytes appended at the
  end too, so a field cannot be added without a version), and clears caps
  bits outside caps::KNOWN (caps::DATA = 1 and caps::RECYCLES = 2, see "Data
  slice").
  The Offer's caps field is separate and stays 0.
  A new type or field needs a new version. UpgradeControl differs: bincode
  tolerates trailing bytes there, so it grows by caps-gated variants. A
  sender cannot learn from these frames that the peer reads a new version,
  because caps travels in Ready and ReadyAck themselves: Ready stays at
  version 1 until the sender knows by another route, the caps of the Offer
  it received (client side only) or a release floor on the peer's version,
  as may_send_upgrade is. A refused frame reports Sent at its sender.
  QuicPath::decode_control decodes a payload from
  QuicInbound::controls and counts refusals per path
  (control_unknown_version, control_unknown_type, control_malformed); they
  are counted only through it, not by QuicControl::decode.
Counts: per path (QuicPath::stats) and node-wide ("QUIC data telemetry" above).
QUIC send route (#5940 e5b-6, quic/upgrade/data_route.rs,
  peer_connection/quic_send.rs, quic/path/route.rs):
  A message has one route, chosen when it is sent, from
  QuicPathState::data_route: the live attempt's DataRoute, held only once both
  sides set the data bit (Action::EnableData), unless the peer refused data. None
  with QUIC off, in shadow and after a teardown, which takes the attempt under the
  same lock. With QUIC off no task, arm or GlobalRng draw is added. Streams already
  running on UDP when a path comes up finish on UDP.
  NOTHING HERE WAITS IN THE CONNECTION'S TASK. A message of one packet goes through
  DataRoute::queue_short, a try_send into a per-path queue of 256 (full: on UDP at
  once, counted short_overflow_udp; closed: on UDP). One worker per path holds a
  FuturesUnordered of at most MAX_UNI_STREAMS send_short_bounded calls: without
  that cap the queue would never fill. A larger message, a Stream and a pipe each
  run as a task in outbound_stream_futures, the arm that accounts for a UDP stream.
  A larger message is a Short on the path and a stream of its own on UDP, under an
  id taken when it is sent.
  Fallback: QuicPath::settle counts an outcome and path::route::next_step says what
  happens next. A message goes on UDP only when the outcome proves the receiver
  cannot deliver it:
    (StreamSendOutcome is Delivered, Dropped, or EgressAbandoned, which only
    a UDP stream at the egress deadline reports; see "Node-wide egress cap".)
    Sent: done (StreamSendOutcome::Delivered).
    MaybeDelivered: never resent, the peer may hold it. A stream reports
      StreamSendOutcome::Dropped: quinn may still have held part of it unsent, and
      Delivered would make the broadcast queue record a state the peer may lack,
      with only anti-entropy to correct it. Dropped costs one spare full-state send.
    Failed(NotOpened), a frame that cannot be built: UDP, a stream under its id with
      its completion_tx. A pipe reads its stream again from the start.
    Failed(TimedOut), a connection lost before the end: a Short goes on UDP, as it
      needs its end to be delivered. A Stream is Dropped.
    NOT_ACCEPTING_DATA: UDP for both.
    BUDGET_REFUSED: a Short goes on UDP, which charges none. A Stream is Dropped.
    Any other stop, Source, LengthMismatch: Dropped, counted (stops by code).
  A stream that opened never goes again under its id: the receiver may remember it
  and drops UDP fragments under it while still acking them. The operation layer
  retries with a fresh id, as after a UDP stream failure, so a Dropped stream ends
  as OutboundStreamFailed, which is stream-scoped. A source that ends or fails before
  its first chunk is Dropped too: it has nothing to send on any route.
  UdpSender sends a Short from the worker, and UdpStreamSender is what send_stream
  and pipe_stream take of a connection, so flight size is charged by the same code
  and rules as on UDP (#4345). A send that stays on the path charges none.
  The worker is not one of the attempt's tasks, which are aborted. It watches
  connection.closed(), closes the queue and hands what it holds to UDP, so a path
  that ends costs only what may already have arrived. A message taken in the gap
  before the close is seen fails to open and goes the same way. The UDP send of a
  session that has already ended goes nowhere, as on a dropped connection.
  A path that stops moving: STALLED_SENDS_LIMIT (8) timeouts in a row close it with
  DOWNGRADE (stalled_closed), but only timeouts while nothing on the connection was
  newly acknowledged within STALL_PROGRESS_WINDOW (ACK_WATCH_WINDOW, 10 s), read
  from CappedCubic's record (recycle::AckProgress) when a send settles
  (route::StallCount). On a path with a UDP session the close is left alone
  once the dark rule would itself have closed the path (the watch's flag,
  WatchShared::dark; the path is then ended by quinn's idle timeout), and the
  verdict holds past the limit, so it is made at the next counted timeout
  once the flag clears; counted once. Any acknowledgement or any Sent starts the count again. All
  kinds count: Failed(TimedOut) and MaybeDelivered(TimedOut).
  Failed(NotOpened(TimedOut | NoCredit)) does not (route::timed_out): a wait to open is
  back-pressure. What recycles the cases it used to: a path whose sends
  nobody acknowledges is closed by the dark rule if it is native, and ended
  by quinn's idle timeout if it has a UDP session; a peer that never
  acknowledges a stream's end has the stream reset at its ack wait, and
  three within 30 min close a native path (on a path with a UDP session
  they are counted as a would-close, ACK_WAITS_EXPIRED_CLOSES_WITH_UDP, and
  such a peer is bounded there by SEND_ABORT_LIMIT and the fallback); a
  peer that
  withholds its stream limit
  is closed by the stream-credit rule (liveness rules, above).
  The window must stay: without it a busy relay whose 48 permits hold transfers
  that are being acknowledged, or a receiver whose consumer is slow while its QUIC
  stack acknowledges, is closed and loses what the receiver's readers hold. Known
  gap: a consumer stalled past the window while nothing else on the path is
  acknowledged reads as a stalled path. An egress cap hold of THIS connection's
  transmit counts as progress, by the ack watch's rule (recycle::cap_held,
  shared), while total-bandwidth-limit holds them nothing can be acknowledged;
  but only for route::hold_credit after the connection's last acknowledgement
  (as seen at a settle): the window, or the longest one transmit can wait at
  the cap if that is longer (10 s at 1 MB/s, about 13.3 s at 100 kB/s, about
  19.8 s at 64 KiB/s). A live path whose transmit the cap holds is acknowledged
  again within that, so it is not stall-closed (pinned at 50 B/s and at
  100 kB/s); a dark connection whose own probes the cap holds stops counting
  them after it. total-bandwidth-limit has no floor (MIN_BANDWIDTH_LIMIT only
  floors the per-connection bandwidth-limit), so the credit grows without bound
  as the cap falls. The real bound on a busy capped node: a path gone dark goes
  suspect at a send timeout at least hold_credit after the last acknowledgement
  the path recorded (dated when a settle or a wake saw it, and moved back to a
  quiet proof's since when one applies), so one credit plus one gap. The credit
  covers this node's cap only: a peer whose own cap is saturated delays its
  acknowledgements, and below about 137 kB/s (where cap_transmit_wait reaches
  the window) that delay can pass a window,
  which reads as a quiet path here (not new with this rule); until then new streams that time
  out after opening are dropped (as before), a short that times out before its
  end is written goes to UDP, and a one-packet short (written whole at once)
  ends MaybeDelivered and is not resent, so on a dark path it can be lost in
  that time, as before suspect existed. A send that
  ran out of its gap leaves a QuietProof (the acked count and hold count, and
  since when they stood still); while the counts still match, the stall count
  dates the progress it sees from then, so the first timeout after a path goes
  dark mid-send counts and the path goes suspect at once. The path has one
  slot, read (not taken) by every settle; a later timeout's proof of the same
  counts is merged into it (earlier since kept), so it cannot push an earlier
  send's date forward. Both counts only grow, which is what makes a matching
  proof sound. A pipe that timed out
  waiting for its source does not count (WatchedSource). It costs a normal
  backoff.
  Fast path: Session::routed is an atomic set only while the live attempt holds a
  route, so a connection with no route (a shadow path, or a `prefer` pair outside
  the share) sends without taking the session's lock. enable_data runs once per activation
  (debug assertion); a second route would orphan the first one's worker.
  A path gone dark: the first send timeout that counts toward the stall close
  (nothing acknowledged for the window, no cap hold) makes the path suspect
  (QuicPath::is_suspect, suspect_entered). data_route() then gives no route and
  the worker sends what it takes on UDP, so new data goes on UDP while sends
  already on the path stay there (a resend could deliver twice). The first time
  it is asked after the acknowledgement count moved (quinn's keepalive brings one
  within 15 s on a live path), the path takes data again (suspect_left). Without
  it every short into a dark path ends MaybeDelivered(TimedOut), is never resent
  and is lost, and an operation's retry lands in the same place until quinn's
  idle timeout. A path that stays dark is ended by quinn's idle timeout
  (120 s; a native path by the acknowledgement watch's dark rule,
  recycle::dark_close_bound, about 67-74 s), not by the stall close: once suspect no new send
  reaches it, so the stall close fires only when STALLED_SENDS_LIMIT sends were
  already on it, and on a path with a UDP session only before the dark rule
  would have closed it. New data goes on UDP meanwhile, so nothing is lost. Entering
  and leaving are under one lock. Fallback is a testing-period crutch: this
  routing goes with it when the legacy transport is removed.
  Receiver side: a path whose own data bit is 0 stops the first data frame with
  NOT_ACCEPTING_DATA and closes the path with DOWNGRADE REFUSAL_CLOSE_DELAY (2 s)
  later (closed_refusing_data, a WARN once per path). The delay lets the stops
  reach the sender first: a sender that sees the close before a stream's stop
  drops the stream, where the stop sends it on UDP. The receive task arms the
  one delayed close per path, and refused readers stay within the stream grant
  (refused_data_readers_stay_within_the_shadow_stream_grant). Without the close, a Short of
  one packet is acknowledged before its stop arrives, so its sender reads Sent,
  never clears send_data and loses every short on the path. The pair then
  negotiates again after the normal backoff. Residual: a one-packet short sent
  in the 2 s window is acknowledged before its stop is seen and is lost.
  NOT_ACCEPTING_DATA at the sender: this node's gating or the peer's is wrong.
  Logged once per path, counted (data_refused, and every time), and new sends go
  on UDP; the receiver closes the path. send_data has three states so a send racing the refusal does not trip
  debug_assert_carries_data. A small send acked before the stop is lost, and that
  count is the only sign of it.
  Telemetry: a transfer on a path emits transfer_completed and transfer_failed
  through the same arm (`transfer_started` is recorded only in `#[cfg(test)]`
  builds because the collector drops it unconditionally in production).
  `final_srtt_ms` and `min_rtt_ms` come from quinn's path stats; on a send
  so do `final_cwnd_bytes`, `lost_packets` and `sent_packets` (loss and sent
  as deltas over the transfer), which a receive leaves None since they
  describe our sending. The other UDP controller and sent-tracker fields are
  None.
  A transfer of at least `QuicTransferDetail::MIN_BYTES` (256 KiB) is reported
  at BOTH ends (`direction` Send and Receive) with a `QuicTransferDetail`
  (`path/transfer.rs`): as `transfer_completed_large` when it completes (the
  collector samples only `transfer_completed`), and on `transfer_failed`
  (never sampled) when it fails. A large send the path gives up on
  reports `transfer_failed` with its detail and `fell_back_to_udp: true`
  before the UDP send, which reports itself under the same stream id; a
  failed send also carries `lost_packets` / `sent_packets`. Both ends give the tx id from the stream
  metadata (on a receive, the peer's claim), the far end's proven key,
  smoothed and minimum RTT, and `concurrent_peak` (other watched transfers in
  the same direction on the connection). The sender adds its controller,
  window low/mean/end, ack and cap counts, DATA_BLOCKED it sent, a pipe's
  source wait and gate verdicts; the receiver adds DATA_BLOCKED it received,
  its longest gap between reads and its announce wait. Counts are deltas over
  the transfer; most are connection-wide. The receiver's event is held by
  the stream's reader (`ReceiveReport`), so every way a read ends reports it
  once, except during an unwind, when nothing may call quinn. The rename to
  `_large` follows the detail, so UDP transfers of any size stay
  `transfer_completed`. The telemetry worker's `MAX_EVENTS_PER_SECOND` limit
  applies to these events as to any other.
  Smaller transfers keep the sender-only `transfer_completed` with no detail,
  so their volume is unchanged. In `#[cfg(test)]` builds, a send that
  falls back records two starts under one id. The counts are per path
  (QuicPathStats::send_count, send_event_count, stop_count).
  Clocks: a send's deadlines are on the path's clock (DataRoute::clock), a transfer's
  duration on the connection's. They differ in simulation.
QUIC receive flow (#5940 e5b-4):
  The session owns one pair of data channels for its lifetime (data_channels; 256
  each) and every path it builds delivers to them, always with try_send. The
  connection holds the receivers (quic_shorts, quic_streams), read by two guarded
  arms of recv's select, so nothing waits in the connection's task. Each channel's
  recv is cancel-safe and each arm's body runs to its end with no await. With QUIC
  off the guards are false: the 9-branch select gives a disabled branch no place in
  the order and no part in the random draw, so the poll order and the GlobalRng
  draws are those of the 7-branch select it replaced
  (nine_branches_with_the_extra_guards_off_poll_as_seven).
  A message already in a channel when its path ends is still delivered; a reader
  still waiting for room in a full channel is dropped with the receive task and
  counted (short_abandoned_waiting, stream_abandoned_waiting).
  Short arm: put the hash in dispatched_msg_hashes, release the charge at once
  (release_if_gone on the key the short carries), return the bytes. A Short is never
  suppressed. Short after the same embedded metadata dispatches twice, as on UDP.
  Stream arm: an id the budget holds as Udp, or in completed_inbound_streams, is
  cancelled and counted (inbound_stream_stream_id_on_both_paths). Otherwise the id
  goes in completed_inbound_streams, so a later UDP fragment is dropped as
  AlreadyCompleted, and quietly: only the arm counts. Before the arm takes the
  stream, or once the LRU has forgotten the id, the Quic charge refuses the
  fragment instead (HeldOnQuic), and that is counted. A handle already cancelled (it
  ended while it waited in the channel) is dropped with its charge. Otherwise it goes
  to the InboundStreamRegistry and its embedded metadata through
  is_duplicate_dispatch. The handle is not in streaming_handles: the reader task
  pushes fragments and evicts by its own timer. The id is put in
  completed_inbound_streams at arrival, not at completion: that LRU holds
  COMPLETED_STREAM_MEMORY (MAX_INBOUND_STREAMS_PER_CONNECTION) ids, so an id is
  forgotten after that many newer ones, and an eviction means a late UDP fragment
  or a reused QUIC id with that id is taken for a new stream instead of refused,
  unless a stream with that id is still held (its charge refuses it).
  Full channels: a Short or Stream whose channel is full waits in its own reader
  future (reserve, raced with the stream's age limit) and is stopped EVICTED past
  it; Control is still dropped and counted. A waiting Stream keeps reading its
  payload into its charged buffer (evicted idle if the payload stops
  arriving; once it is all here only the age limit applies), so the wait does
  not hold the sender's flow-control credit; its end stays unread until it is
  announced. A Short waits BEFORE its end is read
  (reading the end frees the stream and returns its credit), so waiters are
  capped by this node's current stream limit for the peer (16 on a data
  path, rising to 64). A Short of one packet or less
  (fits_one_packet) is not charged, as on UDP, and is bounded by that cap and
  the channel. A Stream arm with no registry
  cancels the handle and releases its charge.
  When a stream's charge goes:
  → Reader ends with no consumer holding the buffer: at once (StreamGuard).
  → Cancelled and registered, unclaimed: the orphan GC drops a cancelled row within
    its 5 s interval, then the UDP sweep (5 s) or the next admission short of room.
  → Consumer lets go later: the UDP sweep or the next admission short of room.
  → Complete and unclaimed with the path gone and the connection alive: the orphan
    timeout (60 s), as for UDP.
  → Connection drop: PeerConnection::drop aborts the outbound stream tasks, ends the
    session and cancels every unclaimed stream of both paths. Nothing needs the room
    after that.
  A UDP session's timers keep running: nothing here writes last_received_nanos or
  last_inbound_nanos. sample_inbound_concurrency does not run on these arms.
  record_inbound_completed does: a Short counts its payload at the arm, a Stream
  counts its declared length at arrival (UDP counts at completion, so a QUIC stream
  that later fails is counted too).
  take_complete_past_age compares the sweep's clock with each charge's admission
  clock. Production shares one (the connection's) across both paths; in
  simulation the QUIC path charges on the virtual clock and a UDP sweep may pass
  another, so there the comparison is across two clocks.
```

#### QUIC errors, close codes and liveness (`quic/error.rs`, `quic/liveness.rs`, #5940 step e4)

Live in production on every platform, where `prefer` is the default:
until a release's share reaches a pair its path carries control frames only,
but endpoints, connections and their errors are real. With `transport-quic` off no endpoint is built and the transport
reports `Disabled`.

```
Errors: TransportError::Quic(QuicError), beside TransportError::Udp and
  opaque like it (classify with scope()). quic/error.rs maps every quinn
  ConnectionError / ConnectError / WriteError / ReadError and the e3
  QuicSendError / HeaderError / QuicConnectError / QuicAllowError to one
  QuicErrorKind, with exhaustive matches (a new quinn variant does not
  compile until it has a kind); path/inbound.rs reads through the same
  mapping. Do not match quinn errors elsewhere to decide what to do;
  convert and match the kind.
  → Reset{code} (the peer reset a stream we read, or we reset our own
    send: SENDER_ABORTED when its source failed, LENGTH_MISMATCH when it
    delivered the wrong length) and Stopped{code} (the peer sent
    STOP_SENDING) are TRANSIENT, like UDP's OutboundStreamFailed, except
    the codes that refuse the message itself: HEADER_REFUSED, OVERLONG,
    FRAGMENT_REFUSED (the receiver's buffer refused a fragment; distinct
    from CANCELLED, which means the consumer is gone), NOT_ACCEPTING_DATA
    (the path accepts no data for as long as it lives) and LENGTH_MISMATCH
    (stop_is_retryable, reset_is_retryable: classified per namespace, so
    a reset carrying a deterministic stop value, or a stop carrying
    LENGTH_MISMATCH's value, is retryable).
  → Stream scope (fails the same way again): those codes, InvalidFrame,
    StreamClosed (a local misuse of quinn's stream API).
  → Connection scope: ConnectionLost (peer closed with NODE_DROPPED_PEER
    or an unknown code, closed here, NO_ERROR, stateless reset),
    TimedOut, EndpointDown, Protocol{code} (any other transport error,
    including a LOCAL INTERNAL_ERROR: quinn raises it for a dropped
    endpoint driver, but quinn-proto 0.11.19 also raises it on a healthy
    endpoint for a peer leaving too many gaps in a stream or crypto
    buffer, so the code alone does not blame the endpoint),
    Refused{reason}:
    Handshake (a TLS alert, codes 0x100 to 0x1ff), Version,
    ConnectionRefused (CONNECTION_REFUSED), Downgrade, IdentityMismatch,
    SessionEnded, OverBudget, VersionIncompatible and HelloRefused (the
    peer's close codes), AllowSetFull, KeyConflict, UnusableKey, Local.
  → Attribution: error::attribute(availability, kind) turns every
    connection-scope kind into EndpointDown while the endpoint is Down,
    whichever error it came from (a connection error, a read or write or
    path send that lost its connection, a connect), except
    Refused{IdentityMismatch}, a security signal kept visible;
    stream-scope kinds are unchanged. QuicEndpoint::error_kind applies it
    with the endpoint's availability: use it, not the bare mapping, to
    decide what to do (after endpoint death quinn reports an
    INTERNAL_ERROR or, once its implicit close ran, LocallyClosed).
    Window: quinn's EndpointDriver::drop ends the connections before the
    watcher records Down, so on a multi-thread runtime a connection can
    end as Protocol{0x1} while the availability still reads Up. e5 must
    not take an irreversible per-peer action on Protocol{0x1} without
    re-checking after a short timeout on availability().not_up() (which
    never returns while the endpoint is healthy).
  → A connection-scope QUIC error ends the QUIC path only. e5 handles it
    inside the transport (fallback to the UDP session, which stays up)
    and never surfaces it to operations.
Application error codes, one range per QUIC frame type, all one-byte
  varints; each module lists its codes in ALL, the compile-time check in
  quic/error.rs refuses an out-of-range or duplicated code, and a
  source-scrape test refuses a code constant missing from ALL:
    0x00..=0x0f CONNECTION_CLOSE: close_code::NODE_DROPPED_PEER 0,
                DOWNGRADE 1 (fall back to UDP), IDENTITY_MISMATCH 2,
                SEND_ABORT_LIMIT 3 and PEER_NOT_ACKNOWLEDGING 4 (path
                recycling, M6; the peer reads both as Downgrade),
                CONTROL_REFUSED 5 (a control frame of an unknown version or
                type arrived during path setup; the peer reads it as
                Downgrade, a node without this code as ConnectionLost),
                SESSION_ENDED 6 (the UDP session ended; sent by the upgrade
                machine's session-end shut-off and for a dial that connects
                after the session ended; the peer reads it as
                Refused{SessionEnded}, falls back and charges as for Downgrade,
                and counts quic_fallback_session_ended_rx, or
                setup_downgrade_rx in setup; a node without this code reads
                ConnectionLost: quic_fallback_reset, or
                quic_upgrade_handshake_failed in setup),
                RECYCLE_FOR_DATA 7 (this node's data bit for the pair came on
                while a path without data was up; sent only to a peer that set
                caps::RECYCLES, which reads it as no fault and offers again;
                see "Data slice"), OVER_BUDGET 8 (the peer held
                more of this node's QUIC buffer budget than it allows: its
                gaps or staged bytes past their cap a second time within 30 s; the peer reads it as
                Refused{OverBudget}, falls back, charges as for Downgrade and
                counts quic_fallback_over_budget_rx, or setup_downgrade_rx in
                setup; a node without this code reads ConnectionLost),
                VERSION_INCOMPATIBLE 9 (the peer's native Hello carried a
                version this node cannot talk to; the reason is this node's
                8 version bytes, sent with QuicCloser::close_with_reason) and
                HELLO_REFUSED 10 (the peer's native Hello was malformed or
                past HELLO_MAX). Both are sent only on native connections
                (#5940 QUIC-native connect); this node reads them as
                Refused{VersionIncompatible} and Refused{HelloRefused}, and a
                node without them as ConnectionLost. On an upgrade path, where
                nothing sends them, the upgrade machine treats either as a
                lost connection (handshake_failed in setup, reset once
                active), as a node without the codes would.
    0x10..=0x1f STOP_SENDING: path::stop_code (receiver refusals;
                NOT_ACCEPTING_DATA 0x19 is a shadow path refusing data. Data
                may be sent only after caps negotiation, so it is a counter
                and not a fallback signal a sender can rely on: a small
                message can be fully acked before the stop arrives)
    0x20..=0x2f RESET_STREAM: path::reset_code (sender gave up)
  The scrape test checks every constant by name against ALL, and
  close_code::ALL against the QuicCloseCode variants.
  The close codes are wire values a peer on another release reads: never
  renumber them; add a new code at the next free value (0x0B). A code the peer does not know reads as
  ConnectionLost there; what this node does with each code it knows is
  listed above. Every close the QUIC code sends
  goes through the connection's QuicCloser (QuicConnection::close and
  Drop, which sends NODE_DROPPED_PEER, and the path's receive
  supervisor, which shares the closer): a flag swapped once per
  connection lets exactly one caller, on any thread, close it, and only
  if it is still open, so a second or concurrent close neither replaces
  the peer's reason nor counts again. Never call quinn's close with a
  bare number.
Liveness ("alive" = the endpoint driver has not ENDED; it does not mean
  the endpoint is making progress): quinn spawns its endpoint driver
  itself and keeps no handle. QuicRuntime wraps the FIRST task quinn
  spawns, which is the endpoint driver (Endpoint::new_with_abstract_socket
  spawns it before returning; later spawns are connection drivers). When
  that driver's future RETURNS while the node holds the endpoint, the
  endpoint's QuicAvailability turns Down for good, once, with a WARN and
  quic_endpoint_down. Its connections end, accept() returns None and
  connect() fails as EndpointDown. The UDP transport is untouched.
  → NEVER feed endpoint death to ListenerExit: that exits the node. The
    one exception is deliberate: a gateway in the `freenet` binary whose
    unit sets FREENET_SUPERVISED=1 (liveness::gateway_quic_restarts,
    enabled by enable_gateway_quic_restarts; systemd's INVOCATION_ID alone
    does not count, since such a unit may not restart it) gets
    ListenerExit::QuicEndpointDown, so its supervisor restarts it with a
    new endpoint. The same switch restarts such a gateway when a breaker
    cooldown that kept its QUIC off ends (ListenerExit::QuicCooldownEnded).
    Both exits use code 42 at any uptime, never the fast-crash 45, which
    the crash-loop rollback counts. The death is first recorded in the
    breaker marker (breaker::note_endpoint_down_exit, which writes a
    marker not yet armed). The first death in ENDPOINT_DOWN_WINDOW (24 h)
    restarts QUIC at once; the next trips, as does every one while a recent
    trip counts, so each death doubles the cooldown and restarts per day are
    bounded (breaker::endpoint_down_verdict, the same on Windows). A death
    it cannot record, or any death under quic-ignore-crash-breaker, does
    not exit: otherwise a death at every start would restart the node
    without bound. Peers, and other gateways, keep
    running over UDP.
  → quinn's driver returns only on a receive I/O error. QuicSocket returns
    one only after it caught a panic (below); tests inject one
    (socket::SocketFaults::fail_receive).
  → PANICS. The node relies on panic = "unwind". A build with
    panic = "abort" still compiles, but QuicEndpoint::bind refuses
    (require_unwinding, through bind_checked so tests drive it) and the
    node runs with QUIC off; log_startup says so instead of describing the
    configured mode. This covers a profile-level abort only.
    CONTAINED: a panic in the socket adapter (QuicSocket::poll_recv,
    try_send, QuicPoller::poll_writable), which quinn calls holding its
    endpoint or connection state lock. The adapter catches it before it
    unwinds into quinn (no lock poisoned), and
    EndpointHealth::adapter_panicked turns the endpoint Down, counts
    quic_adapter_panicked once per endpoint and logs ERROR once (quinn
    also logs its own ERROR "I/O error" for each of its drivers that ends
    with the error, so expect up to one such line per connection). The call
    returns an io error (never Ready(Ok)/Ok, which would make a lasting
    fault repeat on every transmit), ending that driver. From then on
    every adapter call returns that error before the adapter's own code
    runs (one AtomicBool load), so a lasting fault is hit once per
    endpoint, and the adapter wakes the endpoint driver so it ends
    promptly.
  → After an adapter panic NOTHING more leaves the endpoint: no
    CONNECTION_CLOSE reaches any peer, and peers find out from their own
    idle timeout. Sending one would not work anyway: EndpointDriver::drop
    drops each connection's event channel, and a connection driver that
    sees that ends with INTERNAL_ERROR before it transmits (freenet-quinn 0.11.13
    ConnectionDriver::poll). Pinned by
    an_adapter_panic_ends_every_connection_and_counts_once.
  → On EVERY Down (a returned driver too) each connection's watcher closes
    it locally with DOWNGRADE; that is what fails calls waiting on a
    driver that ended. QuicCloser counts a close in quic_close_sent_* only
    while it can be sent (EndpointHealth::closes_can_be_sent: not Down,
    no adapter panic), so the watcher's close and any close after an
    adapter panic are not counted. Released alone closes nothing. An
    adapter panic after Released is counted and logged but leaves it
    Released; since every send of the endpoint then fails (which can end
    any connection driver without closing its connection), each watcher
    also closes its connection when EndpointHealth::adapter_panic_watch
    turns true (pinned by an_adapter_panic_after_release_closes_its_connections).
  → connect refuses before quinn sees the attempt when the endpoint is
    Down or the adapter flag is set (EndpointHealth::refuses_connects).
    After a driver return quinn already refuses; after an adapter panic it
    refuses only once the woken endpoint driver has run again and been
    dropped, and on a multi-thread runtime a connect in that window would
    send an Initial (pinned by
    after_down_nothing_reaches_the_wire_before_quinn_notices).
  → The try_send flag check is the only guard on quinn's endpoint-driver
    respond() path (stateless reset, version negotiation, Retry, a close
    for a refused attempt), which calls try_send with no poll_writable
    (pinned by the_adapter_refuses_sends_after_a_panic_without_running).
  → These claims depend on quinn internals, so quinn is pinned
    `freenet-quinn = "=0.11.13"` (and `freenet-quinn-proto`, same version)
    in crates/core/Cargo.toml; re-check them before bumping it. It is a
    temporary fork of quinn's 0.11.x branch (freenet/quinn, branch
    freenet-0.11.13, upstream a9ae122f) published only to carry
    quinn-rs/quinn#2987, which upstream has merged and not released: switch
    back to upstream `quinn` once it does. Re-checked against it for the
    switch to the fork: the poller handoff (connection.rs:1138-1145),
    `respond` (endpoint.rs:606), `ConnectionRef::new` building the poller
    synchronously (connection.rs:1010; rebind 1187), `ConnectionRef::drop`
    (connection.rs:1032), the INTERNAL_ERROR on a dropped event channel
    (connection.rs:1196-1201), the spawn order and the driver poll are
    unchanged; the destructors are the change (below).
  → A handshake in flight ends with an error that reads as EndpointDown,
    through quinn: an adapter panic in that connection's driver ends the
    driver with an error, and dropping it drops the second-to-last
    connection reference, so ConnectionRef::drop closes it; a panic
    elsewhere ends the endpoint driver, whose drop ends the connection.
    connect/establish release their permit. Pinned by the
    a_panic_during_*_ends_the_handshake_* and
    a_*_panic_during_connect_ends_the_handshake tests.
  → QUIC stays off until the node restarts. Also contained, per
    connection: a panic in the path's receive task (DOWNGRADE that
    connection, receive_task_panicked, not quic_adapter_panicked).
  → A panic in the node's runtime adapter that quinn calls under its state
    lock (QuicRuntime::now, QuicTimer::reset/poll and the TimeSource's
    sleep_until; they have no error to return a panic as, so they are not
    wrapped) behaves as one in quinn's own code: see the next two items.
  → A panic in quinn's own ENDPOINT- or CONNECTION-driver code is an
    ENDPOINT DEATH, a controlled exit (#6184). quinn polls each driver
    holding a std Mutex it locks with .lock().unwrap(), so the panic
    poisons it. quinn spawns the endpoint driver inside its own async block
    and the unwind drops it there, so EndpointDriver::drop (endpoint.rs:399)
    and EndpointRef::drop (endpoint.rs:770) lock the poisoned mutex during
    the unwind: they unwrapped it, which always aborted the process; since
    quinn#2987 (freenet-quinn) they use unwrap_or_else(PoisonError::into_inner),
    and the connection's destructors (SendStream, RecvStream, ConnectionRef,
    ConnectionDriver, StoppedRegistration) skip a poisoned lock. The panic
    reaches the driver's watcher (liveness::watch_endpoint_driver, or
    watch_connection_driver from QuicRuntime::spawn), which catches it and
    calls EndpointHealth::quinn_panicked: ERROR log, quic_endpoint_down,
    endpoint Down, the adapter-panic flag and signal so every connection's
    watcher closes locally; quic_adapter_panicked stays 0. From Down the
    existing path takes over: a supervised node exits through
    ListenerExit::QuicEndpointDown and is restarted, counted by the crash
    breaker (ENDPOINT_DOWN_EXITS_TO_TRIP); an unsupervised one moves its QUIC
    paths back to UDP. Pinned by
    a_panic_unwinding_through_the_endpoint_driver_is_contained and
    a_panic_in_a_quinn_connection_driver_drives_the_endpoint_down.
  → The node does NOT wrap its calls into quinn, by decision: every review
    round of a per-call containment (a catch around accept, a guarded
    Incoming, a guarded connect, a catch in the closer) found a new panic
    path in the added code. Every other quinn call that takes the poisoned
    lock (accept, connect, local_addr, Incoming::ignore/retry/accept on the
    endpoint; a read, write, reset or close on the connection) unwraps it
    and panics in its caller. Instead the node stops making those calls
    once the endpoint is not Up: connect checks refuses_connects first; the
    accept loop's select is biased to the availability, so it never polls
    accept again (EndpointDriver::drop wakes the pending accept during the
    unwind, before the watcher reports Down); the attempt router DROPS an
    attempt instead of answering it (Incoming::drop skips a poisoned lock;
    attempts_queued_before_a_driver_panic_are_dropped). Nothing it runs
    during an unwind calls quinn: Outgoing::drop skips the reset (also after
    a reported quinn panic), and QuicCloser::close_inner sends a close made
    during an unwind from a task, which covers QuicConnection::drop and a
    session's EndOnExit::drop / QuicPathState::drop tearing its path down
    (a_close_during_an_unwind_on_a_poisoned_connection_does_not_abort);
    QuicConnection::drop leaves the close to the watcher after a report. It
    does not skip closes on the endpoint-wide quinn_may_be_poisoned flag,
    which would skip the watcher's close of sound connections. A reset or
    close from a Drop during an unwind was a second panic, an abort: a send
    blocked on flow control when its connection's driver panicked is polled
    at its deadline, poll_write panics on the lock, and the unwind drops the
    unfinished Outgoing (a_send_in_flight_on_a_poisoned_connection_does_not_abort).
    A call that still reaches the lock (another worker polling accept in the
    moment between quinn's panic and its watcher's report, a session or
    native waiter acting on an attempt handed to it before the death, a
    session whose path is on the poisoned connection tearing it down on Down
    before the watcher's close, log noise in an unmonitored task)
    panics in QUIC code, which breaker::short_runs::quic_attributed
    attributes to QUIC (it recognises the freenet-quinn crate paths), so the
    breaker turns QUIC off after the restart. If that panic kills a
    monitored task on a node whose listener exits for an endpoint death,
    the background monitor's arm in run_node exits as for the death
    (liveness::driver_death_restart: 42, recorded once in the breaker
    marker, not a crash to the post-update rollback). Do not add per-call
    guards or catch-and-leak machinery around quinn here.
  → Telling them apart: a caught adapter panic leaves the process running
    (ERROR log, quic_adapter_panicked, quic_endpoint_down) and leaves no
    crash-loop breaker state, so QUIC comes back on the next start, and a
    deterministic fault recurs once per start. The exception is a
    supervised gateway, which records the death in the breaker marker and
    exits (see above). A caught panic in a quinn driver looks the same
    (ERROR "A QUIC driver panicked inside quinn", quic_endpoint_down, no
    quic_adapter_panicked). A panic that is not contained aborts the process. On a gateway on Linux or macOS the next start trips the
    breaker (quic_breaker_trips, see quic/breaker.rs): QUIC off for 15 min
    (doubling on repeat trips up to 4 h), and a supervised gateway restarts
    itself with exit 42 at the cooldown's end (breaker::quic_restore_at).
    Every peer (24 h cooldown; on unix since #6151), a Windows gateway and a
    gateway on a unix platform with no boot identity decide by short runs instead: the
    breaker does not look at how a run ended: a panic hook records a panic located in QUIC
    code in the run's marker, and it counts runs that lasted under 10 minutes
    and recorded one, so the start after two such aborts in a row trips a
    peer while UDP exists (one below the rollback's three crashes, pinned by
    the binary's peer_breaker_trips_before_the_crash_loop_rollback; the
    rollback counts any crash, so an unrelated crash before two QUIC panics
    still lets it act first; back to three when UDP is removed) and the start after three trips a gateway. An ordinary stop records no panic and never counts; an abort
    after 10 minutes or more never does, nor do aborts a day apart
    (quic/breaker/short_runs.rs). A panic counts as QUIC's when the thread
    is inside a QuicCode guard (quinn's driver polls in runtime.rs, the socket
    adapter's catch_unwind calls) or, failing that, by location. The hook is
    process-global: only a child-process test installs it (the arming tests
    pass a no-op installer). The hook also records where the panic was
    (file:line, cut to the crate directory). Each start sends a
    `quic_breaker_start` telemetry event (role, rule, verdict, short runs,
    that place); on a unix peer it adds `legacy_verdict`, what the old
    exit-status rule would have decided, from a shadow that keeps its own
    marker (quic-crash-breaker-legacy.json) and never changes whether QUIC
    runs. It tells what the switch loses (crash loops with no QUIC panic) and
    what it stops (kills read as crashes). The shadow goes with UDP (#6151).
    With no UDP to fall back to (breaker::UDP_FALLBACK false, set by the
    UDP-removal release; until then tests only, switched on in a
    quic-panic-injection build by FREENET_TEST_BREAKER_NO_UDP_FALLBACK), a
    peer trips at three again and its trip keeps QUIC on: a start delay of 1
    minute doubling to 30 (Verdict::Backoff, waited out just before the
    transport opens, cut short by a stop), the startup update check at once
    (quic_crash_loop_update_now; the update claim still applies), and a
    supervised peer exits on endpoint death like a gateway.
    The same constant turns on quic/fatal_exit.rs (dark today; no runtime
    switch). Before a transport-fatal exit (endpoint death, the quinn driver
    death backstop, the planned restart at the end of a breaker cooldown) a
    node run under our supervisor (FREENET_SUPERVISED) runs the update check
    the binary registered (register_fatal_exit_update_check), bounded at 20 s
    (FATAL_EXIT_UPDATE_CHECK_TIMEOUT, under the unit's 45 s TimeoutStopSec,
    because a SIGKILL after it reaches ExecStopPost as KILL and counts as a
    crash). It only pre-downloads: ExecStopPost already runs freenet update
    on 42 and 45. A stop during it ends it and the process exits 0; a panic
    in it is contained and the exit code is unchanged. A QUIC endpoint that
    cannot be built also ends the node then (it stays up with QUIC off while
    UDP exists): exit 45 when the supervisor opted in to the fast-crash code
    (that opt-in is registered before the node is built, since the exit runs
    inside build), 42 otherwise; an unsupervised node exits at once, without
    the check, with a CRITICAL line saying what to do.
  → When the node drops its last handle, the availability is Released
    (final; the first final state stored wins, so a release and a
    driver return racing never overwrite each other) and the driver's
    later return is not reported (QuicEndpoint's
    owner field is declared before the endpoint, so the release is stored
    first; quinn's handle count is Relaxed, but the last drop and the
    driver's return both take quinn's state mutex, which orders them).
    A driver task dropped unfinished (runtime shutdown) is not reported.
  → QuicAvailabilityWatch (QuicEndpoint::availability, and
    OutboundConnectionHandler::quic_availability, which is Disabled with
    no endpoint): get() any time, not_up() to wait. Disabled, Down and
    Released are final for an endpoint, and not_up() returns them at once
    every time. A node that rebuilds its endpoint (quic/rebuild.rs, off
    unless ENDPOINT_REBUILD or a test turns it on) holds one watch of its
    own (QuicAvailabilityWatch::settable) that follows the current endpoint
    and goes from Down back to Up after a rebuild; each dead endpoint's own
    watch keeps its final Down. Availability is per endpoint, one per
    node (so per process in production, per node in simulation).
  → QUIC endpoint rebuild (quic/rebuild.rs, #6272; dark: ENDPOINT_REBUILD is
    false, so no production node rebuilds, and a supervised node exits for a
    restart instead): a node with no supervisor whose endpoint died waits
    1 s doubling to 5 min, +-20% jitter, then builds the endpoint again on
    the node's one socket (QuicEndpoint::rebuild), starts its accept loop,
    upgrades and attempt router (spawn_accept_loop_with and
    spawn_attempt_router_with, which hand their JoinHandles to the rebuild
    loop instead of the monitor), and swaps them in for the dead endpoint's.
    The rebuild loop owns these tasks as the task quic_endpoint_rebuild;
    a task that ends while the endpoint stays up still ends the node. The
    backoff resets only after a rebuilt endpoint stays up for REBUILD_STABLE.
  → QuicEndpoint::spawn_accept_loop registers the accept loop through a
    LateRegistrar as quic_accept_loop (a node that rebuilds its endpoint uses
    spawn_accept_loop_with instead, and the rebuild loop owns the task). The node starts it when it opens the
    transport with an endpoint (UdpTransportConfig::task_registrar; tools
    and tests that pass none start no loop). It holds an EndpointCore
    (no owner share), so it does not keep the endpoint alive: when the
    node drops its last handle it sees Released, drops the core (quinn's
    driver ends, the socket is let go) and stops. It also stops when
    accept() returns None or the consumer is gone (WARN). It PARKS
    instead of returning, because the monitor treats any end of a task as
    a node failure, and drops its Sender first, so the consumer's recv()
    returns None once drained. The parked task is aborted when the node
    stops: when the monitor's wait future resolves or is dropped, it aborts
    every task registered through a LateRegistrar (a JoinHandle dropped
    alone only detaches its task), and one registered after that is
    aborted at once. A monitor never waited on (in-memory simulation
    nodes) aborts them when it and its last registrar are dropped. Attempts still queued each hold a quinn
    Incoming, which holds the endpoint: they keep quinn's driver and the
    socket alive until drained or dropped. Call it once per endpoint (a
    second call warns and starts nothing). It hands attempts on with
    try_send; a full queue ignores the attempt and counts it
    (accept_queue_full, WARN on the first and every 1024th). Cloning an
    EndpointCore keeps quinn's endpoint, driver and socket alive WITHOUT
    an owner share; only the accept loop holds one.
  → run_node drains the monitor (wait_for_any_exit) BEFORE the event
    listener opens the transport, so a task registered from the
    transport's open path with register() is not monitored (logged at
    ERROR). BackgroundTaskMonitor::late_registrar() gives a handle whose
    registrations, before or after the drain, the future returned by
    wait_for_any_exit also watches; use it for any task started from the
    transport's open path.
Tests: one row per quinn variant and per stop/reset code in
  quic/error/tests.rs; each close code sent by either side and seen by
  the peer as that code and kind; the receive-task panic seen as
  DOWNGRADE; a panic in the socket adapter (receive; and a lasting one in
  send or write readiness, hit exactly once) turns Down, stops upgrades
  (QuicPolicy) and leaves the process running (child process, so an
  abort fails one test); with two connections both end, the fault is
  counted once and nothing more leaves the endpoint; in the window before
  quinn notices Down, sends and connects put nothing on the wire; a panic
  during a handshake (write readiness, send, receive) ends it; a panic
  through quinn's endpoint driver still aborts (pinned); a driver ended by
  an injected receive error turns Down,
  counts once, attributes its connections' errors to EndpointDown,
  leaves the accept loop parked and the UDP side working; dropping the
  endpoint with the accept loop running releases the socket and reads
  Released, not Down; a full accept queue counts; the transport (on
  simulation sockets) reports Disabled with the key off, and Down with
  its listener still running after a death.
```

## Streaming Rules

### WHEN implementing fragment reassembly

```
USE: LockFreeStreamBuffer (AtomicPtr<Bytes> slots, 256-slot chunks
     allocated on first insert; construction allocates only the chunk table)
  - contiguous_fragments: AtomicU32 for frontier tracking
  - Completion is measured in BYTES: received == total_size and every
    inserted fragment contiguous. Never use a fragment count.
  - Inserts past total_size are rejected, and so are empty fragments
    other than #1: older senders leave fragment #1 empty when
    embedded metadata fills the packet, and those peers can still connect.
  - A taken slot holds the TAKEN marker: empty to readers, a duplicate to
    inserts, filled to the frontier.
  - Lock-free insertion
  - Ordered delivery to consumer

Three stream types, never mixed:
  - inbound_stream::InboundStream: the UDP transport's reassembler for its
    OWN streams (oversized messages, StreamId::next_transport_internal).
    Transport-internal.
  - StreamHandle (with StreamRegistry): the UDP transport's handle for
    caller-named streams (StreamId::next). Transport-internal.
  - boundary::IncomingStream: what the registry, operations and node see.
    Above the transport, use only this; it wraps a StreamHandle today.
Never feed one stream to both reassembly paths.

Above the transport:
  - Match a stream to the connection that received it by its opaque
    boundary::StreamIdentity (IncomingStream::is), never by its buffer.
  - Read a stream incrementally with IncomingStream::chunks(). It has NO
    inactivity timer (bring your own), ends after its first Err, and its end
    does not prove the byte total was reached (#5445): count bytes yourself.

WHEN piping a stream onward (pipe_stream):
  Re-chunk the input (Rechunk in outbound_stream.rs). The receiver gives a
  stream ceil(total / FRAGMENT_PAYLOAD_SIZE) + 1 slots and refuses empty
  fragments other than #1, so every fragment but #1 and the last must be
  exactly full. Fragment #1 is the first chunk as received when it fits (a
  UDP-received stream keeps its exact boundaries); a longer first chunk is
  cut to leave room for this hop's metadata, as send_stream does.
```

### WHEN admitting or sending a stream

```
Stream length limits (streaming.rs):
  MAX_STREAM_TOTAL_BYTES = MAX_STATE_SIZE + WEBSOCKET_MAX_MESSAGE_SIZE
                           + envelope margin
  check_declared_stream_length(): 0 and > MAX_STREAM_TOTAL_BYTES are invalid

Receiver: every new stream passes check_declared_stream_length() and the
per-peer InboundStreamBudget (inbound_budget.rs) BEFORE any state is
created from its declared length.
  - Limits: MAX_INBOUND_STREAMS_PER_CONNECTION streams and
    MAX_INBOUND_STREAM_BYTES_PER_CONNECTION bytes (one maximum-size
    stream's cost plus headroom for ordinary streams).
  - A stream's cost is ChargeOverhead::cost(declared): its length, a fixed
    per-stream amount, and PER_FRAGMENT_OVERHEAD for every fragment number
    its length allows. Admission (check) and the charge use the same cost.
  - Both reassembly paths hold fragments as received and assemble once on
    completion: the memory held is the fragments received.
  - The bound is per peer: the UDP connection's budget, shared with a QUIC
    path to the same peer (SharedInboundBudget, keyed by InboundKey).
    Node-wide fairness is deferred to the transport redesign (exception
    recorded in bug-prevention-patterns.md;
    the flat constants are in executor.rs NOT_SUMMED).
  - A refused stream id is remembered (inbound_budget::RefusedStreams) until
    the age limit for its length, and its later fragments are dropped
    without being counted again. Do not use a forgetting cache. If a
    refusal cannot be remembered, the connection is closed. Refusals do not
    change ACK or dedup behaviour.
  - Completed streams are remembered (completed_inbound_streams) so a late
    retransmission does not start them again.
  - A charge is released only when ALL reassembly state is gone (observed
    via Weak: buffer clones for operations streams, the recv_stream task
    for legacy ones). Do not release on a single map removal.
  - Evicting a legacy stream cancels it through its LegacyStreamToken;
    dropping the sender alone is not enough.
  - Incomplete streams are evicted when idle or older than
    max_inbound_stream_age(declared), which scales with the length and is
    not refreshed by traffic; both paths, on the timeout_check tick, before
    the idle streaming-handle sweep. Never make the age limit a flat
    constant. "Complete" means all bytes contiguous, not a byte count. Only
    newly stored bytes refresh idleness.
  - On connection drop, its unclaimed operations streams are removed from
    the orphan registry.
  - Every refusal, eviction and refusal-related close is counted by reason
    in TRANSPORT_METRICS (cumulative_inbound_stream_outcomes, OTel
    freenet.transport.inbound_stream_limits) and per period in the
    transport_snapshot inbound_stream_<label> fields. A new reason is added
    once, in the InboundStreamOutcome labelled_counters! list; it then needs a
    snapshot field.
  - A complete operations stream is retired from streaming_handles and the
    registry at once, so only its consumers hold the charge.
  - LockFreeStreamBuffer::insert claims the slot BEFORE reserving bytes, so
    concurrent duplicates return Ok(false) without touching the reservation;
    a taken slot holds TAKEN, so fragments at or below the contiguous
    frontier are duplicates even after a reader has taken them.

Sender: send_stream / pipe_stream return OutboundStreamInvalidLength
(stream-scoped, NOT transient) for a length the receiver would refuse.
send_stream does not embed metadata in fragment #1 unless at least one
payload byte still fits; no fragment is ever empty.
```
