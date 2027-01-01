---
paths:
  - "crates/core/src/ring/**"
  - "crates/core/src/router/**"
---

# Ring/DHT Module Rules

## Critical Invariants

### Location Calculations

```
WHEN calculating peer location from IP:
  → MUST mask IP bytes for sybil resistance (see location.rs:15-51)
  → MUST include port ONLY for localhost/link-local addresses
  → NEVER use full IP without masking

WHEN calculating contract location:
  → USE hash of contract key bytes
  → Result MUST be in [0.0, 1.0] range
```

### Leaves: IPv6-only nodes (#7074)

```
The ring knows a peer by one address, IPv4 if it has one. A node without
working IPv4 is served by dual-stack gateways as a LEAF (ring/leaves.rs).

WHEN choosing a peer to send a request to (next hop, upstream, host):
  → NEVER a leaf. Read connections_by_location, or look a key up with
    get_ring_peer_by_pub_key. get_peer_by_pub_key and get_peer_by_addr also
    find leaves: use them only to deliver something to a peer, or to fetch a
    state from the peer that just announced it.
WHEN doing something for every peer that gets updates (interest heartbeat):
  → Include the leaves, or a lost message to one is never repaired.
WHEN comparing a peer's distance to a key with this node's:
  → A leaf always counts as farther (is_leaf / is_leaf_key).
WHEN dialling a configured gateway:
  → Take the addresses from GatewayDials::to_dial. It allows a gateway's IPv6
    address only when the last dial to every IPv4 one failed. A new leaf checks
    IPv4 at once and then at growing intervals, up to ten minutes (Ipv4Checks).
    So a node that only tried IPv6 first is a leaf for seconds, and one whose
    IPv4 comes back after a long outage until its next check.
A leaf (is_leaf_node) is never root, and seeks no neighbours in the ring.
```

### Connection Management

```
WHEN accepting a new connection (should_accept):
  1. CHECK: Is this a self-connection? → REJECT
  1b. CHECK: Is this peer already connected or pending? → REJECT
      (Forces CONNECT to route uphill, discovering new unconnected peers
       instead of silently no-op'ing on already-known ones. See PR #3557.)
      Note: uphill routing is bounded by an explicit uphill_budget counter
      (default 8, separate from TTL). Each uphill hop decrements budget by 1.
      See PR #3621, which replaced the TTL halving from PR #3582.
  2. CHECK: Are we at max_connections (open + pending)? → REJECT
     EXCEPTION (nearest-neighbor lattice, mechanism 3): a candidate that
     would become this peer's new per-side NEAREST ring neighbor — a TIGHTEN
     of an already-held side OR a FILL of an empty one (any strictly-closer
     successor or predecessor) — is force-accepted even at/over max, up to a
     HARD over-max ceiling (max_connections + LATTICE_OVERMAX_SLACK). It
     displaces a farther non-lattice long link,
     which the topology maintenance loop's over-max prune sheds next tick
     (protected lattice edges are never the prune victim). Applied via the
     shared predicate admits_lattice_edge_over_cap() in should_accept, in
     add_connection, AND in all three connection-lifecycle cap gates (the
     outbound pre-flight check in handle_connect_peer and both promotion
     gates, p2p_protoc/connection_lifecycle.rs, through
     refuses_connection_at_cap()) so the exception is live on the real
     CONNECT path, not just should_accept. See connection_manager.rs.
     MINIMUM-DEGREE FLOOR: the whole lattice feature (this exception, the
     per-side acceptance clause, the route-to-self discovery probe, and the
     topology.rs retention exemption) is GATED OFF when the max_connections
     this peer is built with is below NN_LATTICE_MIN_MAX_CONNECTIONS (= 25 =
     DEFAULT_MIN_CONNECTIONS). Two-tier routing needs enough long links left
     after the 2-slot base-lattice reserve; below the network's own
     minimum-degree target a node can't sustain the structure. The gate reads
     the built max (Config::connection_limit().max: 64 by default
     for regular peers, 200 for gateways, lowered to the QUIC connection cap
     while the node may carry QUIC data, where non-gateway/non-hosted desktop
     peers cap effective QUIC memory at 2 GiB / 80 connections, but never below
     min-number-of-connections), NOT the live connection count. On defaults
     that is at least 25, so production peers are active. The exception: an
     operator who set min-number-of-connections below 25 on a host under about
     530 MiB (QUIC cap 24; Desktop never raises a smaller host limit) runs below
     the floor with data on, and the lattice turns itself off there. Otherwise
     the floor's job is to keep the sparse
     simulation suite (configs stay below max=25) at its pre-lattice baseline;
     production-scale sim tests (max=64 or gateway max=200) exercise the
     lattice.
     The single activation gate is nn_lattice_active_for(max_connections) /
     ConnectionManager::nn_lattice_active(); the test-only override that flips
     the stock/fix validation arm also force-activates below the floor (so the
     dedicated benefit tests exercise the ON path at max=5).
     TIGHTENING-AT-CAPACITY: over-cap admission fires for any strictly-closer
     per-side nearest — a TIGHTEN of an already-held side OR a FILL of an empty
     one — so the lattice CONTINUOUSLY pulls each peer toward its true nearest
     ring neighbors, not merely filling empty sides. The superseded
     former-nearest demotes into the long-link pool automatically (the reserved
     slot is derived on demand from the live connection set). SPECULATIVE-STATE
     CEILING: the over-cap ceiling counts ESTABLISHED connections PLUS non-stale
     pending reservations (the speculative-state invariant below: "am I
     over-committed?" checks use speculative, not actual, state), which bounds
     concurrent over-cap acceptances to LATTICE_OVERMAX_SLACK per
     reservation-TTL window and stops a full node re-firing an accept plus
     NAT-traversal on every strictly-closer fresh-address request. This global
     speculative-count term is DISTINCT from and simpler than the dropped per-side
     F1 clause (which bounded concurrent over-cap FILLS to one per EMPTY side, a
     near-non-case since a node at max almost always has both ring sides
     populated). The SLACK budget is GLOBAL (counts all non-stale reservations,
     not just over-cap lattice ones), so on a node AT max unrelated in-flight
     handshakes can throttle tightening until they drain (bounded by the TTL;
     lattice discovery's finite re-checks may retry it). This only bites nodes genuinely at max (mostly
     busy gateways); a peer below max tightens via the under-cap path, which never
     consults this ceiling. A lattice-private budget is a possible future
     refinement. A second, independent bound: each admitted candidate that
     ESTABLISHES advances the per-side current-nearest, so the established sequence
     is strictly decreasing (a short records chain) and the absolute ceiling
     hard-bounds the ESTABLISHED set. The route-to-self discovery probe does
     not stop when both sides are filled (decaying toward tau_max), so a
     filled-but-loose edge keeps tightening, BUT it SLEEPS once both sides look
     tight (ring.rs LatticeProbeScheduler): a connected probe acceptor that is
     not the per-side nearest (ConnectionManager::record_lattice_probe_result)
     is a MISS for its side, and for the other side too when it lies farther
     out than that side's held nearest, recorded by the CONNECT driver for
     ClientConnectKind::LatticeProbe with the scheduler generation current at
     launch. A miss on each side in the current generation puts discovery to
     sleep until a per-side nearest distance changes (fill, tighten, loss, or
     widening) or a re-check starts a new generation. Re-checks are FINITE
     per lattice state, because each re-check of a tight lattice keeps a link
     (ring.rs lattice_probe_timing: 2h, 4h, 8h; after a failed hit, i.e. a
     closer peer found but not connected, 10 to 80 min, up to four times,
     not reset by lattice changes, then the re-check ladder). A miss is EVIDENCE, not proof: a failed
     hole punch, a near-terminus relay, or a recently-failed nearest peer, or
     one that rejected the request, can make a loose side look tight, which
     is why it re-checks and why acceptors that failed to connect are not
     misses (except at this peer's own max_connections, where our cap refuses
     every non-lattice acceptor). Probe acceptors are never DROPPED by the driver:
     the transport has no close message, so a dropped link stays dead on the
     far end until its idle timeout. Probing forever and keeping every result
     added a non-lattice link per probe (nothing prunes below max at low
     bandwidth), so degree crept with uptime (#5814). See
     connection_manager.rs and ring.rs.
  3. Compute Kleinberg gap score (small_world_rand::kleinberg_score):
     → Map all connection distances to log-space (1/d = uniform in log)
     → Score = min distance to nearest neighbor in log-space
     → Candidates filling the largest gap score highest
     → Candidates outside [D_MIN, D_MAX] score 0 (including Sybil-close peers)
     → Note: connection acceptance uses non-directional scoring because
       directional analysis during bootstrap has too few data points per side.
       Directional (CW/CCW) awareness is applied in steady-state topology
       management (swaps, pruning) via topology.rs.
  4. Below min_connections: probabilistic acceptance (soft filter)
     → Below KLEINBERG_FILTER_MIN_CONNECTIONS (3): always ACCEPT
     → Above that: sliding floor from 0.9 (at KLEINBERG_FILTER_MIN_CONNECTIONS) to 0.3 (at min_connections), accept_prob = floor + gap_score
     → Use ACTUAL open count, NOT speculative totals
  5. At/above min_connections: strict ConnectionEvaluator
     → Feed gap score into evaluator (accepts best candidate per window)

WHEN closing a connection:
  → MUST remove from connections_by_location
  → MUST remove from location_for_peer
  → MUST update connection count atomically
```

### Speculative State vs Actual State

```
Speculative state (pending reservations, in-flight operations) MUST be
treated differently from actual state (open connections, completed ops):

  - "Do I need more?" checks → use ACTUAL state only
    (e.g., open < min_connections)
  - "Am I over-committed?" checks → use speculative state
    (e.g., total_conn >= max_connections)

WHY: Speculative state inflates counts. A node with 8 open connections
and 2 pending reservations appears to have 11 connections, but only 8
are real. Using the inflated count for "need more?" decisions prevents
the node from reaching min_connections.

See: connection_manager.rs should_accept(), issue #3414
```

### Backoff Target Must Match Failure Cause

```
WHEN recording connection backoff:
  → The backoff target MUST reflect what actually failed

WRONG:
  // acquire_new returns None because WE have no routing candidates
  self.record_connection_failure(target_location, RoutingFailed);
  // This backs off the TARGET, but the target isn't at fault

CORRECT:
  // Only back off the target when the TARGET caused the failure
  // (timeout, rejection, NAT punch failed)
  // If the failure is local (no routing candidates), don't record backoff

WHY: Backing off a target for a local problem prevents connecting to it
later when local conditions improve (e.g., more connections acquired).

COROLLARY (under-min backoff escape, #4348 + #4362 refinement):
  A node still BELOW min_connections must not let the full escalating
  30s→600s location backoff trap it: its under-connection is by definition
  a local capacity problem, and a `Rejected`-stamped escalating backoff on
  a poorly-positioned node would park it permanently below min.

  This plays out differently on the two paths that consult location backoff:

  - MAINTENANCE loop (ring.rs connection_maintenance): IGNORES per-target
    location backoff entirely while under min, gated by
    should_respect_location_backoff() (honor backoff only at/above min).

  - CONNECT DRIVER retry path (operations/connect/op_ctx_task.rs, #4362):
    on a capacity `Rejected` while under min it does NOT ignore location
    backoff entirely — it stamps a SHORT, fixed, NON-escalating reject
    backoff (UNDER_MIN_REJECT_BACKOFF = 3s, time-bounded via TrackedBackoff::
    record_short_backoff, which never escalates the failure count and never
    shortens an already-longer escalated backoff). This is what provides
    storm safety on the driver path: skipping the backoff entirely (an
    earlier #4362 attempt) let under-min joiners re-probe every fast-tick
    and produced a ~12x terminus-rejection storm. The short fixed pause
    throttles the retry cadence without ramping toward the 600s trap, so the
    joiner keeps probing and the 2b widened re-route can find spare capacity.

  At/above min, BOTH paths honor the full escalating backoff (there a
  `Rejected` is a genuine "stop probing this region" signal). On the
  maintenance loop, storm safety under min is still the adaptive fast-tick
  backoff + max_concurrent cap (not location backoff).

See: ring.rs connection_maintenance + should_respect_location_backoff;
operations/connect/op_ctx_task.rs Rejected arm + ConnectionBackoff::
record_short_reject_backoff; issues #3414, #4348, #4362
```

### Routing Decisions

```
WHEN selecting next hop for message:
  1. Filter out: requester, visited peers, transient connections
  2. Use Router to select peer closest to target
  3. If HTL > 7: Consider random walk instead of greedy

WHEN routing fails (no peers):
  → Return RingError::EmptyRing
  → Do NOT panic or unwrap
```

### Routing Predictors (#4485)

```
ONE estimator routes: the hierarchical empirical-Bayes estimator
(router/hierarchical.rs). An EB-shrunk isotonic distance curve, then a
root > peer > (peer, band) hierarchy shrunk by evidence, with the forgetting
horizon chosen online. The legacy stack (Renegade, the fixed 50:50 blend, the
residual correction) was removed by #5681, after the hierarchical estimator had
been soaked on a gateway with FREENET_ROUTING_HIERARCHICAL=1 and shipped as the
default. The build WITHOUT the legacy stack has not itself been soaked: its
confirmation soak is pending and gates the release that carries it.
FREENET_ROUTING_HIERARCHICAL and FREENET_ROUTING_RESIDUAL_CORRECTION are
ignored, with a warning at startup when set.

The FAILURE stage chooses its forgetting horizon from a shorter menu
(FAILURE_HORIZONS_HOURS) than the timing stages (LOG_HORIZONS_HOURS), so a
failure burst is tracked faster, and it carries a CONTRACT-LEVEL TERM: a second
hierarchy, contract > (contract, peer), whose effect is subtracted from what the
peer levels learn (from OTHER peers only, so a peer's own failures never explain
themselves away) and added back to a forecast (from all present peers). It
exists because a failure on a contract nobody can serve was learned as evidence
about the peer that was asked, which raised that peer's forecasts for every
other contract (#5700, #5702). It is on unconditionally; there is no flag for it.

The ISOTONIC estimators (isotonic_estimator.rs) REMAIN, in four routing roles
(router.rs) plus two others:
  - the 50-event gate between distance-only and prediction-based routing
    (has_sufficient_routing_events reads the failure estimator's window)
  - below the gate, the "prefer untried peers" order: a peer with an entry in
    the failure estimator's per-peer EWMA map sorts after one without
    (within each group, by distance scaled by 1 + the peer's packet-loss
    cost, below)
  - the fallback for a TIMING stage without a hierarchical curve yet (timing
    stages need 30 samples; the failure stage is warm long before the gate
    opens), with the transfer-speed floor below
  - a peer the isotonic failure estimate rejects (no location) gets no
    prediction and sorts after every peer that has one
  - not routing: the dashboard's distance charts and the peer page's
    per-peer windows (IsotonicEstimator::points_for_peer: the scatter, and
    the reliability tile and request tabs, which count the failure window);
    and ConnectForwardEstimator (CONNECT) is an IsotonicEstimator of its own
Do not remove them without replacing every role.

PACKET LOSS (ring/link_quality.rs, #6663) is priced into routing on top of
the estimators. Each QUIC path's 2 s PathReport records its sent and lost
packets and smoothed RTT per peer into the node's LinkQuality table (keyed by
the peer's socket address, sized 16 entries per max_connections, at least
256; a Beta posterior with a 500-packet prior at 0.2% and a 15 min
half-life; a tick whose RTT is at least 1.5x the path's minimum plus 5 ms is
left out whether or not it lost packets, but never more than half of the
path's recent packets, so loss that always comes with a raised RTT (Wi-Fi,
cellular) still shows; that minimum is never forgotten, as for the
transport's loss gate; it cannot tell self-caused queue loss from loss
that comes with a raised RTT for other reasons, so it hides such loss on a path less than half
queued and counts part of a large transfer's own loss on a quiet path (see
link_quality.rs module docs); after an excluded tick, the next counted
tick's losses beyond its own sends are not counted; the maintenance tick
decays every entry with no sample since its last pass
(`LinkQuality::age_idle`, ring clock), so one whose path stopped reporting
fades with the half-life, and evicts by that ring time; transport timestamps
of different paths are never compared; a sample more than 10 s behind its own
entry's last is a restarted path clock, which clears that entry's verdict and
re-anchors it). Router::loss_cost adds, never excludes:
  - charged only above 2x the node's baseline (the median loss over its
    measured links, set by the maintenance tick via set_loss_baseline) and
    only with >= 1000 packets of evidence (LinkQuality::priced), so a peer
    measured clean costs exactly what an unmeasured one does
  - size from the Cubic loss-limited throughput thr(p) (RFC 8312 average
    window): with a learned speed v, S/min(v,thr(p)) - S/min(v,thr(p_ref))
    seconds on the SAME mean size S the transfer term uses (so S/v plus the
    charge never rises with v), uncapped; without one, the extra transfer
    time over p_ref on max(S, 64 KiB) divided by the response time (or RTT),
    capped at 1 (LOSS_COST_UNITLESS_CAP)
  - so routing ranks by `t + transfer + 3*t*p + loss_cost` past the gate,
    `3*p + loss_cost` without timing (loss weighs at most a third of a
    certain failure), and by distance * (1 + loss_cost) below the gate (a
    lossy peer goes behind clean peers at most 2x as far, never farther:
    GET and SUBSCRIBE have no strictly-closer filter, so an uncapped charge
    could route away from the contract's closest host). Past the gate no
    cost term is bounded by distance: the cost has no distance term, so
    loss, like response time and failure, can rank a farther peer first.
    link_loss_changed_picks_total counts every pick the charge changed,
    farther or not
  - counted per recorded decision: link_loss_priced_decisions_total (some
    candidate charged) and link_loss_changed_picks_total (the charge changed
    the first pick); link_loss_below_bar_links counts links measured but not
    yet at 1000 packets, so "no loss" can be told from "not enough evidence"
  - FREENET_ROUTING_LOSS_PRICING=0 switches routing's and topology's use of
    loss off (default on, fail-safe parse, WARN at startup when off or
    unrecognised); the table is still filled and reported
Topology reads the same table (LossView): links lossy for 10 min of observed
time (gaps over 10 s not counted) with losses in >= 3 distinct 2-minute
windows (a tick counts only from 100 packets sent and 3 lost; the windows
are forgotten once the latest is 10 min old), over 1% (exit 0.6%) and
over 2x the baseline, are preferred as the victim of a drop or swap topology
makes for its own reasons (never a protected nearest-neighbour edge). Loss
alone never starts a replacement: one aimed at the lossy peer's location
would usually reconnect to that same peer. link_loss_victims_total counts
only the choices the preference changed. With half or more of the measured
links lossy, or fewer than 4 measured, the loss is taken as this node's own
link and no link is preferred. A link with no sample for 10 min of ring
time (plus up to one maintenance tick) has no verdict. Windows count only
in order (a late sample stamped in an earlier window adds none). Eviction
from the table is by ring time without a sample, then least evidence.

WHEN touching the router:
  → router/golden_replay.rs pins routing decisions bit for bit to the last
    build that routed with the legacy stack still present (origin/main
    46bf2002f, flag on; first generated on the soaked d9fa29522 and
    regenerated once for #5702, see its module doc). Keep it green.
    Regenerate its golden files ONLY on a shipped or soaked build and for a
    change you can attribute number by number, never to make it pass.
  → The two known divergences from that build:
    (1) a timing stage holding 10-29 samples no longer blends Renegade into
        its isotonic fallback. Pinned by
        a_cold_timing_stage_falls_back_to_the_isotonic_estimate_alone.
    (2) the isotonic transfer-speed estimate routing uses is floored at
        DEGENERATE_SPEED_FLOOR_BPS (1e-6 B/s, tiny so a floored peer still sorts
        after every working one), a lower bound on EVERY estimate
        (`raw.max(floor)`), where the reference build priced a zero estimate
        at the f64::MAX/2 sentinel. The floor must stay ONE value for every
        candidate: a floor relative to the curve at each candidate's own
        distance reordered peers across distances (the curve falls with
        distance, the additive per-peer adjustment does not), and one relative
        to the curve's minimum tied real estimates. Since #6643 the fit holds
        its far edge instead of extrapolating to zero (transfer-speed
        estimators only), so the floor no longer backstops the curve itself;
        it stays for the per-peer adjustment path, where curve plus an
        additive adjustment can still be non-positive. Pinned by
        a_degenerate_isotonic_transfer_speed_is_floored and the
        a_floored_transfer_speed_* ranking tests; golden_replay skips the
        decisions it changes (golden/degenerate.txt). A floored peer sorts
        last, so while the transfer stage is cold (or the fallback switch is
        on) it is offered almost no new transfers and its estimate is largely
        STICKY: it recovers when the hierarchical transfer stage warms (30
        transfers node-wide; never, with the switch on) or a refit re-anchors
        its adjustment. Same as main's sentinel, now written down.
    Both act only while a timing stage has no hierarchical curve (fewer than
    30 samples), but they reach golden_replay differently. (1) acts only at
    10-29 samples, the window golden_replay does NOT compare. (2) acts from
    the 5th transfer, when the isotonic transfer estimate first exists, so at
    5-9 transfers it acts INSIDE compared decisions; that is why
    golden/degenerate.txt exists. That cold period is not a startup
    curiosity: the router is rebuilt empty on every restart, and timed
    samples are about 4% of route events (payload transfers about 2%), so it
    recurs after every restart and lasts a long time. A confirmation soak
    must therefore include decisions made soon after a node restart, not only
    a long-running node.
  → Routing-behaviour guards cover BOTH paths through Training: History (a
    history-built router never feeds the hierarchical estimator, so it routes
    on the isotonic fallback) and WarmHierarchical (trained through add_event
    with a frozen clock; asserts every FAILURE probability, and every timing
    estimate the estimator supplies, came from the hierarchical estimate). Its
    timing stages warm only after 30 timed successes, so a guard whose
    property depends on timing must train that many and call
    assert_hierarchical_timing_decides. Where both paths agree bit for bit
    (all-success data), add a FALLBACK_STAGE_EVALUATIONS delta check. Give a
    new guard both modes.
  → The hierarchical estimator's time comes from the router's injected
    TimeSource, never the host wall clock. Ring wires ring.time_source, an
    InstantTimeSrc reading tokio's clock: it advances under a paused tokio
    runtime (direct sim runner) but NOT under hosting_time_source_override.
    Router-level tests inject a SharedMockTimeSource and advance it by hand.
  → Its peer tables are sized from max_connections (peer_capacity), evict
    LRU in batches, and export evictions — do not hard-code a peer cap
  → The peer page states what routing EXPECTS, from the lines it draws.
    Its prediction LINES are routing's own predictions
    (PeerRoutingSnapshot::curves: HierarchicalRouting::peer_curves once a
    timing stage is warm, else the isotonic estimate with its per-peer
    correction; empty before the 50-event gate and for a peer with no
    location), pinned against predict_routing_outcome by
    routing_curves_are_what_routing_predicts and
    a_cold_timing_stage_shows_the_estimate_routing_falls_back_to. Its "N×
    faster/slower than distance alone" is Router::expected_response_factor,
    the ratio of those two response-time lines at distance 0 (pinned by
    the_expected_factor_is_the_ratio_of_the_lines_at_distance_zero), NOT
    exp(offset): the lines are expected values, bound included, and a
    median would disagree with them. peer_offsets (the learned typical
    difference and its adopted weight) gates whether a reading is stated
    (weight >= 0.5) and places the failure dots in percentage points.
    Level::residual_steps repeats Level::residual's arithmetic for this and
    is pinned against it by residual_steps_match_the_residual_routing_reads.
    The response-time tile shows prediction_at_own_location. Per-peer
    eligible/chosen counts (PeerSelectionCounts) count only
    DecisionLog::Joinable decisions and halve (exactly; chosen is f64) when
    eligible reaches SELECTION_RECENT_DECISIONS
  → PAIRED VALUES, failure probability: the estimator returns TWO failure
    numbers per candidate and they are not interchangeable.
    failure_probability is clamped to [0, 1] and is what is REPORTED and
    RECORDED (RoutingPrediction, the dataset, telemetry, the dashboard);
    failure_ranking (hierarchical::ranking_failure_probability) is what the
    cost formula RANKS BY, and it keeps the order of the forecasts above 1 so
    that several peers clamped at 1 are not tied. They differ only above 1,
    and then by at most RANKING_OVERSHOOT_SLOPE per unit of overshoot. Below 0
    the ranking value is pinned at 0 deliberately: carrying the downward
    overshoot made the no-timing cost branch (failure * 3.0) negative for the
    healthiest peers, which the dashboard then printed as "N/A". Consequences to
    keep in mind: an offline tool CANNOT reproduce the router's order among
    candidates that all clamp, because the unbounded value is recorded
    nowhere; and recomputing expected_total_time from the recorded
    failure_probability reproduces it only to within the slope, and only for
    a peer with no packet-loss charge (loss_cost is in expected_total_time
    but is not in the recorded prediction, the dataset or telemetry).
  → Do NOT write that a contract-level change "cannot change which peer is
    picked". A quantity common to every candidate cannot reorder the
    candidates' failure PROBABILITIES, but routing ranks by
    `t + transfer + 3*t*p` (plus a per-peer `loss_cost`, which a contract
    term does not touch), so a common change of `d` moves candidate i's cost
    by `3*t_i*d`, which differs across candidates whose response times differ.
    See hierarchical.rs, "Contract term", and
    a_shared_contract_effect_reweights_peers_that_differ_in_response_time.
  → The contract term must export enough to tell "it worked and helped
    nothing" from "it never activated". _contract_estimable_refits is NECESSARY
    and not sufficient for that: the effect is also refused per query below the
    present-peer bar, and on the recorded soak most failures are on contracts
    that never reach it, so a node estimable at every refit that moves no
    forecast would read as active. The counters that answer the question are
    _contract_effects_applied and _contract_forecast_offsets; read
    _contract_tau2 beside _contract_qualifying_contracts, because a value
    resting on two contracts is otherwise indistinguishable from one resting on
    eighty, and beside _contract_den_below_two_refits, which counts the refits
    on which fewer than two contracts qualified so the term was off despite
    counting as estimable. Know what _contract_effects_applied does NOT cover:
    it counts the LIVE learn path only, and only where the explaining bound
    left a non-zero adjustment, so it is not a total of every residual the term
    has moved (the per-refit re-adjustment of the whole window is counted
    nowhere). Do NOT quote _contract_estimable_refits on its own as the term's
    activity: on the recorded streams 595 of 796 refits were estimable but the
    term could act on only 285 of them (158 with fewer than two qualifying
    contracts, a further 152 with tau2_contract computing to exactly zero), so
    the estimable count reads as "working everywhere" and overstates by 2x.
    A related property of the estimator, measured 2026-09-18: a contract whose
    peers DISAGREE sharply contributes its spread to tau2_peer rather than
    tau2_contract, so the term is silent on it unless other contracts supply
    the between-contract variance. That is a different gate from the
    present-peer bar and compounds with it. All of these reach the snapshot
    and the dashboard's /routing page (Diagnostics); the OTLP body carries the ones a fleet-wide
    question needs (_effects_applied, _forecast_offsets, _estimable_refits,
    _qualifying_contracts, _floor_bound_refits, _contracts, _tau2) and NOT the
    saturation gauges or _den_below_two_refits, which are dashboard-only by
    choice and listed as such on the telemetry pin (telemetry.rs is
    hand-mirrored: a new RouterSnapshotInfo field is invisible to the collector
    unless added there). Do not add a mechanism whose activation nothing
    reports, and do not mistake "the mechanism could act" for "the mechanism
    acted".

EMERGENCY FALLBACK: FREENET_ROUTING_FALLBACK_ISOTONIC=1 (default off, fail-safe
parse) routes EVERY stage on the isotonic estimate with the per-peer EWMA, the
path a cold timing stage already takes. For use only if the hierarchical
estimator misbehaves in production; no release has routed on it as a whole;
WARN at startup when set (and when set to a value it does not recognise);
slated for removal once hierarchical is proven (#5792). Every node logs its mode once at
startup at INFO (router.rs routing_mode_line): grep `estimator: enabled
(default)` or `estimator: disabled via`, never the bare prefix.
Pinned by the_isotonic_fallback_switch_routes_every_stage_on_the_isotonic_estimate;
golden_replay runs with it unset. FREENET_ROUTING_LEGACY_LABELS (#5653) still
restores the pre-#5657 failure labels, a label switch, not an estimator one.
The routing dataset's candidate log (FREENET_ROUTING_DATASET_CANDIDATES) records
the isotonic fallback as its `legacy` model; use a rate of 0.01 or less until
its capture cost is re-measured without Renegade (router/dataset.rs "Cost").

HOW THE PROMOTION WAS DECIDED (the method to reuse for a future estimator),
both parts on data collected after #5653 (failure labels) was deployed:
  (a) OFFLINE, on the routing dataset (FREENET_ROUTING_DATASET), gated by
      /home/ian/code/tmp/routing-soak-gate/PLAN-v2.md (2026-09-17, approved by
      Ian), which superseded a Brier-first gate: M1 within-contract RANKING
      (delta C-index, non-inferiority margin -0.05; it cannot resolve on the
      recorded data at that margin, so it was REPORTED), M2 dead-contract
      POLLUTION (excess forecast on successes of recently storm-tainted peers),
      and M3 failure Brier only as a non-inferiority check (CI upper bound at
      most 1.10). The Brier-first gate weighted contract-level calibration on
      failed relayed GETs heavily, which affects candidate ORDERING only
      indirectly. Two blind spots to keep in view: the gate scores the
      recorded CLAMPED forecast, so it cannot see the ranking value above, and
      M2 scores only forecasts too high on successes, so an over-correction
      reads as an improvement. Route lines record only the chosen peer;
      FREENET_ROUTING_DATASET_CANDIDATES adds a `decision` line per routing
      decision for ranking comparisons over the candidates the ACTING model
      chose among (no exploration, so an unselected peer's outcome is
      unobserved; the by-value join is biased in the two directions the
      router/dataset.rs module doc "Joining" names).
  (b) ON-FIELD CROSSOVER between the two nova gateways, swapping which one
      runs the candidate halfway through the window, compared WITHIN each
      gateway (GET success rate, latency, chosen-peer failure rate). The
      gateways differ in connection population, so a one-gateway-per-arm
      comparison is confounded by gateway identity.
Live instruments on the snapshot and dashboard: failure_skill_hierarchical,
response/transfer_time_rmse_secs_* (hierarchical vs the isotonic fallback,
paired, each error clipped to 10x its own outcome with a 1 ms floor, forgotten
over 24h; the clip is one-sided and favours the higher forecast), and
hierarchical_*_log_shape (the lognormal assumption behind E[T]).
```

## State Consistency Invariants

### Cross-Validation of Related Data Structures

```
connections_by_location and the transport connection set MUST be
periodically cross-validated. They can drift apart when failure
paths skip cleanup.

WHEN removing a connection (any failure path):
  → MUST clean up location_for_peer
  → MUST clean up connections_by_location
  → MUST clean up any pending operation state
  → Missing any of these creates orphaned entries that block future operations

WHEN exchanging peer lists in sync protocols (e.g., interest sync):
  → MUST filter out peers not currently in the live connection set
  → Stale peer entries cause operations to be sent to dead nodes

WHEN summarizing contracts in the InterestSync heartbeat handlers
(handle_interest_sync_message: Interests / InterestsDigest / InterestsRequest /
Summaries / SummaryDigests / SummaryRequest / ChangeInterests, including the
shared handle_peer_interests_hashes helper):
  → ONLY call get_contract_summary for contracts we host OR actively serve
    AND for which we actually hold state:
    (is_hosting_contract || contract_in_use) && contract_state_present — go
    through summary_if_hosted_or_in_use, never a bare get_contract_summary. The
    same composed predicate gates the broadcast path
    (should_broadcast_contract, broadcast_queue.rs).
  → A node carries phantom peer-interest in contracts it neither hosts nor
    serves (placement-migration after-effect, #4404). Summarizing those issues a
    GetSummaryQuery round-trip on the serial contract_handling loop that returns
    "state not found" every heartbeat — the #4473/#4145 summarize storm
    (~40/sec vs <10 real updates/hr) that wedged gateways. The ResyncRequest arm
    is exempt: it is state-gated and not heartbeat-driven.
  → #4610: the (is_hosting || in_use) gate ALONE is NOT sufficient. The inbound
    SUBSCRIBE / placement path marks a contract is_hosting/in_use WITHOUT
    its state ever being fetched/stored, so phantom (interested-but-stateless)
    contracts still passed and re-drove the storm (~70-80/sec on 0.2.84/0.2.85).
    contract_state_present (a cheap on-disk STATE-store existence check, NOT the
    in-memory hosting cache) is the term that excludes them. It MUST read the
    state store so an evicted-but-on-disk contract (state present, not in the
    hosting cache, still in_use) keeps summarizing — keying on is_hosting_contract
    there would wrongly drop it.
  → #5212: `summary_if_hosted_or_in_use` returns a three-way
    `SummaryProbeOutcome` (`NotHeld` / `Available` / `ShedOrFailed`). Reply
    producers (`Interests`, `InterestsDigest`, `SummaryRequest`,
    `ChangeInterests`) MUST match exhaustively and omit `ShedOrFailed` entries
    rather than shipping `None` (which clears good cached summaries at
    neighbors), while still charging the `#5338` summarize budget and passing
    covered window positions to `record_summary_cursor`. Never call
    `into_local_summary()` in a reply producer.
  → A message off the wire enters through `receive_interest_sync_message`,
    which applies `InterestManager::admit_interest_message` before anything is
    copied or looked up. A new `InterestMessage` variant that carries a
    peer-supplied list needs its length limit there. Never clone the message.
  → Every summary a peer reports goes through `summary_over_bound` (contract
    cap, node-wide budget, per-peer share); one that is ours (a delivery, a
    digest match) has its own check in `upsert_peer_summary_bounded`. The
    totals are kept by `ContractPeers`, so change a record's summary only
    through it.
  → When only the node-wide budget refuses a summary, `make_room_for` clears
    summaries of peers that hold more than the writer would. A new path that
    stores a summary calls it first, with no `interested_peers` guard held.
  → `ChangeInterests` always records the interest, but sends a summary back
    only while `take_change_summary_token` allows it.
  → #4612 (root fix for the phantoms the #4610 gate only filters): the 30s
    recovery loop reconciles the downstream-driven in-use set against the
    state store (HostingManager::reconcile_phantom_in_use). A contract in_use
    via downstream subscribers with NO stored state gets a bounded one-shot
    repair fetch (sub-op GET; ≤ MAX_PHANTOM_REPAIRS_PER_INTERVAL per tick,
    one per contract per OPERATION_TTL cooldown). After
    MAX_PHANTOM_REPAIR_ATTEMPTS failures the sweep STOPS FETCHING for that
    contract. The #4770 CYCLING Drop stays neutralized (SUBSCRIBE-retirement step
    10 §1c) — with register-after-state a genuine phantom is unrepresentable, so
    an immediate drop would only churn (an eviction teardown re-registers →
    register/drop cycling). BUT the exemption is time-bounded (see "Cleanup
    Exemptions Must Be Bounded" below): a phantom whose downstream keeps
    RENEWING never hits the Fix-6 downstream-expiry prune, so once it is older
    than PHANTOM_ABSOLUTE_MAX_AGE (4 × SUBSCRIPTION_LEASE_DURATION ≈ 32 min) the
    sweep emits PhantomRepair::Drop (drop_phantom_downstream + interest decrement
    + collapse). That absolute-age drop is SAFE and NON-CYCLING (review Fix C):
    unlike the original #4770 Drop, a re-registration must go through
    finalize_host_subscribe (fetch-first), which registers NOTHING while the state
    stays unfetchable, so the phantom cannot re-form. Below the age bound the
    Fetch sweep survives as a rollout net for phantoms left by pre-upgrade peers.
  → step 10 §1b (register-after-state) closes the phantom at the SOURCE,
    superseding the earlier "repair-or-drop, never skip register" guidance: a
    peer forwarding a SUBSCRIBE (or a subscribe=true GET) now fetches the body
    FIRST (finalize_host_subscribe / cache-then-register) and registers the
    downstream ONLY once it holds state, becoming a real host. On fetch-fail it
    registers NOTHING (no phantom) and the chain heals on the next renewal. The
    downstream map is still load-bearing for UPDATE forwarding through chain
    hops; the fix is fetch-then-register, not never-register and not
    repair-or-drop.
  → admit-before-register: the downstream subscriber is registered only for a
    contract that is in the hosting cache. finalize_host_subscribe fetches,
    admits (ensure_subscribed_contract_hosted, which returns the pending
    formation or an UnadmittedCause: lane overload, cannot host, evicted, no room),
    then registers; the registration itself re-checks hosting under the
    hosting-cache lock that eviction takes (add_downstream_subscriber_if_hosted),
    so a contract evicted since admission gains no subscriber. A refused
    admission registers nothing. A requester not answered yet gets the
    fetch-failure answer; one behind a forwarded SUBSCRIBE already has
    Subscribed. Either way its next renewal retries; after a no-room decline
    that renewal gets NotFound before anything is forwarded, for as long as the
    size is remembered (has_room_for_remote_host, a lease plus a renewal
    interval), so it tries another peer. A local-hit SUBSCRIBE
    requires state AND code (has_contract_for_relay treats state without code
    as Missing and the request routes onward). The relay GET paths register a subscribe=true
    requester through the same hosted-only call, after the hosting step; that
    check is on hosting, not code. Never add a downstream subscriber through
    ring.add_downstream_subscriber (test-only); pins in subscribe/tests.rs and
    the GET and subscribe drivers forbid it.
  → hold-until-registered: finalize_host_subscribe (the forwarded and recovery
    SUBSCRIBE paths) takes ring.hold_for_subscriber before it fetches and drops
    it once the registration has run. Until then eviction ranks the contract as
    downstream-subscribed (eviction_tier in hosting/cache.rs), so a node at its
    Tier-0 limit does not evict it in the gap, when the requester of a forwarded
    SUBSCRIBE has already been told Subscribed. At most 512 contracts are
    protected at once, each for at most 5 s from the first of the overlapping
    SUBSCRIBEs for it (later ones do not extend it); past the cap there is no
    hold and the contract can be evicted. A hold is not demand: it changes no
    subscriber count and never makes a contract contract_in_use. Inside the
    hosting cache, rank a contract with eviction_tier, never with
    SubscriptionTier::from_counts, except to decide whether a victim had
    subscriptions to tear down (evict_victims). Not covered: a local-hit
    SUBSCRIBE, which registers before it replies and otherwise routes onward,
    and a relayed GET with subscribe=true, which has the same gap (clients'
    GETs no longer set the flag on the wire).
  → in_use_unhosted_contracts (router snapshot and OTLP) gauges contracts with a
    downstream subscriber that are not in the hosting cache, and
    subscribe_unadmitted_{overload,cannot_host,evicted,no_room}_total count
    requests that ended unregistered (no_room: only a contract with subscribers
    could have made room, see AdmissionPolicy::RemoteDemand). The gauge should read 0; a persistent
    non-zero value means a registration path bypassed admission.
  → a local-hit SUBSCRIBE reaches no upstream, so it must not extend a live
    lease that the renewal gate (reconcile_wants_renewal) wants renewed toward
    the key (register_host, #5892): each downstream renewal would keep it from
    ever coming due, and our registration upstream would lapse. A host the gate
    refuses is extended, since the loop will not renew it.
    contracts_needing_renewal also returns a hosted contract with a live
    downstream lease and no live lease of our own. Known limit: a local hit on
    a host with no lease installs a full one, so if the re-root is skipped too
    the upstream link can stay missing until that lease nears expiry (~6 min).
    That lease is ordinary even if the one that expired was provisional (#2524).
  → AdmissionPolicy::Unconditional may evict a subscribed contract, so use it
    only for this node's own demand (its clients, delegates and repairs) or a
    contract already in use here. Work done for a peer uses
    Ring::remote_demand_policy, or Offer when it merely passes through; a sub-op
    GET made for a peer passes DemandOrigin::RemoteSubOp. A related-contract
    fetch says whose demand it is with related_fetch::FetchDemand, apart from
    the slot class: this node's own for its clients, delegates and repairs and
    for a contract a local client is subscribed to, a peer's otherwise (a
    downstream subscriber does not make it our own). A declined relay must
    say so (NotFound, or the PUT overload cause), never report success.
  → subscription_leases_lapsed_total and subscription_renewals_deferred_total
    (router snapshot and OTLP, #5564) count leases that expired while a client
    or a strictly farther downstream still needed them, and eligible renewals a
    tick left for the next one. Rising together, the batch is too small: either
    the per-tick cap (Ring::MAX_RECOVERY_ATTEMPTS_PER_INTERVAL) is too low, or
    the event loop is congested and cut it (WARN "Notification channel"), in
    which case do NOT raise the cap. Lapses alone: renewals fail, find no other
    host, or the node is disconnected.
```

### Cleanup Exemptions Must Be Bounded

```
Any condition that exempts an entry from garbage collection
(is_transient, has_pending, etc.) MUST end by one of:
  1. A TTL, or an absolute age threshold that overrides it, OR
  2. A lifecycle event that always happens and that the entry cannot
     trigger or postpone itself, such as the owning connection closing.
     Check that every way the owner can end (clean close, error,
     dropped task) triggers it.

A condition the entry can renew for itself does not bound it.
A peer connection held open indefinitely is not yet bounded (#5922
bounded only unresponsive client WebSockets); an entry bounded only by
connection close inherits that gap, and should say so where it is
defined.

Unbounded exemptions create permanent GC blind spots.

WRONG:
  retain(|entry| !entry.is_zombie() || entry.is_transient)  // Transient = forever

CORRECT:
  retain(|entry| {
      let dominated_by_age = entry.age() > ABSOLUTE_ZOMBIE_THRESHOLD;
      (!entry.is_zombie() || entry.is_transient) && !dominated_by_age
  })
```

**Audit targets:**
- All `prune_connection` / `drop_connection` call sites — verify all related maps are cleaned up; live transport teardown routes through `prune_connection_for_teardown` (`connection_lifecycle.rs`), which delegates unpromoted transports (`!entry.promoted`) sitting over a pre-existing ghost to `Ring::prune_unpromoted_transport` so only the transport's own address-keyed state (dashboard, transient slot, readiness mark, silence record, tracked txs) is cleaned up while the ghost stays intact for `ghost_sweep` under its real key; lifecycle checks on an open transport must distinguish `is_in_ring_for_this_conn` (`entry.promoted && cm.is_in_ring_or_leaf`, so also true for a promoted leaf) from raw `cm.is_in_ring`, which does not see leaves; a leaf has no `connections_by_location` entry, and `ConnectionManager::prune_connection` removes it from the leaf table (`ring/leaves.rs`, #7074)
- `remove_ghost`, `release_failed_dial` and `replace_ring_entry_at` (`p2p_protoc/ghost_sweep.rs`, #6666, #6686) — the paths that remove a ring entry with no transport (`replace_ring_entry_at`, called from `handle_successful_connection` and `promote_existing_connection`, calls `prune_ghost` directly and skips the `GhostBlocker` checks by design because the arriving connection owns the address): verify `remove_ghost` still goes through `Ring::prune_connection` plus inline orphaned-transaction wake, unready broadcast, and peer-state forget; verify `replace_ring_entry_at` goes through `Ring::prune_replaced_ghost` (preserving the arriving transport's transient slot, dashboard entry, and per-address wire byte totals), wakes orphaned transactions inline, defers `became_unready` across promotion (suppressing a net-zero flap and flushing via `flush_deferred_ready_state` on refusal), and keeps the old key's neighbour state only when bound to an open transport elsewhere (`KeyBound`); and verify every path acts on the exact address only and every `GhostBlocker` still ends on its own
- All `retain()` / sweep loops: verify exemption conditions are bounded (TTL, absolute age, or a lifecycle event)
- `ConnectionManager` fields — verify each map has a documented cleanup owner

### Cross-DashMap Lock Discipline (`significant_drop_tightening` exception)

```
Some methods mutate a primary DashMap entry and then write to a SECOND
DashMap that mirrors that state (a reverse index, a hash index, etc.).
For those methods, the primary entry's shard guard MUST be held across
the secondary write.

This intentionally lifts the `significant_drop_tightening` clippy lint:
the guard is load-bearing for atomicity against a concurrent remover,
not for serializing unrelated callers. A blind `cargo clippy --fix` (or
agent applying the lint) will silently re-introduce a race.

WRONG (PR #4129 shape):
  let became = {
      let mut entry = self.primary.entry(key).or_default();
      entry.add_reason()
  };  // <-- guard dropped here
  self.secondary_index.insert(key);  // <-- racy: a concurrent remover
                                     //     can run `cleanup_if_no_reasons`
                                     //     between the drop and the insert,
                                     //     no-op-removing the not-yet-present
                                     //     secondary entry, then this insert
                                     //     leaks a zombie.

CORRECT (PR #4171 shape):
  let mut entry = self.primary.entry(key).or_default();
  let became = entry.add_reason();
  self.secondary_index.insert(key);  // <-- still under the primary guard
  drop(entry);                       // explicit for documentation only
  became
```

Concrete cases in this crate:
- `InterestManager::{register_peer_interest, register_local_hosting,
  add_local_client, add_downstream_subscriber, register_local_interest}`
  hold `interested_peers` or `local_interests` across
  `index_contract_hash` so a concurrent `remove_*` cannot run
  `cleanup_contract_if_no_interest` → `unindex_contract_hash` in the
  window between guard drop and indexing. See PR #4129 (introduced the
  race) and PR #4171 (restored the discipline).
- `Ring::take_client_interest` calls `InterestManager::add_local_client`
  while holding the ring's `client_subscriptions` entry guard, so the
  WebSocket clients' single interest refcount is taken only while a client
  is registered and cannot be handed back by the last client's removal
  before it is taken (#6685). The order is `client_subscriptions`, then the
  interest manager's maps; the interest manager never reaches back into the
  ring, so keep it that way. Client interest is held once per contract,
  never once per subscribe op: take it only through
  `subscribe::take_subscribe_interest` and release only what the ring hands
  back: `released_interests` (disconnect), `released_interest` (unsubscribe)
  and `client_interest_count` (eviction teardown,
  `teardown_evicted_in_use_contract`, which clears the hold with the clients).
  The take records the hold even when `add_local_client` returns false (the
  node was already interested): the refcount was still counted.

Audit grep when adding a new method that touches multiple DashMaps:
- Identify the primary map whose presence is the source of truth for
  interest/membership.
- Identify any secondary map that mirrors that state.
- Confirm the primary guard is held across the secondary write.
- Add an inline `// hold the X guard across Y to prevent the Z race`
  comment so a future clippy pass leaves a footprint when it tries to
  drop the guard.

CAVEAT — this rule only protects primary-origin removers (removers
that take the primary map's guard first, then touch the secondary).
A secondary-origin remover — one that starts from the secondary
index and works back to the primary — is NOT protected by this
discipline. Those need their own atomicity story: either share a
lock order with the add path, batch the primary-side updates under a
single guard, or use a reconciliation/two-phase remove protocol.

A secondary-origin remover that broke this way was
`InterestManager::remove_all_peer_interests` (issue #4174). Its old
shape removed the `peer_contracts[peer]` reverse entry up front, then
iterated a stale snapshot mutating `interested_peers` directly — a
concurrent `register_peer_interest` could re-create one side after the
snapshot, leaving a one-sided ghost. The fix (PR for #4174) does NOT
add a new atomicity primitive: it makes the secondary-origin remover
delegate each per-contract cleanup to the primary-origin remover
`remove_peer_interest`, which already holds the
`interested_peers[contract]` shard guard across its `peer_contracts`
update. So the safe pattern for a secondary-origin bulk remover is:
snapshot the secondary index (read-only, do NOT remove it up front),
then call the existing per-key primary-origin remover for each entry.
```

## Trigger-Action Rules

### BEFORE modifying ConnectionManager

```
1. Check: Will this affect connection counting?
   → Ensure atomic operations for connection counters
   → Test with concurrent connection attempts

2. Check: Does this touch location lookups?
   → BTreeMap operations must handle missing keys gracefully
   → Always use get() not index operator []
```

### BEFORE modifying Location

```
1. Check: Does this change hash function?
   → THIS BREAKS NETWORK COMPATIBILITY
   → Requires network-wide upgrade coordination
   → Document in CHANGELOG as BREAKING

2. Check: Does this affect distance calculation?
   → Must maintain circular distance property
   → distance(a, b) must equal distance(b, a)
```

### WHEN changing where CONNECT relays accept (operations/connect.rs)

```
Terminus acceptance is NOT what creates the small-world topology. The 1/d
distribution comes from target selection (log-distance gap targeting, see
topology.rs) and the Kleinberg gap score in should_accept (above).

Terminus acceptance only makes the acceptor land near the joiner's
desired_location, so the joiner's targeting takes effect:
  - can forward closer → forward (relays within NEAR_TERMINUS_DISTANCE of
    the target may also accept probabilistically)
  - terminus → accept if should_accept() allows, else route uphill
    (bounded by uphill_budget; should_accept rejects already-connected
    peers precisely to force this)
  - a relay that has already forwarded MUST NOT also accept at terminus
    (the double-accept bug)
  - address scope (#6378, ScopeFilter), at a relay with a PUBLIC own address
    (is_non_global_observed_ip classifies): a public joiner is routed only
    to neighbours seen on public addresses; a joiner seen on a private
    address is NEVER forwarded (under hairpin NAT its address is the
    router's, with a port only this relay's flow maps); a private joiner
    address that an upstream seen on a PUBLIC address filled in is refused
    before routing. A rejected PRIVATE joiner carries
    RejectReason::JoinerOutOfScope; a public joiner keeps the topology reason.
    Exception to "terminus near the target": a PRIVATE joiner makes THIS
    relay its terminus (accept if should_accept allows, else reject with
    JoinerOutOfScope); a PUBLIC joiner whose only closer neighbours are
    private makes it the terminus too: accept if should_accept allows, else
    route uphill over in-scope neighbours (topology reasons on reject).
    A relay without a public own address (LAN, loopback, every simulation)
    applies no scope rule.

WRONG: gateway/early relays accepting regardless of distance to the target.
WHY:   the connection lands wherever the request passed through, so the
       joiner's gap-targeted desired_location is ignored.
See: RelayState::handle_request in operations/connect.rs

EXCEPTION (#6247, #6735): a joiner no acceptor can reach or whose downstream
relays are all full. The FIRST hop (the joiner is its upstream and it holds a
transport at the joiner's address) takes the joiner itself, away from the
target, once the joiner has UNREACHABLE_JOINER_MIN_REPORTS (3) failure reports
within 10 minutes, counted across the joiner's transactions:
  - #6247 (`ConnectFailed`): only for ConnectFailed reports naming an acceptor
    whose answer this relay passed upstream, one report per answer
    (RelayedAcceptors, RelayState::accept_unreachable_joiner).
  - #6735 (`Rejected`): at most one report per failed transaction (when all
    retry hops and normal terminus acceptance are exhausted, right before
    sending Rejected upstream), only when at least one real (non-synthetic)
    downstream Rejected arrived, no Response was already relayed in that
    transaction, the request arrived with non-degenerate routing budgets
    (`ttl >= max_ttl.min(MIN_REJECTED_FALLBACK_TTL)` where
    `MIN_REJECTED_FALLBACK_TTL = 5` and `ttl >= 2`, plus
    `uphill_budget >= MIN_REJECTED_FALLBACK_UPHILL_BUDGET` = 4), and its
    incoming `visited` bloom filter was sparse
    (`<= MAX_REJECTED_FALLBACK_VISITED_BITS`, 40 bits: `own` + `gateway` + up
    to ~8 failed dials; this excludes both crafted dense filters and
    well-connected peers with `>= 10` connections in `initial_join_procedure`).
    Note: peers with 1..8 connections still in `initial_join_procedure` below
    `min_connections` can still reach an unconnected gateway with a sparse
    filter and cannot be distinguished from 0-connection joiners without an
    untrusted wire claim.
Any node can be a first hop; on a gateway it is the common case. Not counted
for a joiner that is already this node's ring peer (`location_for_peer` skips
maintenance `acquire_new` / `LatticeProbe` CONNECTs). Both paths share one
report table (1024 entries max, evicting the oldest entry of the largest
non-loopback source first with deterministic oldest-timestamp tie-breaking so
one port-cycling IP cannot evict honest reports) and one admission gate
(`ConnectionManager::should_accept_first_hop_fallback`, with per-cause counters
and logs): no topology filter, at most 3/4 of max_connections (open + pending),
at most 2 per source (IPv4 address or IPv6 /48; loopback exempt) both
live+pending AND admitted per 10-minute window (so one host cycling disconnects
cannot exhaust the global rate cap, and a real non-loopback CGNAT burst admits
at most 2 peers per IPv4 via this path), at most max_connections/10 total
admissions per 10 minutes (with `RepeatedRejected` capped at `(rate_cap / 2).max(1)`
so saturation traffic cannot starve `#6247` strict-NAT joiners), and operator
blocklist. Do not raise the report threshold without evidence that stranded
joiners produce more reports (the observed #6247 case produced about 5 before
its gateway dropped it), and do not widen this to non-first hops: most joiners
fail some punches or rejections and still connect elsewhere, which the rate
and fill bounds absorb.
```

## Common Patterns

### Peer Selection

```rust
// Get k best peers for a contract location
let peers = connection_manager.k_closest_potentially_hosting(
    contract_location,
    &visited_peers,  // Skip already visited
);
```

### Location Distance

```rust
// Distance on circular ring (handles wrap-around)
let distance = location_a.distance(&location_b);
// distance.as_f64() is always in [0.0, 0.5]
```

### Subscription Management

```rust
// Subscriptions are lease-based (8 min lease, 2 min renewal)
ring.subscribe(contract_key, subscriber_id)?;
// Background task handles expiry - don't manually expire
```

## Pitfalls to Avoid

```
DON'T: Use raw SocketAddr as peer identifier
WHY: Multiple peers can share IP (NAT), use PeerKeyLocation instead

DON'T: Assume connections_by_location has entry for a location
WHY: Peers disconnect; always use .get() and handle None

DON'T: Skip visited peer filtering in routing
WHY: Creates routing loops, wastes bandwidth

DON'T: Accept connections without checking should_accept()
WHY: Breaks topology optimization, may cause resource exhaustion
```

### Thresholds Must Derive From Configuration

```
WHEN introducing a connection count threshold or limit:
  → MUST derive from min_connections / max_connections, NOT hardcode a number
  → Hardcoded thresholds silently break when configuration changes

WRONG:
  const BOOTSTRAP_THRESHOLD: usize = 4;  // Assumes min_connections is small

CORRECT:
  let bootstrap_threshold = connection_manager.min_connections;

WHY: A hardcoded threshold of 4 caused a 9-month latent bug where nodes
plateaued far below min_connections=10+ because gateway-directed CONNECTs
stopped too early.

See: operations/connect.rs initial_join_procedure, issue #3414
```

## Testing Checklist

```
□ Test with 0 connections (cold start)
□ Test at min_connections boundary
□ Test at max_connections boundary
□ Test self-connection rejection
□ Test location calculation determinism
□ Test routing with visited peer filtering
```

## Documentation

- Architecture: `docs/architecture/ring/README.md`
- Location: `crates/core/src/ring/location.rs`
- ConnectionManager: `crates/core/src/ring/connection_manager.rs`
- Router: `crates/core/src/router.rs`
