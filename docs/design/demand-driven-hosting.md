# Demand-driven hosting and subscription

**Status: canonical design-intent doc for the demand-driven hosting/subscription model. Converged with Ian on 2026-07-01 and carrying the eviction, reads-as-demand, and SUBSCRIBE-retirement decisions settled through 2026-07-08. This is the WHY-and-HOW reference the invariants file points at; the code does not yet fully implement it (that is the redesign, tracked in the epic below). Where this doc and `.claude/rules/hosting-invariants.md` differ, the invariants file is newer and wins.**

- Tracker: [freenet/freenet-core#4642](https://github.com/freenet/freenet-core/issues/4642)
- Invariants (the short, load-bearing rules this doc explains): `.claude/rules/hosting-invariants.md`
- Sibling design doc for the already-shipped eviction/budget piece: `docs/design/hosting-eviction.md`
- Detailed build spec (mechanisms, constants, `file:line` cites): `docs/design/hosting-spec.md`

This document explains how contract hosting and subscription are *supposed* to work and, for each design choice, *why* it is that way rather than some plausible alternative. It is written for humans reviewing the design and for future agents who need to change hosting/subscription code without re-deriving the reasoning (or re-introducing a fixed bug). If you are about to touch hosting, placement, eviction, subscription, or the GET/PUT/SUBSCRIBE/UPDATE paths, read this and the invariants file first.

---

## 1. Core principle: hosting is demand-driven

A peer hosts a contract because **real demand routed to it**. "Real demand" is one of:

- a **local client** on that peer reading or subscribing to the contract,
- a **downstream subscriber** (another peer, farther from the contract's key, that has active demand of its own) routing a subscription through it, or
- a **routed GET or PUT** that passed through the peer: a real read or write is itself demand, so every hop on a GET/PUT route starts hosting the contract (every-hop placement).

The first two drive the **subscription chain** of sections 3–6; the third places an **every-hop copy** retained under the demand gauge of section 9. What a peer does **not** do is keep a copy **durable regardless of demand**: it does not retain a contract merely because it once forwarded a request, because a neighbor pushed it, or because it relayed traffic for it. The every-hop copy from a routed GET/PUT is held under that gauge (retained by its subscriber count and its GET/PUT recency, and the first thing evicted once it has neither), which is exactly what separates legitimate every-hop hosting from the durable relay-caching anti-pattern (section 9). Replication degree is not a tunable global constant; it emerges from where demand exists and how requests route.

*PUT stop rule (2026-11-27).* A PUT hop that the chain descended to stops only when no ready, non-transient, non-skipped connected peer is strictly closer to the key than itself (equal distance is not closer). If the router's cost-ranked pick is not closer but another such peer is, the router ranks only the strictly closer peers and the PUT continues to one of them. First-hop selection at the originator is unchanged. See `put_routing_should_terminate` in `crates/core/src/operations/put/op_ctx_task.rs`. A hop that is under-connected (fewer established ring connections than a third of the connectivity this node is configured to reach, `min(min_connections, max_connections)`, or not yet ready) never claims terminus via the stop rule: with few neighbours "none is closer" says nothing about the network, so it forwards to the router's pick (field data, n=124 PUTs, 2026-12: PUTs ending at peers with <= 8 connections were found 86.7% of the time, against 98.2% at 25+). The suppression is counted as `put_underconnected_forward_total`. A hop that stored the contract answers success upstream when its forward to the next hop is lost or the next hop is overloaded, whichever peer it went to (`put_forward_failure_finalizes_locally`); a contract-side rejection from the next hop still goes upstream as an error.

### There is no "relay" category

This is the single most important framing point, and it is easy to lose. A peer either **hosts** a contract (it holds the state, is subscribed, and stays fresh in the update mesh) or it **does not**. Forwarding a request one hop closer to the contract's key is just **routing**. It is not a persistent role, not a category, not a state a peer can be "stuck" in.

The current code is full of `relay` naming (`drive_relay_subscribe`, `relay_subscribe_does_not_install_lease`, "a relay is not itself a subscriber" comments, hundreds of occurrences under `operations/`). Read all of it as a **fossil**. It is the residue of the "hollow relay" firefight described in section 9, and it is being removed. When you see `relay` in the code, translate it in your head to either "a peer forwarding a request (routing)" or "the legacy hollow-relay that piece D deletes." Do not treat relaying as a design concept, and do not name new code `relay`.

**Why insist on this?** Every past hosting bug traces back to a copy that exists for a reason other than demand: a cache left on a return path, a contract pushed toward a key because someone held it, a subscription record that outlived the interest that created it. Collapsing the ontology to "hosting or not, driven only by demand" removes the categories where those phantom copies used to hide.

---

## 2. Consistency and the update model

### No authoritative copy

There is no primary, no leader, no authoritative replica. Every copy of a contract's state is equal. Contract state is an **idempotent commutative monoid**: updates are merged with an operation that is associative, commutative, and idempotent, so any set of updates applied in any order — including redundant re-application of the same update — converges to the same state. Mergeability is a requirement the contract model places on contract authors, not an assumption the network makes and hopes holds.

**Why no authority?** An authoritative copy would need a fixed home, a way to elect or locate that home, and a way to recover it after the hosting peer churns out. All three are expensive and fragile in a peer-to-peer network with constant membership change. An idempotent commutative merge sidesteps the whole problem: correctness no longer depends on *which* copy you talk to, *what order* updates arrive in, or *whether* an update is delivered more than once. Peers near the contract's key location host it more often, but only because requests route toward the key (gravity), not because those peers hold any special status.

### Updates propagate by proximity

Any two peers that are **connected** and **both host the same contract** automatically exchange that contract's updates. That is the entire propagation rule. There is no separate "forward this update to my list of registered subscribers" step.

It follows that a contract's **update mesh is just the connected sub-graph of the peers that host it**. An update injected anywhere in that sub-graph floods to every peer in it (merging commutatively at each hop) and converges.

**Why proximity rather than an explicit subscriber list?** An explicit forwarding list is a second source of truth that has to be kept in sync with the actual set of hosts. Every past subscription bug was some version of "the forwarding list and the real hosting state disagreed": a subscriber that stopped hosting but stayed on someone's list, or a host that never got added to the list and silently went stale. Deriving propagation directly from "are we connected and do we both host it" removes that second source of truth. There is nothing to get out of sync.

### The consequence for a lone reader

A peer that holds a contract's state but is **not connected to any other host** is isolated from the update mesh. It receives no updates, so its copy silently goes stale and becomes useless (worse than useless, if it answers reads with stale state). This is the crucial constraint that motivates subscription: to stay fresh, a peer must not merely hold the state, it must be **connected into the mesh**.

---

## 3. What a subscription is for

Put the last two points together. For a client's peer to serve a contract correctly it must satisfy **both** conditions:

1. it **hosts** the contract (holds the state, so it can answer reads locally), and
2. it is **in the update mesh** (connected, transitively, to at least one other host, so its state stays current).

If the client's peer hosts the contract but none of its neighbors host it, condition 2 fails: it is an island, and it goes stale.

So the job of a **SUBSCRIBE** is to build a **connected path of co-hosts** from the client's peer toward the contract's key, where every peer on the path hosts the contract, until the path joins the existing update mesh. Concretely, a subscribe routes toward the key; each hop it passes through becomes a real host (it fetches the state if it does not have it, calls `ring.subscribe`, and advertises via `announce_contract_hosted`); the walk stops when it reaches a peer that is already a host (already in the mesh) or reaches the key region. After the path exists, **proximity (section 2) handles all further update propagation for free**, because there is no ongoing "push updates down the chain" machinery: adjacent path peers are connected co-hosts and therefore already exchange updates automatically.

**Why build a chain of real hosts instead of a chain of lightweight forwarders?** Because a forwarder that does not host cannot stay fresh and cannot answer reads, which makes it a dead end for both GET and update propagation. That dead-end pattern (the "hollow relay") is exactly the production failure section 9 recounts. In this model there is no lightweight middle tier: every peer on a live subscription path is a first-class host and a first-class member of the update mesh.

---

## 4. Upstream is computed, not stored

Every hosting peer has, for each contract it hosts, an **upstream**: the direction of the contract's key. The upstream is defined as

> among this peer's connected neighbors that host the contract and are **strictly closer to the contract's key** than this peer is, the upstream is the one **closest to the contract's key** (the most keyward such neighbor).

The word "closest" here means closest *to the contract's key*, not closest to this peer: of all the eligible neighbors (connected hosts that are more keyward than you), your upstream is the single most keyward one, the next real host on the path toward the key.

It is **computed from current state** every time it is needed, from two inputs the peer already has: the neighbor-hosting advertisements it has collected (which of my connected neighbors host this contract), and ring distance (how far each of us is from the contract's key). It is **not** a flag written down when the subscription first formed.

**Why computed rather than stored?** Two reasons, and they are the load-bearing part of the whole design.

1. **A derived-from-current-state property is self-correcting; a formation flag rots.** If "who is my upstream" is recomputed from the live set of hosting neighbors, then when the network changes (a neighbor churns out, a host closer to the contract's key appears), the answer updates itself the next time it is read. A flag set at formation time records a fact about a network that may no longer exist. After enough churn, a stored-upstream/stored-downstream scheme drifts into states where two peers each believe the other is downstream of them, a reciprocal inconsistency with no ground truth to correct it. That mutual belief is precisely the self-perpetuation loop section 7 exists to prevent.

2. **"Strictly closer" is a total order, so the upstream relation is acyclic by construction.** Distance-to-key is a total order over peers (ties broken as in section 6). "My upstream is strictly closer to the key than me" therefore means the upstream relation only ever points in the direction of decreasing distance. You cannot build a cycle out of strictly-decreasing steps. A mutual-upstream cycle, the pathological "A keeps B alive, B keeps A alive, forever, with no real demand," is **structurally impossible**. A formation flag gives you no such guarantee: nothing stops two peers from recording each other.

This is why the doc keeps saying *computed* upstream and *strict distance*: those two properties are what make the maintenance mechanism in the next section safe.

---

## 5. Renewal: the single maintenance primitive

A hosting peer keeps its place in the chain by periodically sending a **subscribe renewal** to its (computed) upstream. That single act is the only maintenance mechanism, and three important behaviors fall out of it without any additional machinery.

### 5a. Renewal is gated by demand

A peer sends renewals toward its upstream **only while it is itself `contract_in_use`**, where `contract_in_use` means: it has a local client interested in the contract, **or** it has a registered downstream subscriber (a peer strictly farther from the key than itself), **or** it has recent **real GET/PUT access** (a genuine client read or write that routed through it; automatic renewal traffic does not count). This is the *same* predicate that decides whether the peer keeps hosting (section 6): one condition drives both. A read-only or PUT-only contract that is never subscribed (the River UI container and the web/UI container contracts) is therefore kept renewed by its GET/PUT recency alone, and does not fall out of the mesh for lack of a subscription, consistent with invariant 3.

When a peer's demand dries up (its client leaves, its last downstream lapses, and its GET/PUT recency ages out), it stops renewing. Its registration at the upstream then lapses on its own (downstream registrations lease-expire, see section 6). That removes one unit of demand from the upstream, which may in turn cause the upstream to fall out of `contract_in_use`, stop renewing, and lapse at *its* upstream. The effect **propagates inward toward the key**, collapsing exactly the part of the chain that no longer has demand behind it.

**Why gate renewal on demand?** This is the fix for the storm failure mode (section 7). If leases renew unconditionally, the number of live subscriptions grows with the amount of state a peer has ever cached and never shrinks, because nothing ever stops renewing. Gating renewal on active interest makes the live-subscription count track **active demand**, not accumulated cache. Idle contracts stop being renewed, their chains collapse, and they evaporate, which is the intended behavior for zero-demand contracts per invariant 3 and the "idle-persistence" anti-pattern.

### 5b. Renewal re-targets automatically (re-rooting)

Renewals always go to the **current computed upstream** (section 4). So when the network changes, a host closer to the contract's key appears or the current upstream disconnects, the peer's computed upstream changes, and its very next renewal simply goes to the new upstream instead. The old upstream, no longer receiving renewals from this peer, lets the registration lapse (and if this peer was its only downstream and it has no client of its own, the old upstream collapses per section 6).

**Re-rooting is therefore not a separate operation.** It is just the renewal stream following the computed upstream as that computation changes. Registering as the *new* upstream's downstream is nothing special either: it is simply the first renewal this peer sends to it. There is no distinct "migrate subscription" code path to get wrong.

**Why fold re-rooting into renewal instead of building a dedicated migration mechanism?** Because a dedicated mechanism is a second place where the chain's shape is decided, and it would have to agree with the computed-upstream logic in every corner case. Making re-rooting a consequence of "renew toward whoever the current upstream is" means there is only one rule, and it is self-consistent by definition.

### 5c. The frontier (boundary) case

A peer with active demand but **no connected co-host strictly closer to the key** has no upstream to renew toward. It sits at the frontier of the mesh. Instead of renewing, it **routes a fresh subscribe toward the key** to establish a link into (or extend) the mesh. This is how a chain first reaches toward the key, and how a stranded sub-tree re-attaches after its upstream vanishes. Piece F (section 9) makes this event-driven: the peer reacts to detecting the upstream's disappearance rather than waiting for a lease timer, so the window of staleness is short. Section 5d refines this: a peer with no upstream is in one of two structurally different situations, a genuine keyward terminus or a stranded host that must re-root, and the correct response differs between them.

### 5d. Boundary cases: no valid upstream

A peer can end up with no computed upstream (section 4) for two structurally different reasons. Both are handled, neither is a stuck state, and the distinction matters because the right response is different.

**(a) The keyward terminus (local root).** A peer that hosts the contract but has **no connected peers closer to the contract's key** is the root of its chain (of its local mesh component). It has no upstream, and that is **correct, not a stuck state**: it is the keyward end of everything it can see, so there is simply nothing more keyward to renew toward. It is *not* the case-(b) frontier that must re-subscribe, because there is no connected peer closer to the contract's key to route a subscribe through. It keeps hosting exactly as the stop-hosting rule (section 6) dictates: while it has a **local client**, a **downstream** (a connected co-host farther from the contract's key that depends on it), or recent **real GET/PUT access**. If that demand vanishes it stops hosting like any other peer, and the contract evaporates from it. Being keyward-most is not itself demand; nothing special keeps a root alive.

*Caveat (why "no closer peers" is a local statement).* "No closer connected peers" is relative to this peer's own connection set. A genuinely-closer peer that also hosts the contract but that this peer is **not connected to** forms a **separate mesh component**. The two components reconcile when they become connected, via the contract's commutative merge (piece G, section 9). That is a topology concern (get the components connected), not a hosting-design gap: once connectivity exists, the merge folds the divergent copies order-independently and losslessly.

**(b) The stranded / mis-rooted host (re-rooting).** A peer that hosts the contract and **does** have connected peers closer to the contract's key, but **none of those closer peers host it**. This is typically produced by churn: the near-key hosts dropped out, leaving this peer as the keyward-most survivor of what used to be a longer chain. Its computed upstream is empty not because it is the true terminus but because the hosts that used to be its upstream are gone. If the peer still has demand, this triggers **re-rooting**.

The mechanism is the same primitive as section 5c: with demand, the peer routes a fresh **SUBSCRIBE** toward the contract's key. The closest-to-the-key peer the subscribe reaches, call it **C**, receives the demand and becomes a host, so C is now this peer's upstream and the chain toward the key is re-established. The process recurses: C, now a fresh host, either reaches a terminus of its own (case (a)) or joins an already-existing keyward mesh, and the chain is whole again.

The point worth stating explicitly is **how C gets the state**. C bootstraps its copy **backward** from the stranded holder using the ordinary, direction-agnostic summary/delta sync that any two connecting co-hosts run: C sends its (empty) state summary, and the holder returns the full state as a delta. The commutative-monoid state and the summary sync **do not care that the holder is farther from the contract's key than C**, so re-rooting needs **no bespoke "push state keyward" path**; it is just the normal sync running in whichever direction demand happens to require. (This is the same reason there is no authoritative-copy problem: state flows to wherever a host needs it, independent of key-distance.)

One freshness guard: C hosts (joins the mesh) but **must not serve reads until it has synced**. This is exactly invariant 1's single permitted transient, "state in flight during a GET or resync": a just-joined host is briefly not-yet-fresh and must not answer reads until it is, or it would reintroduce the stale-read failure invariant 1 exists to forbid.

**Why this is not the placement-push anti-pattern.** Re-rooting is **demand-gated**. It fires because real demand (a local client or a downstream on the stranded holder) needs the contract kept fresh, and it works by a SUBSCRIBE/pull toward the key, not by a peer pushing a contract outward because it happens to hold one. That demand-gating is precisely the line between this legitimate recovery and the holding-driven placement-push anti-pattern the invariants forbid (section 9): the same keyward movement of state, but the opposite trigger.

*Implementation note (#5846).* As built, C is the FIRST hop of the stranded host's subscribe, the one hop connected to it and so the only peer that can become its computed upstream (§4). C bootstraps with a GET pinned to the stranded host rather than the summary/delta sync described above: C must hold the state before it answers `Subscribed` (it must not claim to host what it cannot serve), and that answer carries the contract key, which only the fetched contract supplies. It happens when C's onward search came back empty (no candidate, or every peer C asked answered a clean NotFound) and the requester is a connected peer that advertises hosting the contract and is strictly farther from the key. C then answers `Subscribed` and becomes the requester's upstream. A deeper hop's requester does not advertise the contract, so one request makes at most one new host. The new host then has demand of its own and re-roots the same way, which is the recursion above. Receiving-side limits bound it: token buckets per requester, per contract and node-wide; at most two fetches in flight, one per requester and one per contract, each cancelled after 120 s; and a pair whose fetch failed (the deadline, or the state not stored or not served) is not fetched again for ten minutes, since cancelling does not stop the sender and a retry would repeat the upload for the same result. Two accepted residuals: the advertisement is the requester's own unverified claim (bounded by those limits, and no more than the same peer could place with a PUT followed by a SUBSCRIBE); and a NotFound from deeper in the search can hide a timeout or HTL exhaustion, so C can occasionally host next to an unseen mesh component, the §5d(a) situation the commutative merge resolves once they connect. Fetching before answering upstream is a deliberate exception to the relay rule of forwarding first. It does not stack across a chain, because only one hop recovers. Code: `operations::subscribe::op_ctx_task::recover_from_stranded_requester` and `ring::stranded_recovery`.

**Degradation, no deadlock.** There is no deadlock and no separate admission gate to refuse the subscribe. A peer closer to the key that the subscribe reaches simply takes it and lets it compete in the single eviction (piece A, section 9), evicting its own lowest-ranked contract if it is over budget (a fewest-subscriber arrival that nothing outranks is the one dropped, an emergent refusal rather than an explicit NACK). Where routing cannot reach an ideal closer host (the ~5-9% near-miss floor), the peer simply remains a **valid stranded host serving its own mesh component** until a closer peer can take it, with terminal-advertisement consult (piece C, section 9) keeping the contract findable in the meantime. The worst case is **suboptimal placement** (the contract is hosted farther from its key than ideal), never unavailability.

---

## 6. The stop-hosting / collapse rule

A peer **keeps hosting** a contract **iff** it has any of:

- a **local client** interested in the contract,
- a registered subscriber **strictly farther** from the contract's key than itself (a downstream), **or**
- recent **real GET/PUT access** (a genuine client read or write that routed through it; automatic renewal traffic does not count).

It **stops** hosting when it has none of these. Critically, the **upstream (any neighbor closer to the key) is explicitly excluded** from what can keep it hosting. Note this is the same `contract_in_use` predicate as the renewal gate in section 5a: a peer keeps hosting exactly as long as it keeps renewing, and stops both together.

### Why the upstream must be excluded

This exclusion is the anti-self-perpetuation rule, and it is subtle enough to be worth spelling out.

Co-hosting is symmetric at the update-mesh level: two connected peers that both host a contract exchange updates in both directions, and each is aware the other hosts it. If "keep hosting because a neighbor also hosts it and wants updates" counted **any** co-hosting neighbor, then two connected co-hosts would each count the other as a reason to stay, and the pair would keep each other alive **forever, with no real demand behind either of them**. That is mutual self-perpetuation: a two-peer chain that never dies.

Requiring the sustaining subscriber to be **strictly farther** from the key breaks the symmetry. Of any two connected co-hosts, exactly one is farther from the key. Only that farther one is a "downstream" from the closer one's perspective; the closer one is the farther one's **upstream** and does **not** count as its downstream. So when demand disappears, the **farther** peer (which has no one farther still, and no client) is the first to find itself with no downstream, so it collapses first. Its collapse removes it as the closer peer's downstream, so the closer peer collapses next, and so on. The collapse runs **leaf-inward** (farthest peer first, toward the key) and is guaranteed to terminate.

### Why this terminates (and why it needs the section-4 definitions)

The termination guarantee rests on three properties, and each is why an earlier, simpler-looking choice was rejected:

1. **"Farther" is strict distance to the contract's key**, which is a **total order**, so the downstream relation is **acyclic**: it always points away from the key. A collapse walking "leaf-inward" along an acyclic relation cannot loop and must reach the frontier. *This is the concrete reason upstream/downstream must be defined by computed distance (section 4) and not by a formation flag: the formation flag has no ordering property, so it cannot guarantee acyclicity, so collapse under it can fail to terminate.*
2. **Ties are handled by strict `<`.** If two peers are exactly equidistant from the key, neither is strictly farther than the other, so neither counts the other as a downstream. The worst case is that both stop hosting, which is safe (it never wrongly keeps a copy alive). An optional peer-id tiebreak can keep one of them if that turns out to matter in practice, but the default strict comparison already fails safe.
3. **Downstream registrations lease-expire.** A registration created by a renewal has a TTL; if the downstream stops renewing (because it collapsed, or churned out), the registration disappears on its own. This is what guarantees a collapsed or vanished downstream stops counting as demand: there is no phantom keep-alive holding the upstream up after the real subscriber is gone. (This mirrors the general project rule that every GC exemption must be time-bounded.)

---

## 7. The two failure modes this design guards against

The whole design is shaped by two specific, historically real failure modes. Everything above is in service of making both impossible.

### Self-perpetuation: a chain that will not die

A subscription chain stays alive after all real demand behind it is gone, holding hosting slots and update-fanout cost hostage to nothing. **Prevented by:** the strict-distance total order (which makes the downstream relation acyclic, so any collapse terminates), plus excluding the upstream from what keeps a peer hosting (so co-hosts cannot prop each other up), plus lease-expiring downstream registrations (so vanished demand actually stops counting). Remove any one of the three and mutual perpetuation becomes reachable again.

### Storm: subscriptions proportional to accumulated cache

The number of live subscriptions grows with how much state a peer has ever cached, rather than with how much is actively wanted, because leases renew regardless of interest. This is the [#3763](https://github.com/freenet/freenet-core/issues/3763) class of incident: renewal traffic and subscription state scale with cache size, which only ever grows, producing a renewal storm. **Prevented by:** interest-gated renewal (section 5a). A peer renews only while `contract_in_use`, so live subscriptions scale with **active demand**, which rises and falls, instead of with cache, which only accumulates.

**Note on scope: the eviction budget does not fix the storm.** It is tempting to think piece A's memory/CPU budget and demand-ordered eviction gauge (`docs/design/hosting-eviction.md`) already bound the storm. They do not, and this is a load-bearing distinction. The eviction gauge bounds **bytes/slots** by evicting low-demand contracts, but an in-use, actively-subscribed contract is **eviction-exempt** (it is pinned by demand) *and* self-renewing. So the set of contracts responsible for the renewal storm is exactly the set the budget is forbidden to touch. Interest-gated renewal is a **separate** change to the shared renewal predicate (`contracts_needing_renewal`), and it is the only thing that bounds the storm. Do not conflate the two mechanisms; an earlier "just bound it with the budget" framing was wrong.

---

## 8. A worked example

A concrete trace, to make the mechanics tangible. Peers are named by increasing distance from the contract's key: **K** (closest, in the key region), **M** (middle), **C** (the client's peer, farthest). All three are connected in a line K–M–C.

**Formation.** A client on C subscribes. None of C's neighbors host the contract, so C routes a fresh subscribe toward the key (section 5c). The subscribe walks C to M to K; each hop fetches state, calls `ring.subscribe`, advertises hosting, and becomes a real host. K is in the key region (or already in the mesh), so the walk stops. Now K, M, C all host and are connected, so proximity (section 2) keeps all three current. Computed upstreams: C's upstream is M, M's upstream is K, K has none (it is the most keyward, closest to the contract's key). ("Closest" throughout means closest to the contract's key, not to any particular peer.) Downstreams: M is registered as K's downstream; C is registered as M's downstream. All held by renewals.

**Steady state.** C renews to M (C is `contract_in_use` via its local client). M renews to K (M is `contract_in_use` via its downstream C). K renews to no one but keeps hosting because it has a downstream M. Updates injected anywhere flood the K–M–C sub-graph and converge.

**The client leaves.** C loses its local client and has no downstream, so C is no longer `contract_in_use`. C stops renewing to M and stops hosting. Its registration at M lease-expires. Now M has no local client and no downstream (C is gone), so M stops being `contract_in_use`, stops renewing to K, and stops hosting; its registration at K lapses. Now K has no downstream and no client, so K stops hosting too. The contract, which now has zero demand anywhere, evaporates from the network, exactly as intended for a zero-demand contract. The collapse ran C to M to K (leaf-inward) and terminated at the key.

**Re-rooting variant.** Suppose instead that while C, M, K are all hosting, a new peer N joins, connects to C, and starts hosting the contract, and N is strictly closer to the key than M. Then C's computed upstream changes from M to N. C's next renewal goes to N (registering C as N's downstream); C stops renewing to M. M's registration of C lapses; if C was M's only downstream and M has no client, M collapses. The chain has re-rooted from C–M–K to C–N–(toward K), with no dedicated migration step, just the renewal stream following the computed upstream.

---

## 9. Relation to the redesign pieces

This model is the design content of several pieces of the epic ([#4642](https://github.com/freenet/freenet-core/issues/4642); the task map with per-piece status lives in `.claude/rules/hosting-invariants.md`). In short:

- **Piece A, eviction/retention and the capability budget.** **Base shipped in 0.2.90** (telemetry #4643, RAM-sized budget #4644, demand-ordered eviction #4650). Documented in `docs/design/hosting-eviction.md`. A bounds **memory/slots**; it deliberately does **not** touch the renewal storm (section 7). A had to ship and be proven in the field first, because the pieces below assume its bound is already live (every-hop hosting without A's gauge would be relay-caching; host-chains without A's budget would be the storm).
  - **Eviction is ONE demand-ordered decision.** It orders victims ascending `(local_subscription_count, downstream_subscriber_count, recency, key bytes)`: fewest **local client subscriptions** first (a contract the peer's own client is subscribed to is evicted LAST), then fewest **downstream subscribers**, then least-recent **real GET or PUT access** (recency), then contract-key bytes as a final deterministic tiebreak. Local and downstream subscribers are **separate ranking dimensions** (local above downstream) because a local subscription cannot re-home; neither is an absolute pin.
  - **Reads and PUTs are a permanent demand signal, not just a recency tiebreak.** A contract that is only ever GET-read or PUT and never subscribed (the **River UI container** and the **web/UI container** contracts are the canonical case) is kept renewed in the update mesh and retained by its GET/PUT recency, and must **not** fall out of the network for lack of a subscription. Subscriptions are the higher-priority signal: while a contract has an active subscription its recency clock does **not** tick (it is held by the subscription tier); the clock starts only at subscription **termination**, and thereafter (and for never-subscribed read-only contracts) retention is by real GET/PUT recency. Only genuine client access (a real GET or PUT) resets recency; automatic subscription-renewal traffic must not. There is **no `min_ttl` cold-start floor**: a real GET or PUT resets recency, so a freshly-accessed contract is protected simply by being the most-recently-accessed, and a fresh PUT resets recency at PUT time without waiting for a first read. This **replaces** the earlier framing that a "heavily-read but never-subscribed" contract was transient cruft superseded by "subscribe ⇒ pinned": read-only demand (the UI containers) is now first-class and retained, and re-reading is genuine demand.
  - **Distance is removed from the over-budget eviction ranking**: its causal effect on demand already flows through subscriber count (subscriptions route toward the key, so near-key peers accumulate more subscribers, and counting both would double-count), and network locality is delivered by **routing** (sections 2–4), not by over-budget eviction. The earlier "predicted read-demand / proximity-prior" estimator (A3/#4650/#4688) is **demoted to telemetry** (still trained and dashboarded, no longer part of the eviction key). Note: proactive idle-TTL eviction for strictly zero-subscriber contracts idle >= 7d uses a strict ring-proximity co-host quorum (`>= 2` strictly closer connected co-hosts continuously connected for `>= 6h` and confirmed across a heartbeat window) purely as a replica-safety gate so the closest stable home replicas remain durable anchors while farther transit peers shed stale contracts.
  - **There is no separate admission decision, no OOM valve, and no displacement-chain cap.** The **same** ranking runs whether the peer is relieving resource pressure or fitting a new arrival. A newcomer competes in this eviction like anything else; because it arrives with at most one subscriber it can never displace a 2+-subscriber incumbent, so multi-subscriber contracts are protected from churn for free, with no admission machinery; a fewest-subscriber newcomer is simply the one evicted (an emergent refusal). Subscribed contracts are **not** pinned or eviction-exempt: when the peer is over budget and holds nothing that ranks lower, a subscribed contract **is** evicted; a locally-subscribed one is evicted last but is still not absolutely pinned (no OOM-stuck corner). *Build note:* the shipped 0.2.90 base still pins subscribed contracts, still enforces a `min_ttl` floor, and still gates renewal on subscriptions only. Making reads/PUTs a retention-and-renewal signal, dropping `min_ttl`, and actually shedding a subscribed contract are the remaining steps; the last is release-2-scale (it needs subscription teardown, subscriber re-home via piece D, and splitting the combined subscriber count into the local/downstream dimensions above).
- **Piece D, the subscription model in this document.** Computed upstream + interest-gated renewal + real co-hosting chains that collapse when demand ends. This is the keystone piece: it deletes the hollow-relay code and replaces the unconditional `contracts_needing_renewal` behavior with the interest gate. It needs simulation proof (no-storm under load, and chain-collapses-on-client-leave, across several seeds) because it re-enables the very path the #3763 firefight disabled.
- **Piece F, event-driven re-subscribe.** Makes re-rooting (section 5b) and frontier re-attachment (section 5c) **prompt**: a peer re-subscribes on *detecting* its upstream drop rather than waiting for a lease-expiry timer, which shrinks the staleness window. It is the same computed-upstream logic, triggered by an event instead of a timer.
- **Pieces B and E fold into this model.** There is no separate **admission** decision (the old piece B): a full peer does not refuse a new subscription with a NACK. The newcomer competes in the single eviction of piece A, and a fewest-subscriber arrival is simply the contract evicted (emergent refusal). **Every-hop placement is already live**: a PUT stores at every hop and a GET stores at every return hop (pre-existing behavior, shipping in v0.2.93), governed by A's demand gauge. **E** removes only the **durable-regardless-of-demand** copy (the relay-caching anti-pattern), the redundant Source-2 fan-out, and GET-auto-subscribe (no durable subscription on an unasked GET); it does **not** remove the every-hop store, which stays gauge-governed and evictable. The durable-copy removal ([#4664](https://github.com/freenet/freenet-core/issues/4664)) is gated on A's gauge being **field-validated first**, because the durable every-hop copies are today's findability safety net: removing them before the gauge reliably keeps contracts placed could leave a contract with no copy anywhere.
- **Piece C, terminal advertisement consult.** Additive and separable (the terminus-consult landed in #4646). At the terminus of a routed request, the peer consults host advertisements to find who hosts the contract, rather than relying on state having been pre-scattered toward the key. This is what keeps a contract findable without speculative replication (invariant 5), including a stranded host still serving its own mesh component in the section-5d degradation case.
- **Piece G, partition/fork reconciliation.** Divergent copies of a contract's state (for example the separate mesh components of section 5d case (a), or the two sides of a network partition) reconcile via the contract's commutative-monoid merge once connectivity between them is restored. Because the merge is order-independent and lossless, this is a topology concern (get the components connected) rather than a hosting-design gap; the residual work is a simulation check that reconnection actually happens on heal, not a new mechanism.
- **SUBSCRIBE retirement + client deprecation adapter (R4, step 10).** The standalone SUBSCRIBE operation is retired in favor of a **`subscribe` flag on GET and PUT**: a new peer no longer emits a standalone SUBSCRIBE for an initial subscribe, because the subscribe rides on the GET (or PUT) that already routes toward the key, folding a wire round-trip and a duplicate code path into one. The standalone SUBSCRIBE **wire variant is not deleted**: it is **repurposed as `Renewal`** (the directed lease keep-alive of section 5, payload bincode-identical) and **kept in the enum**, because deleting a variant shifts bincode indices and is itself the cross-version break. Incoming standalone-SUBSCRIBE handling is retained through the rollout window so a new peer still accepts it from an old peer. The client-facing `ContractRequest::Subscribe` API **stays, deprecated**, translated by an adapter into GET-with-subscribe that synthesizes the `ContractResponse::SubscribeResponse` the client expects. This **is a version-gated wire change** (the subscribe flag on GET/PUT plus the repurposed variant), engineered to be non-breaking (see piece H); note the behavior change that a subscribe now pulls full state (a latency change on a live API), so smoke-test riverctl before release.
- **Piece H, mixed-version rollout.** Old and new nodes interoperate, but the redesign is **not** purely behavioral: R3/R4 add **version-gated wire changes**, namely the summary-first PUT message (the PUT protocol detail lives in the [build spec](hosting-spec.md)), a `subscribe` flag on GET and PUT, and the standalone SUBSCRIBE variant repurposed as `Renewal` (see the SUBSCRIBE-retirement piece above). These are engineered to be **non-breaking**: every new wire surface is gated on the fleet-minimum version, and enum variants are **kept and repurposed, never deleted**, so bincode indices do not shift. The `NetMessageV1::SubscribeHint` migration variant is likewise **kept** even though it is no longer emitted; do **not** remove it as part of this work (removing an enum variant shifts bincode indices and *is* the cross-version break). Retire kept-but-unemitted variants only as a separate later cleanup, once the whole fleet is past them.

---

## 10. The one-paragraph summary

Hosting is demand-driven: a peer hosts a contract because a local client, a farther-out subscriber, or a routed GET/PUT put real demand on it, held under a demand gauge and never durable-regardless-of-demand; there is no persistent "relay" role between hosting and not. State is an idempotent commutative monoid with no authoritative copy, and updates flow automatically between any two connected co-hosts, so a contract's update mesh is simply the connected sub-graph of its hosts. A subscribe builds a connected path of real hosts from the client's peer toward the key so that peer is both able to serve reads and kept fresh by proximity. Each peer maintains its place with one primitive, a renewal sent to its **computed** upstream (of its connected hosts that are strictly nearer the contract's key than itself, the most keyward one), gated by whether it still has demand, and both collapse-on-idle and re-rooting fall out of that one primitive. A peer keeps hosting only while it has a local client, a strictly-farther downstream, or recent real GET/PUT access, never because of a closer neighbor; that strict-distance rule makes the chain acyclic and its collapse terminating, which (with lease-expiring registrations) kills self-perpetuation, while interest-gated renewal kills the cache-proportional storm.

---

*[AI-assisted - Claude]*
