//! Originator target lists: telling a relayer who already got the broadcast.
//!
//! # The waste this exists to remove
//!
//! Contract broadcast is a mesh re-fan-out. `A` applies an update and sends it
//! to its advertised co-hosts `B`, `C`, `D`. `B` applies it and re-broadcasts
//! to ITS co-hosts — which include `C` and `D`, who already have it. Every node
//! does this simultaneously, so on the 0.2.119 fleet each node received ~18.6
//! byte-identical copies of every update: **74.6% of all received contract
//! bytes changed nothing** (issue #5147).
//!
//! `B` cannot currently tell that `C` already has it. The information that
//! would say so (`sender_summary_bytes`) rides ON the duplicate itself, so it
//! always arrives too late to prevent it.
//!
//! # The mechanism
//!
//! The originator attaches to its broadcast the list of peers it is sending
//! to. A relayer excludes listed peers from its own re-fan-out. That is all.
//!
//! Duplication requires `B` and `C` to be mutually-connected co-hosts — which
//! is the same condition that makes `A`'s target list overlap theirs. Waste and
//! fix live in the same regime: near the contract's key, where routing gravity
//! concentrates hosts and mutual connectivity is high, `targets(B)` is almost
//! entirely contained in `targets(A) ∪ {A}`. Measured suppression rises with
//! fan-out degree: 0.647 at degree 5, 0.863 at 14, 0.924 at 17. The fleet
//! median `broadcasted_to` is 16-17.
//!
//! # Why an exact list and not a Bloom filter
//!
//! The first design for #5147 was a Bloom covered-set. It was retired before
//! being shipped. At the median fan-out of 17 an exact list of 8-byte hashes is
//! ~144 bytes on the wire against the Bloom's 144, so it is not larger — and it
//! has **no false positives**. The Bloom's entire failure apparatus (a
//! per-broadcast salt, a saturation guard, union semantics across hops) existed
//! solely to manage false positives that an exact list does not have. A false
//! positive here means a peer that genuinely needed the update silently does
//! not get it until the ~5-minute interest heartbeat heals it, so removing that
//! failure mode outright is worth more than the bytes.
//!
//! 64-bit truncation collisions are ~2^-64 per pair. A collision would be
//! persistent for that peer pair rather than per-broadcast, which is why the
//! hash is transaction-seeded (below) — a colliding pair re-rolls every
//! broadcast instead of being stuck.
//!
//! # One hop only, and why that is also the security rule
//!
//! A relayer does NOT forward the list onward and does NOT union its own
//! targets into it. Measured hop-2 suppression is already 0.99, so multi-hop
//! buys nothing.
//!
//! It also narrows an attack, and it is worth being exact about which one,
//! because an earlier version of this comment claimed more than the design
//! delivers.
//!
//! The rule is: **honor a list only from the message that delivered the
//! payload.** That is enforced structurally — [`CoveredPeers`] is only ever
//! read out of the payload-bearing `BroadcastToV2` / `BroadcastToStreamingV2`
//! variants, and the re-fan-out builds a fresh list from its own targets rather
//! than propagating the one it received.
//!
//! What that CLOSES: a peer which delivers nothing cannot assert coverage. It
//! must actually carry the payload to be listened to, so a bystander cannot
//! silence a fan-out it is not part of.
//!
//! What it does NOT close, stated plainly: a relayer that genuinely delivers
//! the payload can still fabricate the list. It mints the `update_tx` that
//! seeds the hashes, and `resolve` verifies nothing about the claim. So a
//! malicious co-host M can forward a real update to B naming all of B's
//! co-hosts, and B suppresses its entire re-fan-out for one cycle; where B is a
//! cut vertex, propagation past B stops until the ~5-minute heartbeat heals it.
//!
//! Note this is an AMPLIFICATION rather than a new capability, which is the
//! honest framing — "a malicious originator could simply not send" is true but
//! does not bound it. Withholding costs M its own links; lying costs M's links
//! PLUS B's entire fan-out. The residual is bounded (one hop, one cycle,
//! anti-entropy heals it, and the attacker must already be an advertised
//! co-host in the delivery path) and is accepted, not closed.
//!
//! # Transaction-seeded hashing
//!
//! Peer hashes are `blake3(tx_id ‖ pub_key)[..8]` rather than a bare key
//! prefix. This follows [`crate::operations::visited_peers`], whose rustdoc
//! documents the rationale: seeding on the transaction means the same peer
//! hashes differently in different broadcasts, so an observer cannot correlate
//! co-host sets across transactions to infer topology. The receiver
//! reconstructs the seed from the transaction id carried on the same message.
//!
//! What tx-seeding does NOT prevent, since the seed travels in the clear on the
//! same message: the RECIPIENT can test membership for this one broadcast. It
//! computes `blake3(tx || pk)[..8]` for any public key it holds and learns
//! whether that peer was served — including peers that advertised co-hosting to
//! the SENDER but never to it. Marginal over the existing neighbor-hosting
//! gossip, but not nothing. Against an off-path observer there is no leak: the
//! list only ever rides an established, point-to-point encrypted peer link.
//!
//! Note that in production each fan-out leg mints its OWN transaction
//! (`broadcast_queue.rs`), so the list is built per-recipient. That is a
//! handful of 8-byte hashes per send and is not measurable next to the WASM
//! merge it precedes.
//!
//! # Provenance: how the list reaches the fan-out decision
//!
//! The list arrives on an inbound broadcast; the decision that consumes it
//! happens later, in `handle_broadcast_state_change`, after a round trip
//! through the contract handler and the WASM merge. Nothing on that path
//! carries the networking context — `NodeEvent::BroadcastStateChange` is
//! emitted by the executor on ANY committed state write, with no idea whether
//! the write came from a local client or an inbound broadcast.
//!
//! [`BroadcastCoverageStore`] bridges that gap without threading a networking
//! concept through the WASM/contract-handler layer: the apply registers its
//! coverage keyed by contract immediately before entering the contract handler,
//! and the fan-out takes it. See [`BroadcastCoverageStore`] for the ordering
//! and race argument, which is the load-bearing part.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use serde::{Deserialize, Serialize};

use crate::message::Transaction;
use crate::ring::PeerKey;
use crate::transport::TransportPublicKey;

/// A transaction-seeded, 8-byte truncated hash of a peer's public key.
pub(crate) type PeerHash = [u8; 8];

/// Maximum number of peers an originator will name in one broadcast.
///
/// At the fleet median fan-out of 16-17 this never binds; it bounds the tail
/// (`broadcasted_to` p90 is 58, max 138 on 0.2.119). 64 entries is 520 bytes
/// on the wire, so the cap does not make the list small — it stops the max-138
/// case from attaching nearly 1.1 KB to every one of 138 legs.
///
/// **Over-cap behaviour is truncation, never omission.** A truncated list names
/// fewer peers, so the relayer suppresses fewer of them and the result degrades
/// smoothly toward today's unsuppressed behaviour. Dropping the field entirely
/// would do the same thing, but a reader could not tell the two apart, and
/// "cap exceeded" would become indistinguishable from "peer does not implement
/// this". See `covered_peers_over_cap_truncates_rather_than_omitting`.
pub(crate) const MAX_COVERED_PEERS: usize = 64;

/// How long a registered coverage entry stays valid.
///
/// This is a backstop, not the normal lifetime. In the normal case an entry
/// lives from `update_contract`'s registration until the fan-out takes it —
/// one contract-handler round trip — and `CoverageRegistration` releases it
/// eagerly if the apply turns out not to change state (so no fan-out will ever
/// come for it). The TTL only catches entries whose fan-out never came.
///
/// Short on purpose: an orphaned entry is the one way a peer could be excluded
/// from a fan-out it actually needed, so it should not outlive its apply by
/// much.
const COVERAGE_TTL: Duration = Duration::from_secs(10);

/// The peers an originator says it already delivered this broadcast to.
///
/// Wire type. Rides on `UpdateMsg::BroadcastToV2` / `BroadcastToStreamingV2`,
/// which exist so that a pre-floor peer's bytes are untouched — bincode has no
/// field skipping, so this could not have been an added field or an `Option` on
/// the existing variants without changing what old peers decode.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CoveredPeers {
    /// Sorted, deduplicated peer hashes. Sorted so the encoding is canonical
    /// for a given peer set and does not leak the originator's iteration order
    /// (which is location-correlated).
    hashes: Vec<PeerHash>,
}

impl std::fmt::Debug for CoveredPeers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self { hashes } = self;
        f.debug_struct("CoveredPeers")
            .field(
                "hashes",
                &crate::util::bounded_debug::SliceCount(hashes.len()),
            )
            .finish()
    }
}

impl CoveredPeers {
    /// An explicitly empty list: "I am telling you I covered nobody."
    ///
    /// Distinct from not sending a list at all. Used by the local-origin path,
    /// where there is no upstream sender and therefore nothing is covered.
    pub(crate) fn empty() -> Self {
        Self::default()
    }

    /// Build the list an originator attaches when sending under `tx`.
    ///
    /// `targets` is the originator's own fan-out set. Over
    /// [`MAX_COVERED_PEERS`] the list is truncated (after sorting, so the
    /// retained prefix is deterministic rather than iteration-order-dependent).
    pub(crate) fn from_targets<'a>(
        tx: &Transaction,
        targets: impl IntoIterator<Item = &'a TransportPublicKey>,
    ) -> Self {
        let mut hashes: Vec<PeerHash> = targets
            .into_iter()
            .map(|pub_key| peer_hash(tx, pub_key))
            .collect();
        hashes.sort_unstable();
        hashes.dedup();
        hashes.truncate(MAX_COVERED_PEERS);
        Self { hashes }
    }

    pub(crate) fn len(&self) -> usize {
        self.hashes.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Resolve this list against the peers we might ourselves broadcast to.
    ///
    /// `candidates` should be the contract's advertised co-hosts — the exact
    /// set `get_broadcast_targets_update` draws from. Resolving at receive time
    /// rather than storing raw hashes is what lets
    /// [`BroadcastCoverageStore::register`] intersect two concurrent entries:
    /// each carries its own transaction seed, so raw hashes from different
    /// broadcasts live in different hash spaces and cannot be compared.
    ///
    /// A named peer we do not know is silently dropped — we would never have
    /// targeted it, so it is not a miss.
    pub(crate) fn resolve<'a>(
        &self,
        tx: &Transaction,
        candidates: impl IntoIterator<Item = &'a TransportPublicKey>,
    ) -> HashSet<PeerKey> {
        if self.hashes.is_empty() {
            return HashSet::new();
        }
        // Receive-side bound. [`MAX_COVERED_PEERS`] is enforced in
        // `from_targets`, which is sender self-discipline: a remote peer's list
        // arrives with whatever length it chose. The wire already bounds it in
        // practice (a short message caps around 170 hashes) and the cost here is
        // O(candidates) rather than O(named), so this is not closing an
        // amplification — it is making the documented cap an invariant of the
        // type rather than a property of one construction path. Truncating
        // (rather than rejecting) keeps the over-cap direction the same as the
        // sender's: name fewer peers, suppress fewer, degrade toward today's
        // unsuppressed behaviour.
        let named: HashSet<PeerHash> = self
            .hashes
            .iter()
            .take(MAX_COVERED_PEERS)
            .copied()
            .collect();
        candidates
            .into_iter()
            .filter(|pub_key| named.contains(&peer_hash(tx, pub_key)))
            .map(|pub_key| PeerKey::from(pub_key.clone()))
            .collect()
    }
}

/// `blake3(tx_id ‖ pub_key)` truncated to 8 bytes.
///
/// Both sides must agree, so this must be a cryptographic digest with a stable
/// cross-version encoding — notably NOT `ahash`, whose output is not stable
/// across processes or releases.
fn peer_hash(tx: &Transaction, pub_key: &TransportPublicKey) -> PeerHash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&tx.id_bytes());
    hasher.update(pub_key.as_bytes());
    let digest = hasher.finalize();
    let mut out = [0u8; 8];
    out.copy_from_slice(&digest.as_bytes()[..8]);
    out
}

/// Coverage awaiting the fan-out it belongs to.
///
/// # Ordering, which is what makes this sound
///
/// The write happens in `update_contract` BEFORE the `UpdateQuery` enters the
/// contract handler. The read happens in `handle_broadcast_state_change`, which
/// can only run AFTER the executor emitted `BroadcastStateChange`, which can
/// only happen after that same `UpdateQuery` committed. So an entry is always
/// present when its own fan-out reads it. There is no "did the write land in
/// time" race.
///
/// # The race there IS, and why it can only under-suppress
///
/// Two *different* updates to the *same* contract can be in flight at once, and
/// the entries are keyed by contract, so the fan-out for one could read the
/// entry registered by the other.
///
/// [`Self::register`] therefore **intersects** rather than replacing. Every
/// peer in the intersection was covered by *both* originators, so whichever
/// apply the fan-out actually belongs to, each suppressed peer genuinely had
/// the state. A mixed-up entry can only cause the relayer to suppress fewer
/// peers than it could have — which is by definition today's behaviour — and
/// never to suppress a peer that needed the update.
///
/// That direction is the whole point. Under-suppression costs bandwidth we are
/// already spending; over-suppression silently withholds an update until the
/// ~5-minute heartbeat.
///
/// The intersection only protects an apply while the entry holding it exists,
/// so the entry must stay until every apply that narrowed it is done: finished
/// without changing state, or finished AND served by its fan-out. Removing it
/// any earlier (when one apply finishes, or one fan-out takes it) lets the next
/// registration fill the empty slot with its own list, and an apply still in
/// flight, such as a client's own update, is then suppressed against it.
///
/// [`CoverageEntry`] therefore counts `active` applies and `owed` fan-outs, and
/// is removed when `active == 0 && owed <= 0`. A fan-out can take before its
/// apply finishes, so `owed` is (finished but not yet taken) minus (taken but
/// not yet finished). Each apply in the second group is still `active`, so once
/// `active` is 0 that group is empty and `owed` counts exactly the fan-outs
/// still to come.
///
/// An apply that changes state but emits no event (a fresh install from a GET
/// reply, or an install whose replayed operations already fanned out) is
/// settled by the executor ([`Self::no_fan_out`]), so it does not stay owed.
///
/// For these applies the price is suppression, not delivery: while applies of
/// one contract keep overlapping, the entry keeps the intersection of them all.
///
/// # Dropped fan-outs
///
/// A `BroadcastStateChange` dropped on a full channel (#4145) is settled by its
/// sender (`OpManager::try_notify_node_event`, [`Self::fan_out_dropped`]). That
/// one does cost delivery: its peers miss the state until something else brings
/// it. So the next fan-out of the contract covers nobody, because a relayed
/// list says who got the relayed update, not who got the dropped one.
///
/// Three things keep the intersection from being merely decorative rather than
/// the common case:
///
/// * The contract handler's fair queue serialises WASM merges per contract key,
///   so the window between registration and read is one queue slot.
/// * Duplicate copies of the same broadcast are dropped by
///   `broadcast_dedup_cache` BEFORE `update_contract`, so the ~18 duplicates of
///   one update register once between them, not 18 times.
/// * An apply that does not change state releases its entry immediately
///   ([`CoverageRegistration`]) rather than leaving it to expire. No-change
///   applies are the common case (97% of received contract bytes change
///   nothing), so without this the store would be full of entries that no
///   fan-out will ever come for, intersecting away every real one.
///
/// # Residual, stated rather than hidden
///
/// A write that emits `BroadcastStateChange` WITHOUT a registration behind it
/// can take an entry belonging to a concurrent relay apply of the same contract.
/// That IS over-suppression. Such a take is also counted against `owed`, so the
/// entry can go one fan-out too early.
///
/// So every path that commits a write registers. `update_contract` registers
/// what its caller knows is covered. The rest know of nobody and register
/// [`BroadcastOrigin::local`] through `OpManager::register_local_write`: the
/// `PutQuery` senders (`put_contract`, and `cache_contract_locally` for a GET
/// reply), delegate PUTs and UPDATEs in `contract.rs`, the `ResyncResponse`
/// apply in `node.rs`, and the replay of queued operations in
/// `executor_impl.rs`. A NEW write path must register too: neither the executor
/// nor the event loop can tell that it did not. The commits in
/// `contract_ops.rs` do not, because only a local-only node runs them, and it
/// has no peers and no `OpManager` to emit through.
///
/// What is left:
///
/// * A caller that ends (its wait for the handler timed out, or its task was
///   dropped) while its query is still queued: the guard releases the entry, and
///   the query can commit and emit afterwards.
/// * A registered apply whose event waits in the event loop for longer than
///   [`COVERAGE_TTL`]: its expired entry can be replaced by a later apply's.
/// * A dropped fan-out after either of these: the queued event is no longer
///   counted, so it can use up the widening meant for the one after the drop.
///
/// The no-target retry and the #4359 stash flush also emit without registering,
/// but the event loop gives them [`BroadcastOrigin::local`] without a take
/// (unless the contract is banned, when nothing is sent).
///
/// Each needs a same-contract emission while a relayed update's entry is held:
/// from its registration until it and every apply that overlaps it are done.
/// The interest heartbeat heals the result. Closing them means threading
/// provenance through the WASM/contract-handler layer, the tradeoff #5147 chose
/// against.
pub(crate) struct BroadcastCoverageStore {
    entries: DashMap<ContractInstanceId, CoverageEntry>,
    /// Contracts with a dropped fan-out that no later one has made up for yet.
    dropped: DashMap<ContractInstanceId, DroppedFanOut>,
}

/// A `BroadcastStateChange` that was dropped on a full channel, so the peers
/// it was for never got that state from this node.
struct DroppedFanOut {
    /// How many of the next fan-outs must cover nobody.
    ///
    /// One emitted after the drop carries the dropped state, but fan-outs
    /// emitted before it may still be queued, and those do not. This counts
    /// every apply that may still have one queued, plus one. It is an upper
    /// bound, because some of those applies have not emitted yet or never will:
    /// a drop on a busy contract can cost suppression for several fan-outs.
    uncovered_fan_outs: u32,
    expires_at: Instant,
}

/// How long a dropped fan-out widens later ones. By then the interest heartbeat
/// has compared state with the peers that missed it.
const DROPPED_FAN_OUT_TTL: Duration = crate::ring::interest::INTEREST_HEARTBEAT_INTERVAL;

/// How many contracts with a dropped fan-out are remembered at once. Past it the
/// oldest is forgotten, and the interest heartbeat alone makes up for that one.
/// Every drop is counted in the propagation summary, remembered here or not.
const MAX_DROPPED_FAN_OUTS: usize = 1024;

/// Entry count above which [`BroadcastCoverageStore::register`] sweeps expired
/// entries before inserting a new contract.
///
/// `expires_at` governs an entry's VALIDITY on read, but nothing governed its
/// RESIDENCY: an entry is otherwise removed only once its last apply has
/// finished and its last fan-out has taken it, so one that is registered,
/// `keep()`-ed, and then never consumed stays forever. No known path does that
/// today: the event loop takes the coverage for a banned contract too, and a
/// `BroadcastStateChange` dropped on a full channel (#4145) is settled by its
/// sender. Both used to leak an entry, hardest under load, so the sweep stays
/// as the backstop.
///
/// (Phrased without naming the emitting helper as a call: the shared
/// `EMISSION_SITES` allowlist walker in `op_state_manager.rs` scrapes for that
/// token textually and does not skip comments, so writing it here would demand
/// an allowlist entry for a file that emits nothing.)
///
/// A leaked entry holds up to [`MAX_COVERED_PEERS`] public keys, so the
/// growth would be monotonic in distinct contract ids touched. Sweeping only when
/// the map is already large keeps the hot path (a live contract re-registering
/// under its own key) free of the O(n) scan — that path hits the Occupied arm
/// and never reaches this check.
const SWEEP_THRESHOLD: usize = 512;

struct CoverageEntry {
    /// What every apply counted below agrees is covered.
    origin: BroadcastOrigin,
    expires_at: Instant,
    /// Applies registered and not yet finished: live [`CoverageRegistration`]s.
    active: u32,
    /// Fan-outs still to come from finished applies. Negative while a fan-out
    /// has run before its own apply finished.
    owed: i32,
}

impl CoverageEntry {
    /// No apply is in flight and no fan-out is still to come.
    fn is_done(&self) -> bool {
        self.active == 0 && self.owed <= 0
    }
}

/// Who already has the update this node is about to fan out.
///
/// Both halves are attestations by the peer that delivered the payload, and
/// both are honored only for the fan-out that follows that delivery:
///
/// * `sender` — the peer we received it FROM. Obviously has it; sending it
///   back is a guaranteed duplicate. `get_broadcast_targets_update` has always
///   meant to exclude this and never could, because the re-fan-out call site
///   had no sender to pass and handed in its own address instead (#5147).
/// * `covered` — the peers the sender says it also delivered to.
///
/// [`Self::local`] is the "this node produced the update itself" case: no
/// sender, nobody covered. It is a real value rather than an absent one, which
/// is what makes the store's intersection safe — see
/// [`BroadcastCoverageStore::register`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct BroadcastOrigin {
    sender: Option<SocketAddr>,
    covered: HashSet<PeerKey>,
}

impl BroadcastOrigin {
    /// A client applied this update here: nothing is covered and there is no
    /// upstream sender to exclude.
    pub(crate) fn local() -> Self {
        Self::default()
    }

    /// The update arrived from `sender`, who says it also delivered to
    /// `covered`.
    pub(crate) fn relayed(sender: SocketAddr, covered: HashSet<PeerKey>) -> Self {
        Self {
            sender: Some(sender),
            covered,
        }
    }

    /// The update arrived over the network and named `covered`, but the SENDER
    /// itself must not be excluded from our fan-out.
    ///
    /// Exists because the two halves of a relayed claim are gated differently,
    /// and conflating them made the whole feature inert:
    ///
    /// * The covered LIST is self-gating. It rides only on `BroadcastToV2` /
    ///   `BroadcastToStreamingV2`, so a pre-floor sender produces no list and
    ///   suppresses nothing whatever we do. Receiving one IS the proof that the
    ///   sender supports the feature — a stronger signal than any version
    ///   lookup, because it is the sender's own act rather than our record of it.
    /// * The sender EXCLUSION has no wire signal of its own, so it is gated on
    ///   the sender's recorded version.
    ///
    /// Gating the list on the version table too looks equivalent and is not: a
    /// node does not learn its gateway's version until #5167 propagates, so the
    /// lookup fails closed on exactly the highest-degree links, and the list is
    /// discarded even though the V2 message in hand proves it is honourable.
    /// In simulations run with that ack gate off (the default until #6552), it
    /// zeroed suppression outright.
    pub(crate) fn relayed_list_only(covered: HashSet<PeerKey>) -> Self {
        Self {
            sender: None,
            covered,
        }
    }

    /// The peer that delivered this update, if it came from the network.
    pub(crate) fn sender(&self) -> Option<&SocketAddr> {
        self.sender.as_ref()
    }

    /// Whether the delivering peer already covered `pub_key`.
    pub(crate) fn covers(&self, pub_key: &TransportPublicKey) -> bool {
        !self.covered.is_empty() && self.covered.contains(&PeerKey::from(pub_key.clone()))
    }

    pub(crate) fn covered_len(&self) -> usize {
        self.covered.len()
    }

    /// Merge two claims that are live for the same contract at the same time.
    ///
    /// Both halves narrow rather than widen, so the result is a claim BOTH
    /// contributors stand behind:
    ///
    /// * `covered` intersects, so a suppressed peer was covered by every live
    ///   apply.
    /// * `sender` survives only if the two agree. Two different senders means
    ///   we cannot tell which delivery this fan-out belongs to, and excluding
    ///   the wrong one would withhold the update from a peer that needs it.
    fn narrow(&mut self, other: &BroadcastOrigin) {
        if self.sender != other.sender {
            self.sender = None;
        }
        self.covered.retain(|peer| other.covered.contains(peer));
    }
}

impl BroadcastCoverageStore {
    pub(crate) fn new() -> Self {
        Self {
            entries: crate::util::compact_dashmap(),
            dropped: crate::util::compact_dashmap(),
        }
    }

    /// Record what the apply about to run already knows is covered.
    ///
    /// Intersects with any live entry for the same contract; see the type
    /// rustdoc for why intersection and not replacement.
    ///
    /// Registering an EMPTY set is meaningful and is what client-local applies
    /// do: it intersects everything to empty, so a concurrent local update
    /// disables suppression for the window rather than inheriting a relayed
    /// peer's list.
    ///
    /// Marks one apply as in flight, which only [`CoverageRegistration`]'s drop
    /// ends, so production code registers through that guard.
    fn register(&self, key: &ContractInstanceId, origin: BroadcastOrigin) {
        let now = Instant::now();
        let expires_at = now + COVERAGE_TTL;
        let mut inserted_new_contract = false;
        match self.entries.entry(*key) {
            dashmap::mapref::entry::Entry::Occupied(mut occupied) => {
                let existing = occupied.get_mut();
                if existing.expires_at > now {
                    // Keep the existing deadline, the EARLIER one. The merged
                    // claim is only valid for as long as its shortest-lived
                    // contributor.
                    existing.origin.narrow(&origin);
                } else {
                    if existing.active == 0 {
                        // Stale: its fan-out never came. Replace rather than
                        // narrow — narrowing against a claim that no live
                        // apply stands behind would discard this apply's
                        // coverage for no reason.
                        existing.origin = origin;
                        existing.owed = 0;
                    } else {
                        // A slow apply still stands behind it, so its barrier
                        // must hold.
                        existing.origin.narrow(&origin);
                    }
                    // Either way the deadline must be REPLACED. The existing
                    // one is in the past, so keeping it would make `take` hand
                    // back `BroadcastOrigin::local()` and this claim useless:
                    // safe in direction (under-suppression), but permanent for
                    // a contract whose applies always overlap. Pinned by
                    // `replacing_a_stale_entry_yields_a_live_claim` and
                    // `an_expired_entry_with_an_apply_in_flight_is_narrowed_not_replaced`.
                    existing.expires_at = expires_at;
                }
                existing.active = existing.active.saturating_add(1);
            }
            dashmap::mapref::entry::Entry::Vacant(vacant) => {
                vacant.insert(CoverageEntry {
                    origin,
                    expires_at,
                    active: 1,
                    owed: 0,
                });
                inserted_new_contract = true;
            }
        }

        // Deliberately AFTER the match: `entry()` holds the shard guard for the
        // duration of that block, and `retain` wants every shard's guard. Doing
        // this inside the Vacant arm is the DashMap re-entrancy deadlock this
        // codebase has hit before.
        if inserted_new_contract {
            self.sweep_expired(now);
        }
    }

    /// Drop entries whose deadline has passed, but only once the map has grown
    /// past [`SWEEP_THRESHOLD`].
    ///
    /// See that constant for why residency needs its own mechanism at all.
    /// Bounded work: `retain` visits each shard once, and it runs only on the
    /// insertion of a contract not already tracked.
    ///
    /// An entry with an apply in flight is spared, because that apply still
    /// relies on it. The exemption ends with the apply: `active` is only raised
    /// by a [`CoverageRegistration`], whose drop lowers it however the apply
    /// ends, including cancellation.
    fn sweep_expired(&self, now: Instant) {
        if self.entries.len() <= SWEEP_THRESHOLD {
            return;
        }
        self.entries
            .retain(|_, entry| entry.active > 0 || entry.expires_at > now);
    }

    /// Take the coverage for one fan-out of a contract, if any is live.
    ///
    /// Each apply that changed state has one fan-out. The entry is removed when
    /// no other apply still relies on it; see the type rustdoc.
    pub(crate) fn take(&self, key: &ContractInstanceId) -> BroadcastOrigin {
        // Before settling this fan-out: `fan_out_dropped` runs on another task
        // and settles first. The other way round, a drop between the two steps
        // would not count this fan-out, which would then use up its record.
        let makes_up_for_a_drop = self.makes_up_for_a_drop(key);
        let (origin, _) = self.settle_fan_out(key);
        if makes_up_for_a_drop {
            BroadcastOrigin::local()
        } else {
            origin
        }
    }

    /// A registered apply changed state but emits no `BroadcastStateChange`, so
    /// nothing will [`Self::take`] the coverage it leaves.
    pub(crate) fn no_fan_out(&self, key: &ContractInstanceId) {
        self.settle_fan_out(key);
    }

    /// The `BroadcastStateChange` for one fan-out was dropped.
    ///
    /// Nothing will take its coverage, and its peers still lack that state. A
    /// later relayed update merges it in, but its list only says who got the
    /// update, so the fan-out that makes up for the drop must cover nobody.
    pub(crate) fn fan_out_dropped(&self, key: &ContractInstanceId) {
        let (_, may_be_queued) = self.settle_fan_out(key);
        let now = Instant::now();
        if self.dropped.len() >= MAX_DROPPED_FAN_OUTS && !self.dropped.contains_key(key) {
            self.dropped.retain(|_, drop| drop.expires_at > now);
            if self.dropped.len() >= MAX_DROPPED_FAN_OUTS {
                // Its own statement: the iterator's shard locks must be released
                // before the removal.
                let oldest = self
                    .dropped
                    .iter()
                    .min_by_key(|drop| drop.expires_at)
                    .map(|drop| *drop.key());
                if let Some(oldest) = oldest {
                    self.dropped.remove(&oldest);
                }
            }
        }
        self.dropped.insert(
            *key,
            DroppedFanOut {
                uncovered_fan_outs: may_be_queued.saturating_add(1),
                expires_at: now + DROPPED_FAN_OUT_TTL,
            },
        );
    }

    /// Whether the fan-out now running must cover nobody because of an earlier
    /// drop. Counts it.
    fn makes_up_for_a_drop(&self, key: &ContractInstanceId) -> bool {
        let dashmap::mapref::entry::Entry::Occupied(mut occupied) = self.dropped.entry(*key) else {
            return false;
        };
        let drop = occupied.get_mut();
        drop.uncovered_fan_outs = drop.uncovered_fan_outs.saturating_sub(1);
        let live = drop.expires_at > Instant::now();
        if !live || drop.uncovered_fan_outs == 0 {
            occupied.remove();
        }
        live
    }

    /// Count one fan-out as served.
    ///
    /// Returns its coverage, and how many other applies may still have a fan-out
    /// queued or to come. An apply whose fan-out was served before it finished
    /// is in `active` and is subtracted from `owed`, so the sum leaves it out.
    fn settle_fan_out(&self, key: &ContractInstanceId) -> (BroadcastOrigin, u32) {
        let dashmap::mapref::entry::Entry::Occupied(mut occupied) = self.entries.entry(*key) else {
            return (BroadcastOrigin::local(), 0);
        };
        let entry = occupied.get_mut();
        entry.owed = entry.owed.saturating_sub(1);
        let outstanding = i64::from(entry.active) + i64::from(entry.owed);
        let outstanding = u32::try_from(outstanding.max(0)).unwrap_or(u32::MAX);
        let live = entry.expires_at > Instant::now();
        let origin = if entry.is_done() {
            occupied.remove().origin
        } else {
            entry.origin.clone()
        };
        let origin = if live {
            origin
        } else {
            BroadcastOrigin::local()
        };
        (origin, outstanding)
    }

    /// Record that one registered apply has finished.
    ///
    /// `changed` means it changed state, so a `BroadcastStateChange` was
    /// emitted and its fan-out will take the coverage, or already has.
    fn finish(&self, key: &ContractInstanceId, changed: bool) {
        if let dashmap::mapref::entry::Entry::Occupied(mut occupied) = self.entries.entry(*key) {
            let entry = occupied.get_mut();
            entry.active = entry.active.saturating_sub(1);
            if changed {
                entry.owed = entry.owed.saturating_add(1);
            }
            if entry.is_done() {
                occupied.remove();
            }
        }
    }

    /// Age every entry past [`COVERAGE_TTL`].
    ///
    /// The store reads `Instant::now()` directly rather than going through
    /// `TimeSource`, so expiry is otherwise only reachable by sleeping for the
    /// TTL. That would make the expiry branches untestable in practice, which
    /// is how the `min(stale_deadline, now + TTL)` bug in `register` survived
    /// review — it kept the PAST deadline and left every replacement of an
    /// orphaned entry dead on arrival, in the one branch no test could reach.
    #[cfg(test)]
    pub(crate) fn expire_all_for_test(&self) {
        let past = Instant::now() - COVERAGE_TTL - Duration::from_secs(1);
        for mut entry in self.entries.iter_mut() {
            entry.expires_at = past;
        }
        for mut drop in self.dropped.iter_mut() {
            drop.expires_at = past;
        }
    }

    #[cfg(test)]
    pub(crate) fn live_entries(&self) -> usize {
        let now = Instant::now();
        self.entries
            .iter()
            .filter(|entry| entry.expires_at > now)
            .count()
    }

    /// Total entries RESIDENT, live or expired.
    ///
    /// Distinct from [`Self::live_entries`] on purpose: the gap between the two
    /// is what [`SWEEP_THRESHOLD`] exists to bound, and a test that only ever
    /// asked for the live count could not see an expired-entry leak at all.
    #[cfg(test)]
    pub(crate) fn resident_entries(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub(crate) fn resident_drops(&self) -> usize {
        self.dropped.len()
    }

    /// Insert an entry with an explicit deadline, left by an apply that has
    /// finished and whose fan-out has not come.
    ///
    /// `Instant` is not injectable here (no `TimeSource` on this path), so
    /// without a seam there is no way to construct an EXPIRED entry, and the
    /// TTL — the whole orphan backstop — goes untested. It did: the stale-entry
    /// branch in `register` shipped inert because the deadline was `min`-ed
    /// against a past value, and no test could observe it.
    #[cfg(test)]
    pub(crate) fn insert_with_deadline(
        &self,
        key: &ContractInstanceId,
        origin: BroadcastOrigin,
        expires_at: Instant,
    ) {
        self.entries.insert(
            *key,
            CoverageEntry {
                origin,
                expires_at,
                active: 0,
                owed: 1,
            },
        );
    }
}

impl Default for BroadcastCoverageStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Scope guard tying a registered coverage entry to the apply that wrote it.
///
/// Held from before the write until its outcome is known. If the apply
/// changes state, [`Self::keep`] leaves the entry for the fan-out that is about
/// to run; otherwise the drop releases it, so an entry never outlives an apply
/// that will not produce a `BroadcastStateChange`.
///
/// Only the count is released, not this apply's narrowing: the entry stays, as
/// narrow as it is, while another apply relies on it. That costs suppression
/// (safe), whereas deleting it would drop the other apply's barrier (unsafe).
pub(crate) struct CoverageRegistration<'a> {
    store: &'a BroadcastCoverageStore,
    key: ContractInstanceId,
    keep: bool,
}

impl<'a> CoverageRegistration<'a> {
    pub(crate) fn new(
        store: &'a BroadcastCoverageStore,
        key: ContractInstanceId,
        origin: BroadcastOrigin,
    ) -> Self {
        store.register(&key, origin);
        Self {
            store,
            key,
            keep: false,
        }
    }

    /// The apply changed state, so a fan-out is coming. Leave the entry for it.
    pub(crate) fn keep(mut self) {
        self.keep = true;
    }
}

impl Drop for CoverageRegistration<'_> {
    fn drop(&mut self) {
        self.store.finish(&self.key, self.keep);
    }
}

/// For tests of the write paths: each must register its write, so that a relayed
/// update in flight for the same contract cannot narrow its fan-out.
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;

    /// A relayed update of `key` that is still being applied, and whose sender
    /// says it already reached some peer.
    pub(crate) fn relayed_update_in_flight<'a>(
        store: &'a BroadcastCoverageStore,
        key: &ContractInstanceId,
    ) -> CoverageRegistration<'a> {
        let peer = crate::transport::TransportKeypair::new().public().clone();
        let origin = BroadcastOrigin::relayed(
            "127.0.0.1:1".parse().unwrap(),
            HashSet::from([PeerKey::from(peer)]),
        );
        CoverageRegistration::new(store, *key, origin)
    }

    /// Assert that the write just made registered `fan_outs` fan-outs, and that
    /// they skip nobody although `relayed` was in flight. Takes them, standing
    /// in for the event loop.
    pub(crate) fn assert_write_reaches_everyone(
        store: &BroadcastCoverageStore,
        key: &ContractInstanceId,
        relayed: CoverageRegistration<'_>,
        fan_outs: i32,
    ) {
        assert_eq!(
            store.entries.get(key).map(|entry| entry.owed),
            Some(fan_outs),
            "the write must leave coverage for exactly the fan-outs it emits"
        );
        for _ in 0..fan_outs {
            assert_eq!(
                store.take(key),
                BroadcastOrigin::local(),
                "the write's fan-out took the relayed update's covered list"
            );
        }
        drop(relayed);
        assert_eq!(store.resident_entries(), 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::TransportKeypair;

    fn pub_key() -> TransportPublicKey {
        TransportKeypair::new().public().clone()
    }

    fn tx() -> Transaction {
        Transaction::new::<crate::operations::update::UpdateMsg>()
    }

    /// A relayed claim from one fixed sender, so the tests that care about the
    /// `covered` half are not also varying the sender half.
    fn relayed(covered: HashSet<PeerKey>) -> BroadcastOrigin {
        BroadcastOrigin::relayed("127.0.0.1:1".parse().unwrap(), covered)
    }

    fn instance_id() -> ContractInstanceId {
        *crate::operations::test_utils::make_contract_key(1).id()
    }

    /// Replacing an EXPIRED entry must produce a claim the fan-out can use.
    ///
    /// The stale branch of `register` says it "replaces rather than narrows",
    /// but it originally then ran
    /// `existing.expires_at = existing.expires_at.min(expires_at)`. In that
    /// branch `existing.expires_at` is by definition already in the past, so
    /// `min` kept it: the fresh entry was born expired, `take` rejected it, and
    /// the branch was dead. Direction was safe (under-suppression), which is
    /// why nothing noticed — and no test existed that could, since `Instant`
    /// has no seam here.
    ///
    /// Mutation that must make this red: restore the `.min()` in the stale arm.
    #[test]
    fn replacing_a_stale_entry_yields_a_live_claim() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let stale_peer = pub_key();
        let fresh_peer = pub_key();

        // An orphaned entry: registered by an apply whose fan-out never came.
        store.insert_with_deadline(
            &key,
            relayed(HashSet::from([PeerKey::from(stale_peer.clone())])),
            Instant::now() - Duration::from_secs(1),
        );

        store.register(
            &key,
            relayed(HashSet::from([PeerKey::from(fresh_peer.clone())])),
        );

        let taken = store.take(&key);
        assert!(
            taken.covers(&fresh_peer),
            "the replacing apply's coverage must survive — if this is empty the \
             entry was born expired and `take` handed back a local() claim, so \
             the stale-replacement branch is inert"
        );
        assert!(
            !taken.covers(&stale_peer),
            "the orphaned claim must be REPLACED, not merged: no live apply \
             stands behind it"
        );
    }

    /// An entry past its TTL must not suppress anything.
    ///
    /// The other half of the seam above: `take` is what enforces validity, and
    /// deleting its deadline check would make orphaned claims suppress peers
    /// indefinitely — the one way this design can withhold an update from a
    /// peer that needs it.
    #[test]
    fn an_expired_entry_suppresses_nothing() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let peer = pub_key();

        store.insert_with_deadline(
            &key,
            relayed(HashSet::from([PeerKey::from(peer.clone())])),
            Instant::now() - Duration::from_millis(1),
        );

        let taken = store.take(&key);
        assert!(
            !taken.covers(&peer),
            "a claim past COVERAGE_TTL must be ignored; mutation: delete the \
             `expires_at > Instant::now()` guard in `take`"
        );
    }

    /// Orphaned entries must not accumulate without bound.
    ///
    /// `expires_at` governs validity on READ, but until the sweeper existed
    /// nothing governed RESIDENCY: finishing, being taken and same-key
    /// replacement were the only removals, so a contract that registered
    /// coverage and then never fanned out (then: banned contract, dropped
    /// best-effort event) left an entry holding up to MAX_COVERED_PEERS keys
    /// forever — worst exactly under the storm conditions that cause it.
    ///
    /// Mutation that must make this red: make `sweep_expired` a no-op.
    #[test]
    fn expired_entries_are_reclaimed_once_the_map_grows() {
        let store = BroadcastCoverageStore::new();
        let past = Instant::now() - Duration::from_secs(1);

        // Orphan one entry per distinct contract, past the sweep threshold.
        for i in 0..(SWEEP_THRESHOLD + 2) {
            let mut bytes = [0u8; 32];
            bytes[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            store.insert_with_deadline(
                &ContractInstanceId::new(bytes),
                relayed(HashSet::from([PeerKey::from(pub_key())])),
                past,
            );
        }
        assert!(
            store.resident_entries() > SWEEP_THRESHOLD,
            "premise: the map must actually be over the sweep threshold"
        );
        assert_eq!(
            store.live_entries(),
            0,
            "premise: every seeded entry is expired"
        );

        // A new contract's registration is what triggers the sweep.
        let fresh_key = instance_id();
        store.register(
            &fresh_key,
            relayed(HashSet::from([PeerKey::from(pub_key())])),
        );

        assert_eq!(
            store.resident_entries(),
            1,
            "expired entries must be reclaimed, leaving only the live one; \
             found {} resident",
            store.resident_entries()
        );
        assert!(
            store.take(&fresh_key).covered_len() > 0,
            "the sweep must not evict the live entry it ran alongside"
        );
    }

    #[test]
    fn a_named_peer_resolves_and_an_unnamed_one_does_not() {
        let tx = tx();
        let named = pub_key();
        let unnamed = pub_key();
        let covered = CoveredPeers::from_targets(&tx, [&named]);

        let resolved = covered.resolve(&tx, [&named, &unnamed]);

        assert!(resolved.contains(&PeerKey::from(named)));
        assert!(!resolved.contains(&PeerKey::from(unnamed)));
        assert_eq!(resolved.len(), 1);
    }

    /// The hash is transaction-seeded, so the same peer set encodes differently
    /// per broadcast and cannot be correlated across transactions. Guards the
    /// privacy property in this module's rustdoc.
    #[test]
    fn the_same_peer_hashes_differently_under_a_different_transaction() {
        let peer = pub_key();
        let first = CoveredPeers::from_targets(&tx(), [&peer]);
        let second = CoveredPeers::from_targets(&tx(), [&peer]);
        assert_ne!(first, second);
    }

    /// A list resolved under the WRONG transaction must not match. This is the
    /// mechanical reason a relayer cannot replay someone else's list onto a
    /// different broadcast.
    #[test]
    fn a_list_does_not_resolve_under_a_different_transaction() {
        let peer = pub_key();
        let covered = CoveredPeers::from_targets(&tx(), [&peer]);
        assert!(covered.resolve(&tx(), [&peer]).is_empty());
    }

    /// The receive-side cap must bound a list built OUTSIDE `from_targets`.
    ///
    /// `MAX_COVERED_PEERS` was enforced only in `from_targets`, which is sender
    /// self-discipline — a remote peer's list arrives with whatever length it
    /// chose. Every existing test constructs `CoveredPeers` through
    /// `from_targets`, so it was already truncated before `resolve` saw it and
    /// deleting the receive-side `.take()` made nothing red.
    ///
    /// This builds the struct directly, which is the actual threat model (an
    /// oversized list off the wire), so the cap is tested as a property of the
    /// TYPE rather than of one construction path.
    ///
    /// Mutation that must make this red: delete `.take(MAX_COVERED_PEERS)` in
    /// `resolve`.
    #[test]
    fn resolve_bounds_an_oversized_inbound_list() {
        let tx = tx();
        let peers: Vec<TransportPublicKey> =
            (0..(MAX_COVERED_PEERS + 12)).map(|_| pub_key()).collect();

        // Every peer named, bypassing `from_targets`' truncation entirely.
        let mut hashes: Vec<PeerHash> = peers.iter().map(|pk| peer_hash(&tx, pk)).collect();
        hashes.sort_unstable();
        hashes.dedup();
        let oversized = CoveredPeers { hashes };
        assert!(
            oversized.len() > MAX_COVERED_PEERS,
            "premise: the fixture must actually exceed the cap, or this test \
             passes against any implementation"
        );

        let resolved = oversized.resolve(&tx, peers.iter());
        assert!(
            resolved.len() <= MAX_COVERED_PEERS,
            "an inbound list of {} names resolved {} peers; the cap must hold \
             for a list we did not build",
            oversized.len(),
            resolved.len()
        );
    }

    #[test]
    fn covered_peers_over_cap_truncates_rather_than_omitting() {
        let tx = tx();
        let peers: Vec<TransportPublicKey> =
            (0..MAX_COVERED_PEERS * 2).map(|_| pub_key()).collect();
        let covered = CoveredPeers::from_targets(&tx, peers.iter());

        assert_eq!(
            covered.len(),
            MAX_COVERED_PEERS,
            "over-cap must truncate to the cap"
        );
        assert!(
            !covered.is_empty(),
            "over-cap must NEVER degrade to an empty/omitted list — that is \
             indistinguishable from a peer that does not implement this"
        );

        // Every retained entry must still be a genuine member: truncation may
        // only lose suppression, never invent it.
        //
        // The obvious spelling of that — `resolved.iter().all(|p| peers.contains(p))`
        // — cannot fail: `resolve` maps over the candidates it is handed, and
        // the candidates here ARE `peers`, so it is asking whether a subset of a
        // set is in that set. It was there and it proved nothing.
        //
        // What can fail: resolving against candidates the list never named must
        // suppress NOBODY. That is the property "truncation cannot invent
        // suppression" actually rests on, and it goes red if `resolve` ever
        // matched on anything but the tx-seeded hash.
        let resolved = covered.resolve(&tx, peers.iter());
        assert_eq!(resolved.len(), MAX_COVERED_PEERS);

        let strangers: Vec<TransportPublicKey> = (0..8).map(|_| pub_key()).collect();
        let resolved_strangers = covered.resolve(&tx, strangers.iter());
        assert!(
            resolved_strangers.is_empty(),
            "a truncated list resolved against peers it never named suppressed \
             {} of them; truncation may only LOSE suppression, never invent it",
            resolved_strangers.len()
        );
    }

    /// Encoding is canonical: the same peer set produces the same bytes
    /// regardless of the order the originator happened to iterate its targets.
    #[test]
    fn encoding_is_order_independent() {
        let tx = tx();
        let peers: Vec<TransportPublicKey> = (0..8).map(|_| pub_key()).collect();
        let forward = CoveredPeers::from_targets(&tx, peers.iter());
        let backward = CoveredPeers::from_targets(&tx, peers.iter().rev());
        assert_eq!(forward, backward);
    }

    #[test]
    fn a_registered_entry_is_taken_by_the_fan_out() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let peer = PeerKey::from(pub_key());

        CoverageRegistration::new(&store, key, relayed(HashSet::from([peer.clone()]))).keep();
        assert_eq!(store.take(&key), relayed(HashSet::from([peer])));
        assert_eq!(
            store.take(&key),
            BroadcastOrigin::local(),
            "coverage is consumed once"
        );
    }

    /// The load-bearing race property: concurrent registrations for one
    /// contract intersect, so a fan-out can only ever suppress peers that
    /// EVERY live apply agreed were covered.
    #[test]
    fn concurrent_registrations_intersect_and_never_over_suppress() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let shared = PeerKey::from(pub_key());
        let only_first = PeerKey::from(pub_key());
        let only_second = PeerKey::from(pub_key());

        store.register(
            &key,
            relayed(HashSet::from([shared.clone(), only_first.clone()])),
        );
        store.register(
            &key,
            relayed(HashSet::from([shared.clone(), only_second.clone()])),
        );

        let taken = store.take(&key);
        assert_eq!(taken, relayed(HashSet::from([shared])));
        assert!(!taken.covers(&only_first.0));
        assert!(!taken.covers(&only_second.0));
    }

    /// A client-local apply registers an EMPTY set, which must collapse any
    /// concurrent relayed coverage to nothing — a local update must never be
    /// suppressed against a list that belongs to someone else's broadcast.
    #[test]
    fn an_empty_registration_collapses_concurrent_coverage() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();

        store.register(&key, relayed(HashSet::from([PeerKey::from(pub_key())])));
        store.register(&key, BroadcastOrigin::local());

        assert_eq!(store.take(&key).covered_len(), 0);
    }

    #[test]
    fn a_no_change_apply_releases_its_registration() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let peer = PeerKey::from(pub_key());

        {
            let _registration =
                CoverageRegistration::new(&store, key, relayed(HashSet::from([peer])));
            assert_eq!(store.live_entries(), 1);
        }

        assert_eq!(
            store.live_entries(),
            0,
            "an apply that does not change state must not leave coverage \
             behind for an unrelated fan-out to consume"
        );
        assert_eq!(store.take(&key).covered_len(), 0);
    }

    #[test]
    fn a_changed_apply_keeps_its_registration_for_the_fan_out() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let peer = PeerKey::from(pub_key());

        {
            let registration =
                CoverageRegistration::new(&store, key, relayed(HashSet::from([peer.clone()])));
            registration.keep();
        }

        assert_eq!(store.take(&key), relayed(HashSet::from([peer])));
    }

    /// Regression test for the `min(past_deadline, now + TTL)` bug.
    ///
    /// When `register` finds an EXPIRED entry it replaces the claim — but it
    /// used to keep the earlier of the two deadlines, which for an expired
    /// entry is the past one. The fresh claim was therefore expired the instant
    /// it was written, and the branch whose comment says it must not discard
    /// this apply's coverage discarded exactly that. Direction was safe
    /// (under-suppression), which is why nothing else caught it.
    #[test]
    fn replacing_an_expired_entry_leaves_the_new_claim_usable() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let orphaned = PeerKey::from(pub_key());
        let live = PeerKey::from(pub_key());

        CoverageRegistration::new(&store, key, relayed(HashSet::from([orphaned.clone()]))).keep();
        store.expire_all_for_test();
        store.register(&key, relayed(HashSet::from([live.clone()])));

        let taken = store.take(&key);
        assert!(
            taken.covers(&live.0),
            "the replacement claim must be usable; it was written after the \
             stale one expired and belongs to a live apply"
        );
        assert!(
            !taken.covers(&orphaned.0),
            "the orphaned claim must not survive its replacement"
        );
    }

    /// Two concurrent applies delivered by DIFFERENT senders must not leave
    /// either sender excluded.
    ///
    /// The covered sets narrow by intersection, but the sender is a single
    /// value with no meaningful intersection: keeping either one would exclude
    /// a peer that did not send the update this fan-out belongs to, which is
    /// over-suppression. `narrow` therefore drops it.
    #[test]
    fn narrow_drops_a_disagreeing_sender() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let shared = PeerKey::from(pub_key());
        let first: SocketAddr = "127.0.0.1:1".parse().unwrap();
        let second: SocketAddr = "127.0.0.1:2".parse().unwrap();

        store.register(
            &key,
            BroadcastOrigin::relayed(first, HashSet::from([shared.clone()])),
        );
        store.register(
            &key,
            BroadcastOrigin::relayed(second, HashSet::from([shared.clone()])),
        );

        let taken = store.take(&key);
        assert_eq!(
            taken.sender(),
            None,
            "with two candidate senders we cannot tell which delivery this \
             fan-out belongs to, so neither may be excluded"
        );
        assert!(
            taken.covers(&shared.0),
            "the agreed coverage survives; only the sender is dropped"
        );
    }

    /// The same sender registering twice keeps its exclusion — otherwise the
    /// test above would pass against a `narrow` that unconditionally cleared
    /// the sender, and the exclusion would be silently inert under any
    /// concurrency at all.
    #[test]
    fn narrow_keeps_an_agreeing_sender() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let sender: SocketAddr = "127.0.0.1:1".parse().unwrap();

        store.register(&key, BroadcastOrigin::relayed(sender, HashSet::new()));
        store.register(&key, BroadcastOrigin::relayed(sender, HashSet::new()));

        assert_eq!(store.take(&key).sender(), Some(&sender));
    }

    /// The wire type must survive a bincode round trip with real content — the
    /// unit tests otherwise only ever construct it in-process, and the wire
    /// pin in `update.rs` only ever embeds an EMPTY list.
    #[test]
    fn covered_peers_round_trips_over_the_wire_with_content() {
        let tx = tx();
        let peers: Vec<TransportPublicKey> = (0..17).map(|_| pub_key()).collect();
        let covered = CoveredPeers::from_targets(&tx, peers.iter());

        let bytes = bincode::serialize(&covered).expect("serialize");
        let decoded: CoveredPeers = bincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(decoded, covered);
        assert_eq!(decoded.resolve(&tx, peers.iter()).len(), peers.len());

        // The size claim that the whole exact-list-beats-Bloom argument rests
        // on: at the fleet median fan-out of 17 the encoding must stay in the
        // ~144-byte range the design compared against the Bloom's 144.
        assert_eq!(
            bytes.len(),
            8 + 17 * 8,
            "17 eight-byte hashes plus bincode's u64 length prefix; if this \
             grows, the cost argument against the retired Bloom design moves \
             with it"
        );
    }

    #[test]
    fn coverage_for_one_contract_does_not_leak_into_another() {
        let store = BroadcastCoverageStore::new();
        let first = instance_id();
        let second = *crate::operations::test_utils::make_contract_key(2).id();
        assert_ne!(first, second);

        store.register(&first, relayed(HashSet::from([PeerKey::from(pub_key())])));
        assert_eq!(store.take(&second), BroadcastOrigin::local());
    }

    /// A no-change apply must not drop the barrier of an apply still in flight.
    ///
    /// A client's own update registers `local()` so that nothing can suppress
    /// its fan-out. A relayed no-change apply (about 97% of relayed applies)
    /// then used to delete the shared entry when it finished, a third apply
    /// registered its list in the empty slot, and the client update's fan-out
    /// took that list and skipped peers that had never seen the update.
    #[test]
    fn no_change_apply_does_not_drop_a_concurrent_applys_barrier() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let claim = || relayed(HashSet::from([PeerKey::from(pub_key())]));

        let local = CoverageRegistration::new(&store, key, BroadcastOrigin::local());
        let no_change = CoverageRegistration::new(&store, key, claim());
        drop(no_change);
        let _third = CoverageRegistration::new(&store, key, claim());
        local.keep();

        assert_eq!(
            store.take(&key),
            BroadcastOrigin::local(),
            "the client update's fan-out must not use another apply's claim"
        );
    }

    /// The same barrier must survive another apply's fan-out, which used to
    /// delete the shared entry when it took its coverage.
    #[test]
    fn fan_out_take_does_not_drop_an_in_flight_applys_barrier() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let claim = || relayed(HashSet::from([PeerKey::from(pub_key())]));

        let local = CoverageRegistration::new(&store, key, BroadcastOrigin::local());
        CoverageRegistration::new(&store, key, claim()).keep();
        assert_eq!(store.take(&key), BroadcastOrigin::local());
        let third = CoverageRegistration::new(&store, key, claim());
        local.keep();

        assert_eq!(
            store.take(&key),
            BroadcastOrigin::local(),
            "the client update's fan-out must not use another apply's claim"
        );
        drop(third);
        assert_eq!(store.resident_entries(), 0);
    }

    /// The event loop can take the coverage before `update_contract` resumes
    /// and calls `keep`. That order must not leave an entry behind.
    #[test]
    fn a_take_before_keep_leaves_no_entry() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let origin = relayed(HashSet::from([PeerKey::from(pub_key())]));

        let registration = CoverageRegistration::new(&store, key, origin.clone());
        assert_eq!(store.take(&key), origin);
        registration.keep();

        assert_eq!(store.resident_entries(), 0);
        assert_eq!(store.take(&key), BroadcastOrigin::local());
    }

    /// Replacing a stale entry must also forget the fan-out that never came, or
    /// the entry outlives the new apply and narrows every later one.
    #[test]
    fn replacing_a_stale_entry_forgets_its_missing_fan_out() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();

        CoverageRegistration::new(&store, key, BroadcastOrigin::local()).keep();
        store.expire_all_for_test();
        let origin = relayed(HashSet::from([PeerKey::from(pub_key())]));
        CoverageRegistration::new(&store, key, origin.clone()).keep();

        assert_eq!(store.take(&key), origin);
        assert_eq!(store.resident_entries(), 0);
    }

    /// A fan-out from a write that is no longer registered, because its caller
    /// stopped waiting for it, counts one
    /// take too many. That must not leave the entry behind.
    #[test]
    fn an_unregistered_take_leaves_no_entry() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let claim = relayed(HashSet::from([PeerKey::from(pub_key())]));

        let no_change = CoverageRegistration::new(&store, key, claim);
        store.take(&key);
        drop(no_change);

        assert_eq!(store.resident_entries(), 0);
    }

    /// After a dropped fan-out, the next one goes to everybody: a relayed list
    /// says who got the relayed update, not who got the dropped state. The one
    /// after that is suppressed as usual.
    #[test]
    fn a_dropped_fan_out_widens_the_next_one_once() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let origin = relayed(HashSet::from([PeerKey::from(pub_key())]));

        CoverageRegistration::new(&store, key, origin.clone()).keep();
        store.fan_out_dropped(&key);
        assert_eq!(store.resident_entries(), 0);

        CoverageRegistration::new(&store, key, origin.clone()).keep();
        assert_eq!(store.take(&key), BroadcastOrigin::local());
        assert_eq!(store.resident_drops(), 0);

        CoverageRegistration::new(&store, key, origin.clone()).keep();
        assert_eq!(store.take(&key), origin);
    }

    /// A fan-out queued before the drop carries an older state, so it does not
    /// make up for it. The first one emitted after the drop still must.
    #[test]
    fn a_fan_out_queued_before_a_drop_does_not_make_up_for_it() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let origin = relayed(HashSet::from([PeerKey::from(pub_key())]));

        CoverageRegistration::new(&store, key, origin.clone()).keep();
        // The executor emits, and so drops, before the apply is finished.
        let dropped = CoverageRegistration::new(&store, key, origin.clone());
        store.fan_out_dropped(&key);
        dropped.keep();
        CoverageRegistration::new(&store, key, origin.clone()).keep();

        assert_eq!(store.take(&key), BroadcastOrigin::local(), "queued before");
        assert_eq!(store.take(&key), BroadcastOrigin::local(), "emitted after");
        assert_eq!(store.resident_drops(), 0);
        assert_eq!(store.resident_entries(), 0);
    }

    /// A drop on one contract leaves the others alone, stops mattering once the
    /// heartbeat has run, and does not stay in memory for ever.
    #[test]
    fn a_dropped_fan_out_is_per_contract_and_expires() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let other = *crate::operations::test_utils::make_contract_key(2).id();
        let origin = relayed(HashSet::from([PeerKey::from(pub_key())]));

        store.fan_out_dropped(&key);
        CoverageRegistration::new(&store, other, origin.clone()).keep();
        assert_eq!(store.take(&other), origin);
        assert_eq!(store.resident_drops(), 1);

        store.expire_all_for_test();
        CoverageRegistration::new(&store, key, origin.clone()).keep();
        assert_eq!(store.take(&key), origin);
        assert_eq!(store.resident_drops(), 0);

        for i in 0..=MAX_DROPPED_FAN_OUTS as u64 {
            let mut bytes = [0u8; 32];
            bytes[0..8].copy_from_slice(&i.to_le_bytes());
            store.fan_out_dropped(&ContractInstanceId::new(bytes));
        }
        assert_eq!(store.resident_drops(), MAX_DROPPED_FAN_OUTS);
        store.fan_out_dropped(&key);
        store.fan_out_dropped(&key);
        assert_eq!(store.resident_drops(), MAX_DROPPED_FAN_OUTS);
        CoverageRegistration::new(&store, key, origin.clone()).keep();
        assert_eq!(
            store.take(&key),
            BroadcastOrigin::local(),
            "a full table forgets the oldest drop, not the newest"
        );
        store.expire_all_for_test();
        store.fan_out_dropped(&other);
        assert_eq!(store.resident_drops(), MAX_DROPPED_FAN_OUTS);
        store.fan_out_dropped(&key);
        assert_eq!(store.resident_drops(), 2, "expired drops are swept");
    }

    /// An apply that changes state without emitting an event is settled by the
    /// executor before the apply finishes, and leaves nothing behind.
    #[test]
    fn a_changed_apply_without_a_fan_out_leaves_no_entry() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();

        let registration = CoverageRegistration::new(&store, key, BroadcastOrigin::local());
        store.no_fan_out(&key);
        registration.keep();

        assert_eq!(store.resident_entries(), 0);
    }

    /// An apply can wait in the contract handler for longer than the TTL. Its
    /// barrier must outlast that: the next registration narrows the expired
    /// entry instead of replacing it, and gives it a new deadline so that the
    /// coverage both applies agree on is still used.
    #[test]
    fn an_expired_entry_with_an_apply_in_flight_is_narrowed_not_replaced() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let shared = PeerKey::from(pub_key());
        let only_slow = PeerKey::from(pub_key());
        let only_next = PeerKey::from(pub_key());

        let slow = CoverageRegistration::new(
            &store,
            key,
            relayed(HashSet::from([shared.clone(), only_slow])),
        );
        store.expire_all_for_test();
        let next = CoverageRegistration::new(
            &store,
            key,
            relayed(HashSet::from([shared.clone(), only_next])),
        );
        slow.keep();
        next.keep();

        let agreed = relayed(HashSet::from([shared]));
        assert_eq!(store.take(&key), agreed);
        assert_eq!(store.take(&key), agreed);
        assert_eq!(store.resident_entries(), 0);
    }

    /// The sweep must not reclaim the barrier of an apply still in flight, and
    /// the exemption must end with the apply.
    #[test]
    fn the_sweep_spares_an_expired_entry_only_while_its_apply_is_in_flight() {
        let store = BroadcastCoverageStore::new();
        let key = instance_id();
        let in_flight = CoverageRegistration::new(&store, key, BroadcastOrigin::local());
        for i in 0..=SWEEP_THRESHOLD {
            let mut bytes = [0u8; 32];
            bytes[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            CoverageRegistration::new(
                &store,
                ContractInstanceId::new(bytes),
                BroadcastOrigin::local(),
            )
            .keep();
        }
        store.expire_all_for_test();

        store.sweep_expired(Instant::now());
        assert_eq!(
            store.resident_entries(),
            1,
            "only the entry with an apply in flight may survive the sweep"
        );

        drop(in_flight);
        assert_eq!(store.resident_entries(), 0);
    }

    /// Every interleaving of three applies to one contract: no fan-out may use
    /// coverage its own apply did not claim, and nothing stays behind.
    ///
    /// Each apply registers, then finishes. One that changed state also has a
    /// fan-out, which can take the coverage before or after the apply finishes.
    #[test]
    fn no_interleaving_of_applies_over_suppresses_or_leaks() {
        #[derive(Clone, Copy, Debug)]
        enum Step {
            Register,
            Take,
            Finish,
        }
        use Step::{Finish, Register, Take};
        // (steps, whether the apply changed state)
        const APPLIES: [(&[Step], bool); 3] = [
            (&[Register, Finish], false),
            (&[Register, Finish, Take], true),
            (&[Register, Take, Finish], true),
        ];

        /// Every order in which three applies' steps can be merged.
        fn schedules(
            remaining: [usize; 3],
            prefix: &mut Vec<usize>,
            visit: &mut impl FnMut(&[usize]),
        ) {
            if remaining == [0; 3] {
                visit(prefix);
                return;
            }
            for apply in 0..3 {
                if remaining[apply] > 0 {
                    let mut rest = remaining;
                    rest[apply] -= 1;
                    prefix.push(apply);
                    schedules(rest, prefix, visit);
                    prefix.pop();
                }
            }
        }

        let key = instance_id();
        let shared = PeerKey::from(pub_key());
        // The first apply is a client's own update; the others are relayed by
        // different peers with overlapping lists.
        let origins = [
            BroadcastOrigin::local(),
            BroadcastOrigin::relayed(
                "127.0.0.1:1".parse().unwrap(),
                HashSet::from([shared.clone(), PeerKey::from(pub_key())]),
            ),
            BroadcastOrigin::relayed(
                "127.0.0.1:2".parse().unwrap(),
                HashSet::from([shared, PeerKey::from(pub_key())]),
            ),
        ];

        let mut checked = 0usize;
        for kinds in 0..APPLIES.len().pow(3) {
            let applies = [kinds % 3, kinds / 3 % 3, kinds / 9].map(|kind| APPLIES[kind]);
            let lengths = applies.map(|(steps, _)| steps.len());
            schedules(lengths, &mut Vec::new(), &mut |schedule| {
                let store = BroadcastCoverageStore::new();
                let mut guards = [None, None, None];
                let mut next_step = [0usize; 3];
                for &apply in schedule {
                    let (steps, changed) = applies[apply];
                    let own = &origins[apply];
                    match steps[next_step[apply]] {
                        Register => {
                            guards[apply] =
                                Some(CoverageRegistration::new(&store, key, own.clone()));
                        }
                        Take => {
                            let taken = store.take(&key);
                            assert!(
                                taken.covered.is_subset(&own.covered)
                                    && (taken.sender.is_none() || taken.sender == own.sender),
                                "apply {apply} used a claim that is not its own: \
                                 applies {applies:?}, schedule {schedule:?}"
                            );
                        }
                        Finish => {
                            let guard = guards[apply].take().expect("registered first");
                            if changed {
                                guard.keep();
                            }
                        }
                    }
                    next_step[apply] += 1;
                }
                assert_eq!(
                    store.resident_entries(),
                    0,
                    "entry left behind: applies {applies:?}, schedule {schedule:?}"
                );
                checked += 1;
            });
        }
        assert!(checked > 10_000, "premise: only {checked} schedules ran");
    }
}
