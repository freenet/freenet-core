//! Originator-side backoff for SUBSCRIBE and GET of a contract the network
//! has just reported NotFound (#6782).
//!
//! # Problem
//!
//! A local app (on 2026-12-10, through a delegate) asked for a contract that
//! was never PUT, about once a minute, for hours. Each request cost one GET
//! (4 attempts) and one SUBSCRIBE (about 23 attempts), and every attempt
//! walked the full HTL before answering NotFound. One client produced about
//! 30k `subscribe_request` events an hour across 235 peers. Nothing at the
//! originating node remembered the previous NotFound.
//!
//! # What this does
//!
//! After an originator GET or SUBSCRIBE for key K ends with conclusive
//! evidence of absence, K is counted. Conclusive means every
//! attempt the search sent was answered by a genuine NotFound for K
//! ([`AbsenceEvidence`]): a search in which any attempt timed out, failed to
//! send, lost its peer, or got a reply for another key records nothing,
//! whatever the other attempts said. Only attempts this node actually
//! forwarded to a remote peer count: a NotFound the node produced itself
//! because it had no peer to ask (an isolated node) is not evidence. GET and
//! SUBSCRIBE apply the same rule.
//!
//! A key is suppressed only once it has ARMED: [`ARMING_RECORDS`] (3)
//! conclusive records for it, all inside [`ARMING_SPAN`] (120 s), with no
//! success or clear between them. The first two records suppress nothing, so
//! an app's own retry ladder (River's invite accept waits 3, 6, 12 and 20 s
//! between GETs of a room another node may still be publishing; riverctl
//! repeats a GET at once to guard against an older generation) reaches the
//! network every time. Once armed, a later request for K from THIS node's
//! clients or delegates within the window is answered NotFound locally,
//! without sending anything. The first window is [`ARMED_BASE_WINDOW`] (10 s),
//! and the window doubles on each NotFound recorded after the previous window
//! ended ([`MAX_WINDOW`] at most), with jitter. The 120 s span applies to
//! arming only: an armed key stays armed, and the strike count starts over
//! only once the key has gone [`FORGET_AFTER`] without a NotFound. A NotFound
//! recorded while the window is still running (a search that started before
//! the window did) leaves the window as it is.
//!
//! Concurrent SUBSCRIBEs for one key from this node are coalesced: one walks
//! the network, the others wait for it to end (at most [`FOLLOWER_WAIT_MAX`])
//! and then re-check ([`SubscribeFlights`]). Without that, N requests issued
//! together all walk before the first NotFound is recorded. A waiter re-checks
//! in two steps: if the key is armed, the window answers it; if the leader
//! recorded a conclusive NotFound after the waiter joined (any conclusive
//! record for the key made after it joined counts, not only its leader's),
//! the waiter shares that answer even though the key has not armed ([`answer_follower_from_leader`]:
//! counted as suppressed, no strike), so N concurrent requests cost one walk
//! on a fresh key too. A waiter that finds neither walks itself, in parallel
//! with the other waiters; it does not queue behind them. So when the
//! leader's search was inconclusive, there is no coalescing for that round,
//! by design: the leader learned nothing that would let the waiters skip
//! their own search, and the backoff, not the coalescing, is what bounds
//! repeated requests. A contract held locally is never coalesced.
//!
//! # What it does not do
//!
//! It never answers for another node. Relays are untouched, so a contract
//! PUT anywhere is findable network-wide as soon as it is stored (hosting
//! invariant 5); only this node's own repeat requests wait. It never
//! suppresses a request for a contract held locally: the gate checks the
//! local store first and clears the entry if a copy is there, so anything
//! that brings the contract to this node (a local PUT, a GET, an UPDATE
//! fetch, a subscription) ends the backoff immediately. A PUT of K
//! elsewhere is seen by this node's next request after the window ends, so
//! the longest this node can keep answering NotFound for a contract that now
//! exists is [`MAX_WINDOW`].
//!
//! Renewals and directed subscribes are not gated and do not record: both
//! are sent by a node that already knows the contract exists.
//!
//! A SUBSCRIBE on a node with no peers to ask ends (`NoHostingPeers`) before
//! it searches. That exit is deliberately not counted as an inconclusive
//! search: no search ran, so there is nothing to count.
//!
//! # Limits that come with it
//!
//! - A relay also answers NotFound when it refuses a request for overload or
//!   admission, and the wire does not say which. Requiring EVERY attempt to
//!   be a NotFound (up to four for a GET, several for a SUBSCRIBE) makes a
//!   record from overload alone unlikely, but not impossible.
//! - A NotFound caused by a PUT still in flight on another node counts as
//!   absence. Three such misses inside two minutes arm the key, and its first
//!   window is [`ARMED_BASE_WINDOW`] with jitter, 8 to 12 s (12 s at worst),
//!   so an app that asks for a contract a moment before another node
//!   finishes PUTting it waits at most that long after the third miss (and
//!   not at all for the first two). A PUT from this node clears the entry.
//! - Records count per key, not per caller, so an app's retry ladder can
//!   meet a key that earlier requests (an invite preview, a previous run, a
//!   different local app) already took to record 1 or 2. riverctl's re-key
//!   probe, which repeats a GET at once to guard against an older
//!   generation, can then find the key armed and have the repeat answered
//!   from the cache. Arming narrows this exposure (it needed two earlier
//!   records inside two minutes, where one record used to be enough) but does
//!   not remove it; the caller-side remedy is to space the repeat beyond the
//!   window.
//! - A loop slower than about 60 s between records never arms: arming
//!   compares record n with record n-2 inside [`ARMING_SPAN`]. That is
//!   deliberate. Such a loop costs at most about 60 walks an hour per key,
//!   the rate before #6807, and widening the span would arm on riverctl
//!   reruns and page reloads, the retries this rule exists to let through.
//! - The cache is per node, not per client: one local app's NotFound backs
//!   off every local app asking for the same key.
//! - A request answered locally emits no GET/SUBSCRIBE terminal telemetry
//!   event and no `record_op_result`: it never left the node, and counting it
//!   as a network outcome would skew the success and not-found rates. It is
//!   counted instead in the router snapshot's
//!   `not_found_backoff_suppressed_total`. Fleet not-found counts drop by
//!   the requests this suppresses.
//! - The rule that every attempt must be a NotFound can miss a repeating
//!   request for a missing key, for example when one attempt per search
//!   times out. Each exhausted search that records nothing is counted in the
//!   router snapshot's `not_found_backoff_inconclusive_total`, so a loop the
//!   rule does not catch shows there.
//!
//! # Bounds
//!
//! At most [`MAX_ENTRIES`] keys, each a fixed-size value (a strike count and
//! four instants), so the map is bounded in bytes as well as entries. When
//! full, entries whose window has ended are dropped first, then the entries
//! whose windows end soonest, in a batch ([`EVICT_BATCH`]) so a full map
//! does not cost a scan on every insert. Dropping a live entry is logged at
//! INFO: it means the node is being asked for more missing keys than the
//! map holds. Unarmed entries have no window, so they go before armed ones
//! and their arming progress is lost: under that pressure a key needs its
//! three records again.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use dashmap::DashMap;
use freenet_stdlib::prelude::ContractInstanceId;
use tokio::time::Instant;

use crate::config::GlobalRng;
use crate::node::OpManager;

/// Conclusive NotFounds a key needs before it is suppressed at all. Records
/// before the last one suppress nothing: an app that retries a lookup a few
/// times (an invite accepted while the room is still being published, a
/// duplicate GET that guards against an older generation) must reach the
/// network every time.
pub(crate) const ARMING_RECORDS: usize = 3;

/// All [`ARMING_RECORDS`] must fall within this span for the key to arm.
/// Applies to arming only: an armed key stays armed until [`FORGET_AFTER`].
pub(crate) const ARMING_SPAN: Duration = Duration::from_secs(120);

/// First window once a key has armed.
pub(crate) const ARMED_BASE_WINDOW: Duration = Duration::from_secs(10);

/// Longest window. Also the longest this node answers NotFound for a
/// contract that was PUT elsewhere after the NotFound was recorded.
pub(crate) const MAX_WINDOW: Duration = Duration::from_secs(240);

/// A key with no NotFound recorded for this long starts again from nothing:
/// unarmed, with no records.
pub(crate) const FORGET_AFTER: Duration = Duration::from_secs(2 * 240);

/// Most keys remembered at once.
pub(crate) const MAX_ENTRIES: usize = 4096;

/// How many entries one eviction pass removes when the map is full.
pub(crate) const EVICT_BATCH: usize = MAX_ENTRIES / 8;

/// Longest a SUBSCRIBE waits for another SUBSCRIBE of the same key to end
/// before walking the network itself.
pub(crate) const FOLLOWER_WAIT_MAX: Duration = crate::config::OPERATION_TTL;

/// Jitter applied to each window, as a multiplier range (at least the
/// plus-or-minus 20% the retry/backoff rule asks for).
const JITTER: std::ops::Range<f64> = 0.8..1.2;

#[derive(Clone, Copy, Debug)]
struct Entry {
    /// True once [`ARMING_RECORDS`] conclusive NotFounds fell within
    /// [`ARMING_SPAN`]. Nothing is suppressed before that.
    armed: bool,
    /// While unarmed: the (up to two) most recent records, oldest first; the
    /// next one arms the key if it is within [`ARMING_SPAN`] of the first.
    earlier: [Option<Instant>; ARMING_RECORDS - 1],
    /// Once armed: windows applied so far (the arming record's is the first).
    /// Zero while unarmed.
    strikes: u32,
    /// When the latest NotFound was recorded.
    last_not_found: Instant,
    /// Requests before this instant are answered locally. Equal to
    /// `last_not_found` while unarmed.
    until: Instant,
    /// Sequence number of the latest record (see [`NotFoundBackoff::mark`]).
    seq: u64,
}

impl Entry {
    fn fresh(now: Instant) -> Self {
        Self {
            armed: false,
            earlier: [None; ARMING_RECORDS - 1],
            strikes: 0,
            last_not_found: now,
            until: now,
            seq: 0,
        }
    }
}

/// What one originator search learned about whether its key exists. Fed by
/// the GET and SUBSCRIBE drivers, so both apply one rule.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct AbsenceEvidence {
    /// Attempts sent to the network.
    sent: u32,
    /// Attempts answered by a NotFound for the requested key.
    not_found: u32,
}

impl AbsenceEvidence {
    /// Call once per attempt, when it is sent.
    pub(crate) fn attempt_sent(&mut self) {
        self.sent = self.sent.saturating_add(1);
    }

    /// Call when an attempt is answered by a NotFound for the requested key.
    /// A reply for another key is not one.
    pub(crate) fn not_found_reply(&mut self) {
        self.not_found = self.not_found.saturating_add(1);
    }

    /// True only when attempts were sent and every one of them was answered
    /// by a NotFound. At least one attempt must have been sent: a search that
    /// sent nothing (`sent == 0`) proves nothing. A timeout, a failed send, a lost peer or a wrong-key
    /// reply leaves an attempt without one, so the search proves nothing.
    pub(crate) fn is_conclusive(&self) -> bool {
        self.sent > 0 && self.not_found == self.sent
    }
}

/// Per-node negative cache of keys the network reported NotFound. Lives on
/// `Ring` so it is per-node in simulations and parallel tests.
#[derive(Debug)]
pub(crate) struct NotFoundBackoff {
    entries: DashMap<ContractInstanceId, Entry>,
    /// Requests answered NotFound locally instead of being sent. Counted by
    /// [`suppress_if_recently_not_found`], the function that decides.
    suppressed: AtomicU64,
    /// Exhausted searches that recorded nothing because they were not all
    /// NotFound. Counted by [`record_if_conclusive`], the function that
    /// decides.
    inconclusive: AtomicU64,
    /// Sequence number of the latest record on this node, over all keys.
    record_seq: AtomicU64,
    flights: SubscribeFlights,
}

impl Default for NotFoundBackoff {
    fn default() -> Self {
        Self {
            entries: crate::util::compact_dashmap::compact_dashmap(),
            suppressed: AtomicU64::new(0),
            inconclusive: AtomicU64::new(0),
            record_seq: AtomicU64::new(0),
            flights: SubscribeFlights::default(),
        }
    }
}

impl NotFoundBackoff {
    /// Window for the `strikes`-th window since the key armed (1 is the
    /// arming record), before jitter.
    pub(crate) fn base_window(strikes: u32) -> Duration {
        let doublings = strikes.saturating_sub(1).min(16);
        ARMED_BASE_WINDOW
            .saturating_mul(1u32 << doublings)
            .min(MAX_WINDOW)
    }

    /// Record a network NotFound for `id` at `now`, with a jitter multiplier
    /// drawn from [`JITTER`]. Returns the window applied (zero while the key
    /// is not armed).
    pub(crate) fn record_not_found(&self, id: ContractInstanceId, now: Instant) -> Duration {
        let jitter: f64 = GlobalRng::random_range(JITTER);
        self.record_not_found_with_jitter(id, now, jitter)
    }

    /// [`Self::record_not_found`] with the jitter multiplier given, for
    /// tests. A window is `base_window(strikes) * jitter`, never more than
    /// [`MAX_WINDOW`].
    ///
    /// The first [`ARMING_RECORDS`] - 1 records suppress nothing. The record
    /// that completes [`ARMING_RECORDS`] inside [`ARMING_SPAN`] arms the key
    /// and opens its first window ([`ARMED_BASE_WINDOW`]); a third record
    /// outside the span slides the span forward instead. Once armed, each
    /// record after the previous window ended doubles the window, and the
    /// span no longer matters: only [`FORGET_AFTER`] without a NotFound ends
    /// it, so a client retrying every 240 s cannot step out of suppression.
    ///
    /// A NotFound recorded while an armed key's window is still running
    /// changes neither the strike count nor the window, and returns the time
    /// left. It does refresh `last_not_found`, which moves the
    /// [`FORGET_AFTER`] horizon later: the key was still missing at that
    /// time. Such a record comes from a search that started before the
    /// window did (a coalesced SUBSCRIBE that waited out
    /// [`FOLLOWER_WAIT_MAX`], or one that walked because the local store did
    /// not answer), so it is the same absence the window already covers.
    /// Counting it would let N concurrent searches push the window straight
    /// to [`MAX_WINDOW`].
    pub(crate) fn record_not_found_with_jitter(
        &self,
        id: ContractInstanceId,
        now: Instant,
        jitter: f64,
    ) -> Duration {
        if !self.entries.contains_key(&id) && self.entries.len() >= MAX_ENTRIES {
            self.evict_batch(now);
        }
        let seq = self.record_seq.fetch_add(1, Ordering::SeqCst) + 1;
        let mut entry = self.entries.entry(id).or_insert(Entry::fresh(now));
        entry.seq = seq;
        if entry.armed && now < entry.until {
            entry.last_not_found = now;
            return entry.until - now;
        }
        if now.saturating_duration_since(entry.last_not_found) >= FORGET_AFTER {
            *entry = Entry::fresh(now);
            entry.seq = seq;
        }
        let strikes = if entry.armed {
            entry.strikes.saturating_add(1)
        } else {
            match entry.earlier {
                [None, _] => {
                    entry.earlier[0] = Some(now);
                    0
                }
                [Some(_), None] => {
                    entry.earlier[1] = Some(now);
                    0
                }
                [Some(first), Some(second)] => {
                    if now.saturating_duration_since(first) <= ARMING_SPAN {
                        entry.armed = true;
                        1
                    } else {
                        // Not three inside the span: slide it forward.
                        entry.earlier = [Some(second), Some(now)];
                        0
                    }
                }
            }
        };
        if strikes == 0 {
            entry.last_not_found = now;
            entry.until = now;
            return Duration::ZERO;
        }
        let window = Self::base_window(strikes)
            .mul_f64(jitter.clamp(JITTER.start, JITTER.end))
            .min(MAX_WINDOW);
        entry.strikes = strikes;
        entry.last_not_found = now;
        entry.until = now + window;
        window
    }

    /// Time left in `id`'s window at `now`, or `None` if requests for it may
    /// go to the network.
    pub(crate) fn remaining(&self, id: &ContractInstanceId, now: Instant) -> Option<Duration> {
        let entry = self.entries.get(id)?;
        (now < entry.until).then(|| entry.until - now)
    }

    /// A point in this node's sequence of records. [`Self::recorded_since`]
    /// tells whether a later record exists for a key. Sequence numbers, not
    /// instants: under paused or coarse time a record made before a caller
    /// joined can share its instant, and a sequence number cannot tie.
    pub(crate) fn mark(&self) -> u64 {
        self.record_seq.load(Ordering::SeqCst)
    }

    /// True if a conclusive NotFound for `id` (armed or not, in-window or
    /// not) was recorded after `mark` and the entry still exists: a clear, a
    /// PUT or a success since then removes it.
    pub(crate) fn recorded_since(&self, id: &ContractInstanceId, mark: u64) -> bool {
        self.entries.get(id).is_some_and(|e| e.seq > mark)
    }

    /// Forget `id`: the contract is known to exist.
    pub(crate) fn clear(&self, id: &ContractInstanceId) {
        self.entries.remove(id);
    }

    /// Requests answered NotFound locally so far.
    pub(crate) fn suppressed_total(&self) -> u64 {
        self.suppressed.load(Ordering::Relaxed)
    }

    /// Exhausted searches that recorded nothing so far.
    pub(crate) fn inconclusive_total(&self) -> u64 {
        self.inconclusive.load(Ordering::Relaxed)
    }

    /// Copy this cache's counters into a router snapshot.
    pub(crate) fn fill_router_snapshot(&self, snapshot: &mut crate::router::RouterSnapshotInfo) {
        snapshot.not_found_backoff_suppressed_total = Some(self.suppressed_total());
        snapshot.not_found_backoff_inconclusive_total = Some(self.inconclusive_total());
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn flights(&self) -> &SubscribeFlights {
        &self.flights
    }

    /// Make room: drop every entry whose window has ended and that is past
    /// [`FORGET_AFTER`]; if that frees fewer than [`EVICT_BATCH`], drop the
    /// entries whose windows end soonest until it has.
    fn evict_batch(&self, now: Instant) {
        // Collect first, remove after: removing while iterating would
        // deadlock on the shard guard.
        let mut candidates: Vec<(ContractInstanceId, Instant, bool)> = self
            .entries
            .iter()
            .map(|e| {
                let forgettable = now >= e.until
                    && now.saturating_duration_since(e.last_not_found) >= FORGET_AFTER;
                (*e.key(), e.until, forgettable)
            })
            .collect();
        // Forgettable first, then by window end.
        candidates.sort_by_key(|(_, until, forgettable)| (!*forgettable, *until));
        let forgettable = candidates.iter().filter(|c| c.2).count();
        let to_remove = forgettable.max(EVICT_BATCH);
        let mut live_dropped = 0usize;
        for (id, until, _) in candidates.into_iter().take(to_remove) {
            if self.entries.remove(&id).is_some() && now < until {
                live_dropped += 1;
            }
        }
        if live_dropped > 0 {
            tracing::info!(
                live_dropped,
                capacity = MAX_ENTRIES,
                "not-found backoff: map full, dropped entries whose window had not ended"
            );
        }
    }
}

/// The local answer given in place of a network walk.
pub(crate) fn suppressed_cause(id: &ContractInstanceId, remaining: Duration) -> String {
    if remaining.is_zero() {
        // A coalesced follower sharing the leader's answer for a key that has
        // not armed: no window is running.
        return format!("contract {id} not found: the network reported it missing a moment ago");
    }
    format!(
        "contract {id} not found: the network reported it missing recently, \
         and this node will not search for it again for {}s",
        remaining.as_secs().max(1)
    )
}

/// The gate every originator GET/SUBSCRIBE that this module covers calls
/// before routing. Returns `Some(remaining)` when the request must be
/// answered NotFound locally, and counts it; `None` when it may go to the
/// network.
///
/// A local copy of the contract overrides the cache (and clears it): the
/// contract plainly exists. The local store is consulted only when the key
/// has a live entry. If the store cannot answer (an error, an overload
/// refusal, a closed channel), the request goes to the network, which is
/// what happened before this gate existed: only a store that confirmed it
/// does not hold the contract lets the request be suppressed.
pub(crate) async fn suppress_if_recently_not_found(
    op_manager: &OpManager,
    id: ContractInstanceId,
) -> Option<Duration> {
    let backoff = op_manager.ring.not_found_backoff();
    backoff.remaining(&id, op_manager.ring.time_source.now())?;
    match local_presence(op_manager, id).await {
        LocalPresence::Absent => {}
        LocalPresence::Held => {
            backoff.clear(&id);
            return None;
        }
        LocalPresence::Unknown => {
            tracing::debug!(
                contract = %id,
                "not-found backoff: local store did not answer; not suppressing"
            );
            return None;
        }
    }
    // Read the entry again: the store query can take a while, and the window
    // may have ended or been cleared (a PUT, a successful GET) meanwhile.
    let remaining = backoff.remaining(&id, op_manager.ring.time_source.now())?;
    backoff.suppressed.fetch_add(1, Ordering::Relaxed);
    tracing::debug!(
        contract = %id,
        remaining_secs = remaining.as_secs(),
        "not-found backoff: answering NotFound locally instead of searching the network"
    );
    Some(remaining)
}

/// A follower's check after the flight it joined has ended. `mark` is
/// [`NotFoundBackoff::mark`] taken the moment the caller became a follower,
/// before any store query. If ANY conclusive NotFound for `id` was recorded
/// after that (normally the leader's, but a record from another search
/// counts the same: it answers a question asked no earlier than the
/// follower's), the follower shares it instead of walking: returns
/// `Some(time left)` (zero for a key that has not armed), counts it as
/// suppressed, and adds no strike. This is what keeps N concurrent requests
/// for an unarmed key at one walk. A copy held locally overrides it, as in
/// [`suppress_if_recently_not_found`]; a store that does not answer lets the
/// follower walk. The record is checked again after the store query, which
/// can take a while: a success, PUT or clear in the meantime removes it, and
/// nothing is answered or counted then.
pub(crate) async fn answer_follower_from_leader(
    op_manager: &OpManager,
    id: ContractInstanceId,
    mark: u64,
) -> Option<Duration> {
    let backoff = op_manager.ring.not_found_backoff();
    if !backoff.recorded_since(&id, mark) {
        return None;
    }
    match local_presence(op_manager, id).await {
        LocalPresence::Absent => {}
        LocalPresence::Held => {
            backoff.clear(&id);
            return None;
        }
        LocalPresence::Unknown => return None,
    }
    if !backoff.recorded_since(&id, mark) {
        return None;
    }
    backoff.suppressed.fetch_add(1, Ordering::Relaxed);
    Some(
        backoff
            .remaining(&id, op_manager.ring.time_source.now())
            .unwrap_or(Duration::ZERO),
    )
}

/// What the local store said about a contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LocalPresence {
    /// State for it is stored here.
    Held,
    /// The store answered and holds no state for it.
    Absent,
    /// The store did not answer: an error, an overload refusal, or a closed
    /// channel. Says nothing either way.
    Unknown,
}

/// Ask the local store whether this node holds `id`, on the client lane: the
/// caller is serving this node's own client or delegate.
pub(crate) async fn local_presence(
    op_manager: &OpManager,
    id: ContractInstanceId,
) -> LocalPresence {
    use crate::contract::{ContractHandlerEvent, StoreResponse};
    let answer = op_manager
        .notify_contract_handler_prioritized(
            ContractHandlerEvent::GetQuery {
                instance_id: id,
                return_contract_code: false,
            },
            crate::contract::Priority::ClientLocal,
        )
        .await;
    match answer {
        Ok(ContractHandlerEvent::GetResponse {
            response: Ok(StoreResponse { state: Some(_), .. }),
            ..
        }) => LocalPresence::Held,
        Ok(ContractHandlerEvent::GetResponse {
            response: Ok(StoreResponse { state: None, .. }),
            ..
        }) => LocalPresence::Absent,
        // An error response, an unexpected event, or a failed send.
        Ok(_) | Err(_) => LocalPresence::Unknown,
    }
}

/// Record conclusive absence at an originator this module covers. Callers
/// pass the search's [`AbsenceEvidence`] when a gated search is exhausted;
/// an inconclusive search records nothing and is counted in
/// [`NotFoundBackoff::inconclusive_total`], so this is the one place the
/// rule is applied.
pub(crate) fn record_if_conclusive(
    op_manager: &OpManager,
    id: ContractInstanceId,
    evidence: &AbsenceEvidence,
) {
    if evidence.is_conclusive() {
        record_network_not_found(op_manager, id);
    } else {
        op_manager
            .ring
            .not_found_backoff()
            .inconclusive
            .fetch_add(1, Ordering::Relaxed);
        tracing::debug!(
            contract = %id,
            ?evidence,
            "not-found backoff: search was not all NotFound; recording nothing"
        );
    }
}

/// Record a network NotFound at an originator this module covers.
fn record_network_not_found(op_manager: &OpManager, id: ContractInstanceId) {
    let window = op_manager
        .ring
        .not_found_backoff()
        .record_not_found(id, op_manager.ring.time_source.now());
    tracing::debug!(
        contract = %id,
        window_secs = window.as_secs(),
        "not-found backoff: recorded network NotFound"
    );
}

/// In-flight originator SUBSCRIBEs, one per key, so concurrent requests for
/// the same key walk the network once.
///
/// The leader holds a [`FlightLease`]; a follower holds a receiver that
/// completes when the lease is dropped. The lease removes its map entry
/// BEFORE it drops the sender, so a woken follower never finds the finished
/// flight and can lead the next one. Each entry lives only while its leader
/// runs, so the map is bounded by in-flight originator SUBSCRIBEs, which
/// client-op admission already bounds.
#[derive(Debug)]
pub(crate) struct SubscribeFlights {
    inflight: DashMap<ContractInstanceId, tokio::sync::watch::Receiver<()>>,
}

impl Default for SubscribeFlights {
    fn default() -> Self {
        Self {
            inflight: crate::util::compact_dashmap::compact_dashmap(),
        }
    }
}

/// What [`SubscribeFlights::join`] made the caller.
pub(crate) enum Flight<'a> {
    /// No SUBSCRIBE for this key is in flight: the caller sends one and
    /// holds the lease until it ends.
    Leader(FlightLease<'a>),
    /// Another SUBSCRIBE for this key is in flight. Await
    /// [`wait_for_leader`] and then re-check.
    Follower(tokio::sync::watch::Receiver<()>),
}

/// Held by the SUBSCRIBE that walks the network for a key. Dropping it ends
/// the flight and wakes the followers.
pub(crate) struct FlightLease<'a> {
    flights: &'a SubscribeFlights,
    id: ContractInstanceId,
    sender: Option<tokio::sync::watch::Sender<()>>,
}

impl SubscribeFlights {
    pub(crate) fn join(&self, id: ContractInstanceId) -> Flight<'_> {
        use dashmap::mapref::entry::Entry as MapEntry;
        match self.inflight.entry(id) {
            MapEntry::Occupied(existing) => Flight::Follower(existing.get().clone()),
            MapEntry::Vacant(slot) => {
                let (sender, receiver) = tokio::sync::watch::channel(());
                slot.insert(receiver);
                Flight::Leader(FlightLease {
                    flights: self,
                    id,
                    sender: Some(sender),
                })
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> usize {
        self.inflight.len()
    }
}

impl Drop for FlightLease<'_> {
    fn drop(&mut self) {
        // Remove only our own entry. It cannot have been replaced (only a
        // vacant slot is filled, and ours stays until now), but the check
        // keeps that an invariant of this function rather than of every
        // caller.
        if let Some(sender) = self.sender.as_ref() {
            self.flights
                .inflight
                .remove_if(&self.id, |_, rx| rx.same_channel(&sender.subscribe()));
        }
        // Dropping the sender wakes every follower.
        drop(self.sender.take());
    }
}

/// Wait until the flight a follower joined has ended, or `max` has passed.
/// Returns at once if it already has ended. Cancellation safe: a follower
/// holds no lease, so dropping this future leaves nothing behind.
pub(crate) async fn wait_for_leader(mut rx: tokio::sync::watch::Receiver<()>, max: Duration) {
    // The leader never sends; `changed` returns `Err` when the sender is
    // dropped, including if it was dropped before this call.
    let ended = async { while rx.changed().await.is_ok() {} };
    if tokio::time::timeout(max, ended).await.is_err() {
        tracing::debug!(
            waited_secs = max.as_secs(),
            "not-found backoff: in-flight SUBSCRIBE still running; walking anyway"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(b: u8) -> ContractInstanceId {
        ContractInstanceId::new([b; 32])
    }

    /// Record the [`ARMING_RECORDS`] NotFounds that arm `k`, one second
    /// apart from `t0`. Returns the instant of the arming record and its
    /// window.
    fn arm(b: &NotFoundBackoff, k: ContractInstanceId, t0: Instant) -> (Instant, Duration) {
        let mut last = (t0, Duration::ZERO);
        for i in 0..ARMING_RECORDS as u64 {
            let t = t0 + Duration::from_secs(i);
            last = (t, b.record_not_found_with_jitter(k, t, 1.0));
        }
        last
    }

    #[test]
    fn window_doubles_from_base_to_cap() {
        let got: Vec<u64> = (1..=8)
            .map(|s| NotFoundBackoff::base_window(s).as_secs())
            .collect();
        assert_eq!(got, vec![10, 20, 40, 80, 160, 240, 240, 240]);
        // No overflow at absurd strike counts.
        assert_eq!(NotFoundBackoff::base_window(u32::MAX), MAX_WINDOW);
    }

    /// The first two records suppress nothing; the third inside the span
    /// arms the key.
    #[tokio::test(start_paused = true)]
    async fn the_first_two_records_suppress_nothing_and_the_third_arms() {
        let b = NotFoundBackoff::default();
        let k = key(20);
        let t0 = Instant::now();
        for i in 0..2u64 {
            let t = t0 + Duration::from_secs(i);
            assert_eq!(b.record_not_found_with_jitter(k, t, 1.0), Duration::ZERO);
            assert_eq!(b.remaining(&k, t), None, "record {} suppresses", i + 1);
        }
        let t2 = t0 + Duration::from_secs(2);
        assert_eq!(
            b.record_not_found_with_jitter(k, t2, 1.0),
            ARMED_BASE_WINDOW
        );
        assert_eq!(b.remaining(&k, t2), Some(ARMED_BASE_WINDOW));
    }

    /// Three records that are not all inside the span never arm; a later
    /// three that are, do.
    #[tokio::test(start_paused = true)]
    async fn three_records_spread_over_more_than_the_span_do_not_arm() {
        let b = NotFoundBackoff::default();
        let k = key(21);
        let t0 = Instant::now();
        let step = Duration::from_secs(70);
        for i in 0..6u32 {
            let t = t0 + step * i;
            assert_eq!(b.record_not_found_with_jitter(k, t, 1.0), Duration::ZERO);
            assert_eq!(b.remaining(&k, t), None);
        }
        // The span slides: the last record was 70 s after the one before it,
        // so a record 1 s after it makes three inside 120 s (at -71, -1 and
        // 0 s) and arms the key.
        let t = t0 + step * 5 + Duration::from_secs(1);
        assert_eq!(b.record_not_found_with_jitter(k, t, 1.0), ARMED_BASE_WINDOW);
    }

    /// The 120 s span is for arming only. A client retrying every
    /// `MAX_WINDOW` stays armed and stays at the cap.
    #[tokio::test(start_paused = true)]
    async fn the_arming_span_does_not_disarm_an_armed_key() {
        let b = NotFoundBackoff::default();
        let k = key(22);
        let t0 = Instant::now();
        let (mut t, w) = arm(&b, k, t0);
        assert_eq!(w, ARMED_BASE_WINDOW);
        let mut windows = Vec::new();
        for _ in 0..8 {
            t += b.remaining(&k, t).expect("armed") + Duration::from_secs(1);
            windows.push(b.record_not_found_with_jitter(k, t, 1.0).as_secs());
        }
        assert_eq!(windows, vec![20, 40, 80, 160, 240, 240, 240, 240]);
        // Records are now more than ARMING_SPAN apart, and it stays armed.
        assert!(b.remaining(&k, t).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_not_found_grows_the_window_and_it_expires() {
        let b = NotFoundBackoff::default();
        let k = key(1);
        let t0 = Instant::now();
        assert_eq!(b.remaining(&k, t0), None);

        let (ta, w) = arm(&b, k, t0);
        assert_eq!(w, Duration::from_secs(10));
        assert_eq!(b.remaining(&k, ta), Some(Duration::from_secs(10)));
        assert_eq!(
            b.remaining(&k, ta + Duration::from_secs(9)),
            Some(Duration::from_secs(1))
        );
        assert_eq!(b.remaining(&k, ta + Duration::from_secs(10)), None);

        // The client's next request after the window walks again and fails
        // again: the window doubles.
        let t1 = ta + Duration::from_secs(15);
        assert_eq!(
            b.record_not_found_with_jitter(k, t1, 1.0),
            Duration::from_secs(20)
        );
        let t2 = t1 + Duration::from_secs(25);
        assert_eq!(
            b.record_not_found_with_jitter(k, t2, 1.0),
            Duration::from_secs(40)
        );
        let t3 = t2 + Duration::from_secs(45);
        assert_eq!(
            b.record_not_found_with_jitter(k, t3, 1.0),
            Duration::from_secs(80)
        );
        let t4 = t3 + Duration::from_secs(85);
        assert_eq!(
            b.record_not_found_with_jitter(k, t4, 1.0),
            Duration::from_secs(160)
        );
        let t5 = t4 + Duration::from_secs(165);
        assert_eq!(
            b.record_not_found_with_jitter(k, t5, 1.0),
            MAX_WINDOW,
            "capped"
        );
    }

    /// Searches that started before the window did, and record while it is
    /// running (four coalesced SUBSCRIBEs that waited out the leader, say),
    /// leave the window and the strike count as they are.
    #[tokio::test(start_paused = true)]
    async fn records_inside_a_running_window_do_not_add_strikes() {
        let b = NotFoundBackoff::default();
        let k = key(5);
        let t0 = Instant::now();
        let (ta, w) = arm(&b, k, t0);
        assert_eq!(w, ARMED_BASE_WINDOW);
        for s in 1..=4u64 {
            let t = ta + Duration::from_secs(s);
            assert_eq!(
                b.record_not_found_with_jitter(k, t, 1.0),
                ARMED_BASE_WINDOW - Duration::from_secs(s),
                "a record inside the window returns the time left"
            );
            assert_eq!(b.entries.get(&k).map(|e| e.strikes), Some(1));
        }
        assert_eq!(
            b.remaining(&k, ta + ARMED_BASE_WINDOW),
            None,
            "the window still ends where the arming record put it"
        );
        // The next record after the window ended is the second window.
        assert_eq!(
            b.record_not_found_with_jitter(k, ta + ARMED_BASE_WINDOW, 1.0),
            2 * ARMED_BASE_WINDOW
        );
    }

    #[tokio::test(start_paused = true)]
    async fn strikes_reset_after_a_quiet_period() {
        let b = NotFoundBackoff::default();
        let k = key(2);
        let t0 = Instant::now();
        let (ta, _) = arm(&b, k, t0);
        b.record_not_found_with_jitter(k, ta + Duration::from_secs(40), 1.0);
        let later = ta + Duration::from_secs(40) + FORGET_AFTER;
        assert_eq!(
            b.record_not_found_with_jitter(k, later, 1.0),
            Duration::ZERO,
            "a key quiet for FORGET_AFTER is unarmed again"
        );
        assert_eq!(b.remaining(&k, later), None);
        let t = later + Duration::from_secs(1);
        assert_eq!(b.record_not_found_with_jitter(k, t, 1.0), Duration::ZERO);
        assert_eq!(
            b.record_not_found_with_jitter(k, t, 1.0),
            ARMED_BASE_WINDOW,
            "and starts over at the base window"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn jitter_stays_within_bounds_and_never_exceeds_the_cap() {
        let b = NotFoundBackoff::default();
        let t0 = Instant::now();
        // Out-of-range jitter is clamped.
        for (n, jitter, want) in [(3u8, 0.0, 0.8), (4, 9.0, 1.2)] {
            let k = key(n);
            b.record_not_found_with_jitter(k, t0, 1.0);
            b.record_not_found_with_jitter(k, t0, 1.0);
            assert_eq!(
                b.record_not_found_with_jitter(k, t0, jitter),
                ARMED_BASE_WINDOW.mul_f64(want)
            );
        }
        // The real RNG path: every window within [0.8, 1.2) of base and never
        // above the cap, whatever the strike count. Arm each key first, then
        // record it every 252 s (4 keys, 63 s apart): after its previous
        // window (at most MAX_WINDOW) ended, so each record is a new strike,
        // and before FORGET_AFTER.
        let _seed = GlobalRng::seed_guard(0x6782);
        let keys: Vec<_> = (0..4u8).map(|n| key(10 + n)).collect();
        for k in &keys {
            for _ in 0..ARMING_RECORDS {
                b.record_not_found(*k, t0);
            }
        }
        for i in 0..200u32 {
            let k = keys[(i % 4) as usize];
            let before = b.entries.get(&k).map(|e| e.strikes).unwrap_or(0);
            let w = b.record_not_found(k, t0 + Duration::from_secs(20 + 63 * u64::from(i)));
            let base = NotFoundBackoff::base_window(before + 1);
            assert!(w >= base.mul_f64(0.8), "{w:?} < 0.8 * {base:?}");
            assert!(w <= base.mul_f64(1.2), "{w:?} > 1.2 * {base:?}");
            assert!(w <= MAX_WINDOW, "{w:?} above the cap");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn clear_ends_the_window_immediately() {
        let b = NotFoundBackoff::default();
        let k = key(5);
        let t0 = Instant::now();
        let (ta, _) = arm(&b, k, t0);
        b.record_not_found_with_jitter(k, ta + Duration::from_secs(11), 1.0);
        b.clear(&k);
        assert_eq!(b.remaining(&k, ta + Duration::from_secs(12)), None);
        // And the next NotFound starts over: unarmed, nothing suppressed.
        assert_eq!(
            b.record_not_found_with_jitter(k, ta + Duration::from_secs(13), 1.0),
            Duration::ZERO
        );
        assert_eq!(b.remaining(&k, ta + Duration::from_secs(13)), None);
    }

    #[tokio::test(start_paused = true)]
    async fn the_map_never_exceeds_its_bound_and_evicts_the_soonest_ending() {
        let b = NotFoundBackoff::default();
        let t0 = Instant::now();
        let id = |i: usize| {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64).to_le_bytes());
            ContractInstanceId::new(bytes)
        };
        // Entry i arms at t0 + i ms and ends 10 s later: entry 0 ends soonest.
        for i in 0..MAX_ENTRIES {
            for _ in 0..ARMING_RECORDS {
                b.record_not_found_with_jitter(id(i), t0 + Duration::from_millis(i as u64), 1.0);
            }
        }
        assert_eq!(b.len(), MAX_ENTRIES);
        let now = t0 + Duration::from_millis(MAX_ENTRIES as u64);
        b.record_not_found_with_jitter(id(MAX_ENTRIES), now, 1.0);
        assert_eq!(b.len(), MAX_ENTRIES - EVICT_BATCH + 1);
        for _ in 1..ARMING_RECORDS {
            b.record_not_found_with_jitter(id(MAX_ENTRIES), now, 1.0);
        }
        assert_eq!(b.remaining(&id(0), now), None, "soonest-ending evicted");
        assert!(b.remaining(&id(MAX_ENTRIES - 1), now).is_some());
        assert!(b.remaining(&id(MAX_ENTRIES), now).is_some());
        // Re-recording a key already present never evicts.
        let len = b.len();
        b.record_not_found_with_jitter(id(MAX_ENTRIES - 1), now, 1.0);
        assert_eq!(b.len(), len);
        // Fill again far in the future: everything old is forgettable and
        // goes first, all of it in one pass.
        for i in 0..(MAX_ENTRIES - len) {
            for _ in 0..ARMING_RECORDS {
                b.record_not_found_with_jitter(id(10_000 + i), now, 1.0);
            }
        }
        assert_eq!(b.len(), MAX_ENTRIES);
        let far = now + FORGET_AFTER + MAX_WINDOW;
        b.record_not_found_with_jitter(id(99_999), far, 1.0);
        assert_eq!(b.len(), 1, "every forgettable entry dropped in one pass");
    }

    #[tokio::test(start_paused = true)]
    async fn subscribe_flights_coalesce_and_release() {
        let flights = SubscribeFlights::default();
        let k = key(7);
        let lease = match flights.join(k) {
            Flight::Leader(l) => l,
            Flight::Follower(_) => panic!("first caller leads"),
        };
        let Flight::Follower(rx) = flights.join(k) else {
            panic!("second caller follows");
        };
        // A different key is independent.
        assert!(matches!(flights.join(key(8)), Flight::Leader(_)));
        let waiter = tokio::spawn(wait_for_leader(rx, FOLLOWER_WAIT_MAX));
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "follower waits while the leader runs"
        );
        drop(lease);
        waiter.await.unwrap();
        assert_eq!(flights.in_flight(), 0);
        // A follower that joined a flight that has since ended returns at once.
        let lease = match flights.join(k) {
            Flight::Leader(l) => l,
            Flight::Follower(_) => panic!("flight ended, so the next caller leads"),
        };
        let Flight::Follower(rx) = flights.join(k) else {
            panic!("follows");
        };
        drop(lease);
        wait_for_leader(rx, FOLLOWER_WAIT_MAX).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_follower_stops_waiting_after_the_bound() {
        let flights = SubscribeFlights::default();
        let Flight::Leader(_lease) = flights.join(key(9)) else {
            panic!("leads");
        };
        let Flight::Follower(rx) = flights.join(key(9)) else {
            panic!("follows");
        };
        let start = Instant::now();
        wait_for_leader(rx, FOLLOWER_WAIT_MAX).await;
        assert_eq!(start.elapsed(), FOLLOWER_WAIT_MAX, "bounded wait");
    }

    #[test]
    fn the_suppressed_cause_names_the_window_or_a_moment_ago() {
        let k = key(30);
        assert!(
            suppressed_cause(&k, Duration::from_secs(7)).contains("for 7s"),
            "a running window is named"
        );
        let shared = suppressed_cause(&k, Duration::ZERO);
        assert!(shared.contains("a moment ago"), "{shared}");
        assert!(!shared.contains("for 1s"), "{shared}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_mark_sees_only_later_records_and_a_clear_removes_them() {
        let b = NotFoundBackoff::default();
        let k = key(31);
        let t = Instant::now();
        b.record_not_found_with_jitter(k, t, 1.0);
        let mark = b.mark();
        assert!(!b.recorded_since(&k, mark), "same instant, earlier record");
        b.record_not_found_with_jitter(k, t, 1.0);
        assert!(b.recorded_since(&k, mark));
        // Even a record inside an armed key's running window counts.
        let armed = key(32);
        arm(&b, armed, t);
        let mark = b.mark();
        b.record_not_found_with_jitter(armed, t + Duration::from_secs(3), 1.0);
        assert!(b.recorded_since(&armed, mark));
        b.clear(&k);
        assert!(!b.recorded_since(&k, 0));
        // A key forgotten and recorded afresh still has a higher sequence.
        let mark = b.mark();
        b.record_not_found_with_jitter(k, t + FORGET_AFTER * 3, 1.0);
        assert!(b.recorded_since(&k, mark));
    }

    #[test]
    fn the_router_snapshot_carries_both_counters() {
        let b = NotFoundBackoff::default();
        b.suppressed.fetch_add(3, Ordering::Relaxed);
        b.inconclusive.fetch_add(5, Ordering::Relaxed);
        let mut snapshot = crate::router::Router::new(&[]).snapshot();
        assert_eq!(snapshot.not_found_backoff_suppressed_total, None);
        assert_eq!(snapshot.not_found_backoff_inconclusive_total, None);
        b.fill_router_snapshot(&mut snapshot);
        assert_eq!(snapshot.not_found_backoff_suppressed_total, Some(3));
        assert_eq!(snapshot.not_found_backoff_inconclusive_total, Some(5));
        // And the periodic snapshot task calls it, at statement position (a
        // commented-out call would not count).
        let ring_src = include_str!("../ring.rs");
        assert!(
            ring_src.lines().any(
                |l| l.trim() == "ring.not_found_backoff().fill_router_snapshot(&mut snapshot);"
            ),
            "the router snapshot task must fill the not-found backoff counter"
        );
    }

    #[test]
    fn absence_is_conclusive_only_when_every_attempt_was_not_found() {
        let mut e = AbsenceEvidence::default();
        assert!(!e.is_conclusive(), "nothing sent proves nothing");
        e.attempt_sent();
        e.not_found_reply();
        assert!(e.is_conclusive());
        // A second attempt that timed out, failed, or got a wrong-key reply
        // leaves no NotFound behind it.
        e.attempt_sent();
        assert!(!e.is_conclusive());
        e.not_found_reply();
        assert!(e.is_conclusive());
    }
}
