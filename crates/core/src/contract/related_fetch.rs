//! Bounds on the related-contract fetches a node runs for other work.
//!
//! Two kinds of work fetch a related contract on this node's behalf: a
//! deferred PUT/UPDATE upsert (`contract::maybe_defer_upsert`) and a hop of a
//! relayed PUT that skipped its store for missing related state and fetches
//! the contract itself (`put::op_ctx_task::RelayPutTerminusStore`). They share
//! one node-wide cap with two refinements:
//!
//! - **A reserve for the node's own client.** The last [`LOCAL_RESERVE`]
//!   slots are taken only by [`FetchClass::Local`], so peers cannot leave the
//!   node's own client PUT/UPDATE with no slot.
//! - **A per-source share** ([`PER_SOURCE_SHARE`]) for fetches started for a
//!   remote source, keyed as `relay_admission::RelayDriverPermit` keys its
//!   drivers (IPv4 address, IPv6 /64).
//!
//! A slot is held until the GET that uses it ends. The GET runs in a task
//! that owns the slot ([`fetch_single_flight`]); a caller that stops waiting
//! does not free it.
//!
//! Concurrent fetches of one related contract id on one node share a single
//! GET and a single slot, except that this node's own demand and a peer's
//! ([`FetchDemand`]) each have their own.
//!
//! A deferral also holds one slot of its class for its whole life, taken in
//! `contract::maybe_defer_upsert` before its responder is parked. That slot
//! caps parked deferrals by class, including the ones that join a flight and
//! start no GET.
//!
//! Known limit: contracts that name each other as related wait out the
//! fetch deadline and then fail, because each one's validation needs the
//! other stored first. Mutually related contracts never resolved before this
//! mechanism either.

use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;
use freenet_stdlib::prelude::{ContractInstanceId, ContractKey, WrappedState};

use crate::operations::put::stream_admission::Source;

/// Slots across the node.
pub(crate) const MAX_INFLIGHT: usize = super::MAX_INFLIGHT_DEFERRALS;

/// Slots only [`FetchClass::Local`] may use.
pub(crate) const LOCAL_RESERVE: usize = 32;

/// Slots one remote source may hold at once.
pub(crate) const PER_SOURCE_SHARE: usize = 16;

/// Slots the unattributed class (deferred upserts with no known source) may
/// hold at once: a quarter of the slots peers may use, so a relayed UPDATE
/// that defers cannot starve the fetches of relayed PUTs.
pub(crate) const UNATTRIBUTED_SHARE: usize = (MAX_INFLIGHT - LOCAL_RESERVE) / 4;

const _: () = assert!(
    LOCAL_RESERVE > 0
        && LOCAL_RESERVE < MAX_INFLIGHT
        && PER_SOURCE_SHARE < MAX_INFLIGHT
        && UNATTRIBUTED_SHARE > 0
        && UNATTRIBUTED_SHARE < MAX_INFLIGHT - LOCAL_RESERVE,
    "the reserve and the shares must leave room"
);

/// Who a fetch is run for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FetchClass {
    /// This node's own client's PUT or UPDATE. May use the reserve.
    Local,
    /// Work a remote peer caused, attributed to its source. Held to its share
    /// and kept out of the reserve.
    Remote(Source),
    /// Work with no known source (a deferred upsert of a relayed UPDATE or a
    /// GET cache write). Kept out of the reserve, with no per-source share.
    Unattributed,
}

/// Whose demand a fetched related contract is hosted for. It decides what the
/// contract may displace here (`ring::AdmissionPolicy`), and is separate from
/// [`FetchClass`], which decides whose slots the fetch takes: much of this
/// node's own work runs on the shared lane and is `Unattributed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum FetchDemand {
    /// This node's own: its clients, its delegates and its repairs.
    Own,
    /// A remote peer's.
    Peer,
}

impl FetchDemand {
    /// For related state of `parent`, named by work a peer sent: still this
    /// node's own demand when one of its clients is subscribed to `parent`.
    /// A downstream peer's subscription does not count, because that peer
    /// chose the contract and so the related ids it names.
    pub(crate) fn for_parent(ring: &crate::ring::Ring, parent: &ContractKey) -> Self {
        if ring.has_client_subscriptions(parent) {
            Self::Own
        } else {
            Self::Peer
        }
    }

    fn origin(self) -> crate::ring::DemandOrigin {
        match self {
            Self::Own => crate::ring::DemandOrigin::RepairSubOp,
            Self::Peer => crate::ring::DemandOrigin::RemoteSubOp,
        }
    }
}

#[derive(Default)]
struct Counts {
    total: usize,
    unattributed: usize,
    per_source: HashMap<Source, usize>,
}

/// The node's related-fetch accounting. Lives on the `OpManager`.
pub(crate) struct RelatedFetches {
    counts: parking_lot::Mutex<Counts>,
    /// One entry per related contract id with a GET in flight: the receiver
    /// that resolves to whether the fetch succeeded.
    /// Bounded by the slots: an entry exists only while its GET holds one.
    flights: DashMap<(ContractInstanceId, FetchDemand), tokio::sync::watch::Receiver<FlightState>>,
    /// Refusals by class since process start (`Local`, `Remote`, `Unattributed`).
    refused: [std::sync::atomic::AtomicU64; 3],
    /// Fetches refused because this node has banned the contract, since
    /// process start. Kept apart from `refused`: no limit was reached.
    refused_banned: std::sync::atomic::AtomicU64,
}

/// `None` while the GET runs; then the fetched state, or `None` inside for a
/// GET that ended without the contract.
type FlightState = Option<Option<WrappedState>>;

/// Count one decision at its site and log it at `info!` when the count first
/// reaches a power of two, so a release build shows the rate without a line
/// per event.
pub(crate) fn count_decision(counter: &std::sync::atomic::AtomicU64, what: &'static str) {
    let n = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if n.is_power_of_two() {
        tracing::info!(decision = what, count = n, "related-fetch decision count");
    }
}

impl Default for RelatedFetches {
    fn default() -> Self {
        Self {
            counts: parking_lot::Mutex::new(Counts::default()),
            flights: crate::util::compact_dashmap(),
            refused: Default::default(),
            refused_banned: Default::default(),
        }
    }
}

/// One slot of the cap. Released when dropped.
pub(crate) struct RelatedFetchSlot {
    fetches: Arc<RelatedFetches>,
    source: Option<Source>,
    unattributed: bool,
}

impl RelatedFetches {
    /// Whose demand the running GETs of `id` serve.
    #[cfg(test)]
    pub(crate) fn demands_in_flight(&self, id: ContractInstanceId) -> Vec<FetchDemand> {
        [FetchDemand::Own, FetchDemand::Peer]
            .into_iter()
            .filter(|demand| self.flights.contains_key(&(id, *demand)))
            .collect()
    }

    /// Refusals of `class` since process start.
    #[cfg(test)]
    pub(crate) fn refused(&self, class: FetchClass) -> u64 {
        self.refused[Self::class_index(class)].load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Fetches of banned contracts refused since process start.
    #[cfg(test)]
    pub(crate) fn refused_banned(&self) -> u64 {
        self.refused_banned
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn class_index(class: FetchClass) -> usize {
        match class {
            FetchClass::Local => 0,
            FetchClass::Remote(_) => 1,
            FetchClass::Unattributed => 2,
        }
    }

    /// Slots held across the node.
    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> usize {
        self.counts.lock().total
    }

    /// Slots `source` holds.
    #[cfg(test)]
    pub(crate) fn held_by(&self, source: Source) -> usize {
        self.counts
            .lock()
            .per_source
            .get(&source)
            .copied()
            .unwrap_or(0)
    }

    /// Take a slot for `class`, or `None` when its limit is reached. A refusal
    /// is counted.
    pub(crate) fn try_acquire(self: &Arc<Self>, class: FetchClass) -> Option<RelatedFetchSlot> {
        let mut counts = self.counts.lock();
        let mut source = None;
        let mut unattributed = false;
        let admitted = match class {
            FetchClass::Local => counts.total < MAX_INFLIGHT,
            FetchClass::Unattributed => {
                unattributed = true;
                counts.total < MAX_INFLIGHT - LOCAL_RESERVE
                    && counts.unattributed < UNATTRIBUTED_SHARE
            }
            FetchClass::Remote(s) => {
                source = Some(s);
                counts.total < MAX_INFLIGHT - LOCAL_RESERVE
                    && counts.per_source.get(&s).copied().unwrap_or(0) < PER_SOURCE_SHARE
            }
        };
        if !admitted {
            drop(counts);
            const WHAT: [&str; 3] = [
                "related_fetch_refused_local",
                "related_fetch_refused_remote",
                "related_fetch_refused_unattributed",
            ];
            let i = Self::class_index(class);
            count_decision(&self.refused[i], WHAT[i]);
            return None;
        }
        if let Some(s) = source {
            *counts.per_source.entry(s).or_insert(0) += 1;
        }
        if unattributed {
            counts.unattributed += 1;
        }
        counts.total += 1;
        drop(counts);
        Some(RelatedFetchSlot {
            fetches: self.clone(),
            source,
            unattributed,
        })
    }
}

impl Drop for RelatedFetchSlot {
    fn drop(&mut self) {
        let mut counts = self.fetches.counts.lock();
        counts.total = counts.total.saturating_sub(1);
        if self.unattributed {
            counts.unattributed = counts.unattributed.saturating_sub(1);
        }
        if let Some(source) = self.source
            && let Some(n) = counts.per_source.get_mut(&source)
        {
            *n = n.saturating_sub(1);
            if *n == 0 {
                counts.per_source.remove(&source);
            }
        }
    }
}

/// How a [`fetch_single_flight`] ended for its caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FetchOutcome {
    /// The related contract is now in this node's store.
    Fetched,
    /// The GET ended without the contract, or the caller's deadline passed
    /// first (the GET, if still running, keeps its slot until it ends).
    Failed,
    /// No fetch was started: the class's limit is reached, or this node has
    /// banned the contract.
    Refused,
}

/// Removes a flight's entry when its task ends, however it ends.
struct FlightGuard {
    fetches: Arc<RelatedFetches>,
    flight: (ContractInstanceId, FetchDemand),
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        self.fetches.flights.remove(&self.flight);
    }
}

/// Fetch related contract `id` into this node's store, sharing one GET among
/// every concurrent caller with the same `demand`, and wait for it until
/// `deadline`.
///
/// The first caller takes a slot for `class` (or is [`FetchOutcome::Refused`])
/// and starts the GET in a task that owns the slot until the GET ends. Later
/// callers for the same id wait on that GET and take no slot of their own.
pub(crate) async fn fetch_single_flight(
    op_manager: &Arc<crate::node::OpManager>,
    id: ContractInstanceId,
    class: FetchClass,
    demand: FetchDemand,
    deadline: tokio::time::Instant,
) -> FetchOutcome {
    match fetch_shared(op_manager, id, class, demand, deadline).await {
        Ok(Some(_)) => FetchOutcome::Fetched,
        Ok(None) => FetchOutcome::Failed,
        Err(Refused) => FetchOutcome::Refused,
    }
}

/// A fetch that was not started because the class's limit is reached or this
/// node has banned the contract.
pub(crate) struct Refused;

/// Refuse to fetch `id` while this node has banned it, as the client entry
/// points do: the node does not serve its own GET for a banned contract, so
/// the fetch could not succeed. A refusal is counted.
///
/// The check belongs here and not in `start_sub_op_get`, whose repair callers
/// are not gated on purpose.
pub(crate) fn refuse_if_banned(
    op_manager: &crate::node::OpManager,
    id: &ContractInstanceId,
) -> Result<(), Refused> {
    crate::operations::reject_if_contract_banned(op_manager, id).map_err(|_| {
        count_decision(
            &op_manager.related_fetches.refused_banned,
            "related_fetch_refused_banned",
        );
        tracing::debug!(
            related = %id,
            phase = "related_fetch_refused",
            "related-contract fetch refused: contract is banned on this node"
        );
        Refused
    })
}

/// What [`join_or_start`] did.
enum Joined {
    /// This call started the GET.
    Started(tokio::sync::watch::Receiver<FlightState>),
    /// A GET of the id was already running; this call shares it.
    Shared(tokio::sync::watch::Receiver<FlightState>),
}

/// Share the running GET of `id` for `demand`, starting it when none runs. A
/// peer's GET may be declined for room that this node's own demand would get,
/// so the two are not shared with each other. The GET task owns a slot of
/// `class` until it ends. A banned contract is refused before any of that, even
/// when a GET of it is still running. `hosted_key`: when set, the task counts, as it ends,
/// whether this node hosts that contract.
fn join_or_start(
    op_manager: &Arc<crate::node::OpManager>,
    id: ContractInstanceId,
    class: FetchClass,
    demand: FetchDemand,
    hosted_key: Option<ContractKey>,
) -> Result<Joined, Refused> {
    refuse_if_banned(op_manager, &id)?;
    let fetches = &op_manager.related_fetches;
    match fetches.flights.entry((id, demand)) {
        dashmap::mapref::entry::Entry::Occupied(entry) => Ok(Joined::Shared(entry.get().clone())),
        dashmap::mapref::entry::Entry::Vacant(entry) => {
            let Some(slot) = fetches.try_acquire(class) else {
                tracing::debug!(
                    related = %id,
                    ?class,
                    phase = "related_fetch_refused",
                    "related-contract fetch refused: cap, per-source share or reserve reached"
                );
                return Err(Refused);
            };
            let (tx, rx) = tokio::sync::watch::channel(None);
            entry.insert(rx.clone());
            let guard = FlightGuard {
                fetches: fetches.clone(),
                flight: (id, demand),
            };
            let op_manager = op_manager.clone();
            #[cfg(any(test, feature = "testing"))]
            let started_at = tokio::time::Instant::now();
            crate::config::GlobalExecutor::spawn(async move {
                // The slot and the entry live as long as the GET does.
                let _slot = slot;
                let _guard = guard;
                let fetched = run_get(&op_manager, id, demand).await;
                if let Some(key) = hosted_key {
                    let hosting = op_manager.ring.is_hosting_contract(&key);
                    let (counter, what) = if hosting {
                        (&POST_GET_HOSTING, "post_success_get_ended_hosting")
                    } else {
                        (&POST_GET_NOT_HOSTING, "post_success_get_ended_not_hosting")
                    };
                    count_decision(counter, what);
                    #[cfg(any(test, feature = "testing"))]
                    crate::operations::put::op_ctx_task::related_counts::record_post_get_end(
                        *key.id(),
                        hosting,
                        started_at.elapsed(),
                    );
                }
                tx.send_replace(Some(fetched));
            });
            Ok(Joined::Started(rx))
        }
    }
}

static POST_GET_STARTED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static POST_GET_DEDUPLICATED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static POST_GET_REFUSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static POST_GET_HOSTING: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static POST_GET_NOT_HOSTING: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Start an ordinary GET of `key`'s contract for a hop that forwarded a PUT it
/// skipped its store for, now that the downstream stored it: a peer's demand.
/// Single flight per contract on this node: a GET already running is shared, not repeated, and
/// no task waits for the result. Bounded by the fetch slots of `class`: the
/// task that runs the GET owns one until the GET ends, and a refusal is
/// counted. The GET cache path stores and hosts what it returns.
pub(crate) fn start_hosting_get(
    op_manager: &Arc<crate::node::OpManager>,
    key: ContractKey,
    class: FetchClass,
) {
    match join_or_start(op_manager, *key.id(), class, FetchDemand::Peer, Some(key)) {
        Ok(Joined::Started(_)) => count_decision(&POST_GET_STARTED, "post_success_get_started"),
        Ok(Joined::Shared(_)) => {
            count_decision(&POST_GET_DEDUPLICATED, "post_success_get_deduplicated")
        }
        Err(Refused) => count_decision(&POST_GET_REFUSED, "post_success_get_refused"),
    }
}

/// [`fetch_single_flight`], returning the fetched state: what a deferred
/// upsert applies. `Ok(None)`: the GET failed or the deadline passed first.
/// Each id takes its own slot, so a deferral naming several ids holds one slot
/// per GET and no more.
pub(crate) async fn fetch_shared(
    op_manager: &Arc<crate::node::OpManager>,
    id: ContractInstanceId,
    class: FetchClass,
    demand: FetchDemand,
    deadline: tokio::time::Instant,
) -> Result<Option<WrappedState>, Refused> {
    let mut rx = match join_or_start(op_manager, id, class, demand, None)? {
        Joined::Started(rx) | Joined::Shared(rx) => rx,
    };
    match tokio::time::timeout_at(deadline, rx.wait_for(|v| v.is_some())).await {
        Ok(Ok(v)) => Ok(v.clone().flatten()),
        _ => Ok(None),
    }
}

/// The GET itself. Outlives every caller's deadline: it ends when the
/// sub-operation does, which keeps the fetch slot and flight entry held until then.
async fn run_get(
    op_manager: &Arc<crate::node::OpManager>,
    id: ContractInstanceId,
    demand: FetchDemand,
) -> Option<WrappedState> {
    #[cfg(test)]
    if let Some(hook) = GET_HOOKS.get(&id).map(|h| h.clone()) {
        return hook(id).await.then(|| WrappedState::new(Vec::new()));
    }
    #[cfg(any(test, feature = "testing"))]
    if FAILING_FETCHES.contains(&id) {
        return None;
    }
    use crate::operations::get::op_ctx_task::start_sub_op_get;
    let (_tx, rx) = start_sub_op_get(op_manager, id, false, demand.origin());
    // No deadline here: the fetch slot and the flight entry are held by the task
    // that runs this, and must last as long as the sub-op GET does. The GET
    // ends in bounded time (per-attempt `OPERATION_TTL`, `MAX_RETRIES`
    // advances, stream claim and assembly bounded by the transport's stream
    // age limit), and a dropped sender (`Err`) ends it too. Callers bound
    // their own wait (`fetch_shared`'s `timeout_at`).
    match rx.await {
        Ok(outcome) => outcome_state(outcome),
        Err(_) => None,
    }
}

/// The state a sub-op GET fetched: `Found` yields it; `NotFound` and `Infra`
/// yield nothing (the caller reports the id as missing related state).
pub(crate) fn outcome_state(
    outcome: crate::operations::get::op_ctx_task::SubOpGetOutcome,
) -> Option<WrappedState> {
    use crate::operations::get::op_ctx_task::SubOpGetOutcome;
    match outcome {
        SubOpGetOutcome::Found(got) => Some(WrappedState::from(got.state.as_ref().to_vec())),
        SubOpGetOutcome::NotFound(_) | SubOpGetOutcome::Infra(_) => None,
    }
}

/// Simulation seam: related contracts whose fetch fails at once, as when no
/// peer can serve them. Keyed by related contract id, so simulations that use
/// distinct ids do not interfere in one process.
#[cfg(any(test, feature = "testing"))]
pub(crate) static FAILING_FETCHES: std::sync::LazyLock<
    crate::util::CompactDashSet<ContractInstanceId>,
> = std::sync::LazyLock::new(crate::util::CompactDashSet::new);

/// Test seam: stands in for the sub-operation GET of [`run_get`].
#[cfg(test)]
pub(crate) type GetHook = Arc<
    dyn Fn(ContractInstanceId) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        + Send
        + Sync,
>;

/// Keyed by related contract id, so tests that use distinct ids do not
/// interfere in one process.
#[cfg(test)]
pub(crate) static GET_HOOKS: std::sync::LazyLock<DashMap<ContractInstanceId, GetHook>> =
    std::sync::LazyLock::new(DashMap::new);

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    #[test]
    fn only_a_peers_fetch_is_remote_demand() {
        use crate::ring::DemandOrigin;
        assert_eq!(FetchDemand::Own.origin(), DemandOrigin::RepairSubOp);
        assert_eq!(FetchDemand::Peer.origin(), DemandOrigin::RemoteSubOp);
    }

    fn src(s: &str) -> Source {
        Source::of(s.parse::<SocketAddr>().unwrap())
    }

    /// One source cannot hold more than its share, and another still can.
    /// FALSIFY: drop the per-source check in `try_acquire`.
    #[test]
    fn one_source_cannot_take_more_than_its_share() {
        let fetches = Arc::new(RelatedFetches::default());
        let a = src("203.0.113.7:1000");
        let held: Vec<_> = (0..PER_SOURCE_SHARE)
            .map(|_| fetches.try_acquire(FetchClass::Remote(a)).unwrap())
            .collect();
        assert!(fetches.try_acquire(FetchClass::Remote(a)).is_none());
        assert!(
            fetches
                .try_acquire(FetchClass::Remote(src("198.51.100.1:1")))
                .is_some(),
            "a second source still has its share"
        );
        assert_eq!(fetches.held_by(a), PER_SOURCE_SHARE);
        drop(held);
        assert_eq!(fetches.held_by(a), 0, "released slots return the share");
        assert!(fetches.try_acquire(FetchClass::Remote(a)).is_some());
    }

    /// Remote and unattributed work together cannot take the local reserve;
    /// the node's own client can.
    /// FALSIFY: drop the `- LOCAL_RESERVE` from the non-local limits.
    #[test]
    fn peers_cannot_take_the_local_reserve() {
        let fetches = Arc::new(RelatedFetches::default());
        let mut held = Vec::new();
        // Many sources, so only the node-wide limit stops them.
        for i in 0..(MAX_INFLIGHT - LOCAL_RESERVE) {
            let class = if i < UNATTRIBUTED_SHARE {
                FetchClass::Unattributed
            } else {
                FetchClass::Remote(src(&format!("10.{}.{}.1:1", i / 200, i % 200)))
            };
            held.push(fetches.try_acquire(class).expect("under the peer limit"));
        }
        assert!(
            fetches
                .try_acquire(FetchClass::Remote(src("192.0.2.1:1")))
                .is_none()
        );
        for _ in 0..LOCAL_RESERVE {
            held.push(
                fetches
                    .try_acquire(FetchClass::Local)
                    .expect("the reserve is the node's own"),
            );
        }
        assert!(
            fetches.try_acquire(FetchClass::Local).is_none(),
            "the node-wide cap still holds"
        );
        assert_eq!(fetches.in_flight(), MAX_INFLIGHT);
        drop(held);
        assert_eq!(fetches.in_flight(), 0);
    }

    /// Unattributed work (a deferred upsert with no known source) holds at
    /// most its share, so it cannot starve the fetches of relayed PUTs, and
    /// the refusal is counted.
    /// FALSIFY: drop the `counts.unattributed < UNATTRIBUTED_SHARE` check in
    /// `try_acquire`, or the `unattributed` increment.
    #[test]
    fn unattributed_work_cannot_take_more_than_its_share() {
        let fetches = Arc::new(RelatedFetches::default());
        let held: Vec<_> = (0..UNATTRIBUTED_SHARE)
            .map(|_| fetches.try_acquire(FetchClass::Unattributed).unwrap())
            .collect();
        assert_eq!(fetches.refused(FetchClass::Unattributed), 0);
        assert!(fetches.try_acquire(FetchClass::Unattributed).is_none());
        assert_eq!(fetches.refused(FetchClass::Unattributed), 1, "counted");
        assert!(
            fetches
                .try_acquire(FetchClass::Remote(src("198.51.100.1:1")))
                .is_some(),
            "a relayed PUT's fetch still has room"
        );
        assert!(fetches.try_acquire(FetchClass::Local).is_some());
        drop(held);
        assert!(
            fetches.try_acquire(FetchClass::Unattributed).is_some(),
            "released slots return the share"
        );
    }

    fn set_get(id: ContractInstanceId, hook: GetHook) {
        GET_HOOKS.insert(id, hook);
    }

    /// This node's own caller does not wait on a GET made for a peer, which may
    /// be declined for room that its own GET gets.
    /// FALSIFY: key `flights` by the id alone (one GET, and both callers fail).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn own_demand_does_not_share_a_peers_get() {
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "related-fetch-own-and-peer",
                0,
            )
            .await;
        let id = ContractInstanceId::new([8u8; 32]);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = calls.clone();
        set_get(
            id,
            Arc::new(move |_id| {
                // The first GET, the peer's, ends without a copy.
                let first = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
                Box::pin(async move {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    !first
                })
            }),
        );
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let fetch = |demand| {
            fetch_single_flight(&op_manager, id, FetchClass::Unattributed, demand, deadline)
        };
        let (peer, own, own_again) = tokio::join!(
            fetch(FetchDemand::Peer),
            fetch(FetchDemand::Own),
            fetch(FetchDemand::Own),
        );
        GET_HOOKS.remove(&id);
        assert_eq!(
            (peer, own, own_again),
            (
                FetchOutcome::Failed,
                FetchOutcome::Fetched,
                FetchOutcome::Fetched
            )
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert!(op_manager.related_fetches.demands_in_flight(id).is_empty());
    }

    /// One GET serves concurrent callers for the same id, and a caller that
    /// gives up at its deadline does not free the slot while the GET runs.
    /// FALSIFY: take the slot in the caller instead of the GET's task (the
    /// slot is released at the deadline), or drop the `flights` lookup (two
    /// GETs).
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_shared_fetch_holds_its_slot_until_the_get_ends() {
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "related-fetch-single-flight",
                0,
            )
            .await;
        let id = ContractInstanceId::new([7u8; 32]);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());
        {
            let calls = calls.clone();
            let gate = gate.clone();
            set_get(
                id,
                Arc::new(move |_id| {
                    let calls = calls.clone();
                    let gate = gate.clone();
                    Box::pin(async move {
                        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        gate.notified().await;
                        true
                    })
                }),
            );
        }
        let source = src("203.0.113.9:4000");
        let class = FetchClass::Remote(source);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let first = {
            let op_manager = op_manager.clone();
            tokio::spawn(async move {
                fetch_single_flight(&op_manager, id, class, FetchDemand::Peer, deadline).await
            })
        };
        let second = {
            let op_manager = op_manager.clone();
            tokio::spawn(async move {
                fetch_single_flight(&op_manager, id, class, FetchDemand::Peer, deadline).await
            })
        };
        // Both callers give up at the deadline; the GET is still running.
        assert_eq!(first.await.unwrap(), FetchOutcome::Failed);
        assert_eq!(second.await.unwrap(), FetchOutcome::Failed);
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "one GET for both callers"
        );
        assert_eq!(
            op_manager.related_fetches.in_flight(),
            1,
            "the slot stays held while the GET runs"
        );
        assert_eq!(op_manager.related_fetches.held_by(source), 1);
        // Well past the deadline and `DEFERRED_RELATED_FETCH_TIMEOUT`, with the
        // GET still running: a later fetch of the same id joins it, and the
        // slot is still held.
        tokio::time::sleep(super::super::DEFERRED_RELATED_FETCH_TIMEOUT * 2).await;
        let late_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        assert_eq!(
            fetch_single_flight(&op_manager, id, class, FetchDemand::Peer, late_deadline).await,
            FetchOutcome::Failed
        );
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a late fetch joins the running GET instead of starting another"
        );
        assert_eq!(op_manager.related_fetches.in_flight(), 1);
        gate.notify_one();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(
            op_manager.related_fetches.in_flight(),
            0,
            "released when the GET ends"
        );
        GET_HOOKS.remove(&id);
    }

    /// A related contract this node has banned is refused at once: no GET
    /// starts, no slot is taken and no flight is recorded, whichever entry
    /// point asks. A flight that was running when the ban began is not joined.
    /// Once the ban ends the contract is fetched again.
    /// FALSIFY: drop the `refuse_if_banned` call in `join_or_start`.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_banned_contract_is_refused_without_a_get_or_a_slot() {
        let (op_manager, _rx, _peers, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers(
                "related-fetch-banned",
                0,
            )
            .await;
        let id = ContractInstanceId::new([9u8; 32]);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Notify::new());
        {
            let calls = calls.clone();
            let gate = gate.clone();
            set_get(
                id,
                Arc::new(move |_id| {
                    let calls = calls.clone();
                    let gate = gate.clone();
                    Box::pin(async move {
                        calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        gate.notified().await;
                        true
                    })
                }),
            );
        }
        let gets = || calls.load(std::sync::atomic::Ordering::SeqCst);
        let ban = || {
            op_manager.ring.contract_ban_list.ban(
                id,
                tokio::time::Instant::now() + std::time::Duration::from_secs(3600),
                crate::ring::contract_ban_list::BanReason::AutoMad,
            )
        };
        let source = src("203.0.113.10:4000");
        let class = FetchClass::Remote(source);
        let fetches = &op_manager.related_fetches;
        let deadline = || tokio::time::Instant::now() + std::time::Duration::from_secs(5);

        ban();
        let started = tokio::time::Instant::now();
        for class in [class, FetchClass::Unattributed, FetchClass::Local] {
            assert!(
                fetch_shared(&op_manager, id, class, FetchDemand::Peer, deadline())
                    .await
                    .is_err(),
                "refused for {class:?}"
            );
        }
        assert_eq!(
            fetch_single_flight(&op_manager, id, class, FetchDemand::Own, deadline()).await,
            FetchOutcome::Refused
        );
        start_hosting_get(
            &op_manager,
            ContractKey::from_id_and_code(id, freenet_stdlib::prelude::CodeHash::new([1u8; 32])),
            class,
        );
        assert_eq!(started.elapsed(), std::time::Duration::ZERO, "at once");
        // Let a GET task run, had one been spawned.
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!(gets(), 0, "no GET");
        assert!(fetches.demands_in_flight(id).is_empty(), "no flight");
        assert_eq!(fetches.in_flight(), 0, "every slot is free");
        assert_eq!(fetches.refused_banned(), 5, "each refusal is counted");
        assert_eq!(fetches.refused(class), 0, "no limit was reached");

        // Not banned: the GET runs and holds its slot.
        op_manager.ring.contract_ban_list.unban(&id);
        let hosted = tokio::spawn({
            let op_manager = op_manager.clone();
            let deadline = deadline();
            async move { fetch_single_flight(&op_manager, id, class, FetchDemand::Peer, deadline).await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        assert_eq!((gets(), fetches.held_by(source)), (1, 1));

        // Banned while it runs: a new caller does not wait on it.
        ban();
        let started = tokio::time::Instant::now();
        assert_eq!(
            fetch_single_flight(&op_manager, id, class, FetchDemand::Peer, deadline()).await,
            FetchOutcome::Refused
        );
        assert_eq!(started.elapsed(), std::time::Duration::ZERO, "at once");
        gate.notify_one();
        assert_eq!(hosted.await.unwrap(), FetchOutcome::Fetched);
        GET_HOOKS.remove(&id);
    }

    /// `run_get` waits for the sub-op GET to end; a timeout around it would
    /// free the slot and the flight while the GET still runs. The test hook
    /// replaces this body, so the property is pinned on the source.
    /// FALSIFY: wrap the `rx` await in `run_get` in `tokio::time::timeout`.
    #[test]
    fn run_get_does_not_time_out_the_sub_op_receiver() {
        let src = include_str!("related_fetch.rs");
        let start = src.find("async fn run_get(").expect("run_get");
        let body = &src[start..];
        let body = &body[..body.find("\n}\n").expect("end of run_get")];
        let code: String = body
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(code.contains("start_sub_op_get(") && code.contains("rx.await"));
        for bound in ["timeout", "select!", "sleep", "deadline", "Instant"] {
            assert!(
                !code.contains(bound),
                "run_get must not bound the sub-op receiver (found `{bound}`)"
            );
        }
    }
}
