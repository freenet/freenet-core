//! Bootstrap-window gateway fallback shared across operations (#4361 / #4365).
//!
//! A freshly started node has an empty ring (`connections_by_location` has no
//! entries) for its first minutes, yet already holds a live transient transport
//! connection to its gateway. Operation peer-selection consults only the ring,
//! so without a fallback every op in that window either fails or finalizes
//! locally without ever using the transient gateway connection.
//!
//! GET introduced the bounded gateway fallback in #4364; this module lifts the
//! selection core out of GET so PUT, UPDATE, and SUBSCRIBE reuse exactly the
//! same rule at their own decision points (#4365).

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

use crate::node::OpManager;
use crate::ring::{ConnectionManager, PeerKeyLocation, leaves::RingLinks};
use crate::transport::{TransportPublicKey, normalize_mapped_addr};

/// Pure selection core for the bootstrap gateway fallback (#4361).
///
/// Returns the first configured gateway that is not this node and not
/// excluded by the caller's skip predicate — but ONLY when the ring is
/// empty (`ring_connection_count == 0`). A non-empty ring means normal
/// routing had ring entries to consider (its candidates may still all
/// be filtered as transient/visited, but that exhaustion is genuine),
/// so the fallback must stay out of the way.
///
/// Selection is deliberately deterministic (config order), unlike the
/// randomized pick in #3219's CONNECT re-bootstrap: independent selectors
/// (e.g. a client driver and the per-attempt loopback relay) must converge
/// on the same gateway given the same exclusion set — stream claims and
/// route telemetry are attributed via the chosen target, so divergence
/// would mis-key both. The one exception is a gateway with several addresses
/// (#3666): if a dial to it fails between two selections, the later one names
/// its next address. Failover diversity comes from the exclusion
/// predicate (tried/visited), not from randomization.
///
/// Split out from [`bootstrap_gateway_target`] so unit tests can
/// exercise the selection rules without constructing an `OpManager`.
pub(crate) fn select_bootstrap_gateway(
    ring_connection_count: usize,
    configured_gateways: &[PeerKeyLocation],
    own_addr: Option<SocketAddr>,
    is_excluded: impl Fn(SocketAddr) -> bool,
) -> Option<(PeerKeyLocation, SocketAddr)> {
    if ring_connection_count > 0 {
        return None;
    }
    configured_gateways.iter().find_map(|gw| {
        let addr = gw.socket_addr()?;
        if Some(addr) == own_addr || is_excluded(addr) {
            return None;
        }
        Some((gw.clone(), addr))
    })
}

/// Bootstrap gateway fallback (#4361).
///
/// A node whose ring is still empty (`connections_by_location` has no
/// entries) has zero routing candidates, so without a fallback an
/// operation either fails instantly or finalizes locally — even though
/// the node has a live transient transport connection to its gateway
/// (the same connection its CONNECT handshake is negotiating over).
/// Production analog: a freshly started node misbehaves on every op for
/// its first minutes until ring promotion completes.
///
/// When the ring is empty, fall back to a configured gateway. Wire
/// delivery works before ring promotion: the event loop's
/// `OutboundMessageWithTarget` handler resolves targets by socket addr
/// against the transport map (which includes transient connections)
/// and re-dials configured gateways if the transport lapsed. Mirrors
/// the #3219 zero-connection CONNECT re-bootstrap shape, which gates
/// on the same `connection_count() == 0` condition.
///
/// Load-bearing assumption: `connection_count()` counts only **promoted
/// ring** peers (`connections_by_location`), a map disjoint from the
/// transient-connection map. That is what makes `== 0` fire precisely
/// during the bootstrap window (transient gateway connection present,
/// ring not yet formed) and stay out of the way the moment any ring
/// connection is promoted. If a future change ever inserted transient
/// connections into `connections_by_location`, this gate would silently
/// no-op the fallback across all ops.
///
/// Tradeoff for genuinely unreachable gateways (e.g. an offline
/// machine): a dial failure is not surfaced to the waiting driver, so
/// each attempt waits its full per-attempt timeout before advancing,
/// where the pre-fallback behavior failed instantly. The instant
/// failure was a false answer (a false "contract absent" for GET, a
/// false "success" for PUT), so slower but honest is preferred. A client
/// GET does not wait that out: it ends with a "not connected" error once
/// [`ConnectionWatch::until_not_connected`] resolves (#4166). The other operations
/// still do.
pub(crate) fn bootstrap_gateway_target(
    op_manager: &OpManager,
    is_excluded: impl Fn(SocketAddr) -> bool,
) -> Option<(PeerKeyLocation, SocketAddr)> {
    // One address per gateway, the one a CONNECT would dial now: once a dial to
    // it fails, the gateway's next address stands here instead (#3666).
    let gateways = op_manager.gateway_dials.to_dial(
        &op_manager.ring.connection_manager,
        &op_manager.configured_gateways,
        |_| false,
    );
    select_bootstrap_gateway(
        op_manager.ring.connection_manager.connection_count(),
        &gateways,
        op_manager.ring.connection_manager.get_own_addr(),
        is_excluded,
    )
}

/// The least time a client GET searches before it may be told the node is not
/// connected (#4166), so that dials failing at once do not end it straight
/// away.
const NOT_CONNECTED_MIN_SEARCH: Duration = Duration::from_secs(15);

/// How often [`ConnectionWatch::until_not_connected`] looks.
const NOT_CONNECTED_POLL: Duration = Duration::from_millis(500);

/// A longer gap than this between two looks means the watch did not see what
/// happened meanwhile (a reply was being assembled), so the evidence is
/// collected afresh. This does not notice a host that slept: `Instant` stands
/// still during suspend on Linux. [`GatewayDials::reset`] on resume does that.
const NOT_CONNECTED_MAX_GAP: Duration = Duration::from_secs(5);

/// All addresses of the gateway that has `addr`, `addr` included; only `addr`
/// if it is no configured gateway's. For state that belongs to the gateway
/// rather than to one path to it, such as the backoff after it refused a
/// CONNECT: kept for one address only, the gateway's other address would be a
/// way around it.
pub(crate) fn addresses_of_same_gateway(
    configured_gateways: &[PeerKeyLocation],
    addr: SocketAddr,
) -> Vec<SocketAddr> {
    let Some(gateway) = configured_gateways
        .iter()
        .find(|gw| gw.socket_addr() == Some(addr))
    else {
        return vec![addr];
    };
    configured_gateways
        .iter()
        .filter(|gw| gw.pub_key() == gateway.pub_key())
        .filter_map(|gw| gw.socket_addr())
        .collect()
}

/// How dials to the configured gateways went: when the last one to each address
/// failed (#4166), and which address of a gateway to try next (#3666).
///
/// Written by the event loop, read by client GETs and the join loops. Holds the
/// addresses of configured gateways other than this node only, so it cannot
/// grow.
#[derive(Debug)]
pub(crate) struct GatewayDials {
    /// `None` while a dial is running, before the first one, and once any
    /// connection has been made since the failure.
    failed_at: Mutex<HashMap<SocketAddr, Option<Instant>>>,
    turns: Mutex<AddressTurns>,
}

/// The order in which to try the addresses of a gateway: lowest turn first, the
/// configured order among equals. Outlives [`GatewayDials::reset`]: that a
/// connection was made somewhere does not make a failed address work.
#[derive(Debug, Default)]
struct AddressTurns {
    /// Absent is 0: neither failed nor connected yet.
    by_addr: HashMap<SocketAddr, i64>,
    lowest: i64,
    highest: i64,
    /// Addresses whose last dial failed. One that was only refused locally (by
    /// its redial backoff, say) is not added: that says nothing about the path.
    failed: HashSet<SocketAddr>,
}

impl GatewayDials {
    /// `own_pub_key` leaves out this node's own entry, whatever address the
    /// gateway list gives it.
    pub(crate) fn new(
        configured_gateways: &[PeerKeyLocation],
        own_pub_key: &TransportPublicKey,
    ) -> Self {
        Self {
            failed_at: Mutex::new(
                configured_gateways
                    .iter()
                    .filter(|gw| gw.pub_key() != own_pub_key)
                    .filter_map(|gw| gw.socket_addr())
                    .map(|addr| (normalize_mapped_addr(addr), None))
                    .collect(),
            ),
            turns: Mutex::default(),
        }
    }

    /// `gateways` (one entry per address) reduced to one entry per gateway: an
    /// address `in_use` accepts (one with a connection, say) if there is one,
    /// otherwise the address whose turn it is. Keeps the order of `gateways`.
    pub(crate) fn one_address_each(
        &self,
        gateways: &[PeerKeyLocation],
        in_use: impl Fn(SocketAddr) -> bool,
    ) -> Vec<PeerKeyLocation> {
        // Asked before `turns` is locked: `in_use` may take other locks.
        let in_use: Vec<bool> = gateways
            .iter()
            .map(|gw| gw.socket_addr().is_some_and(&in_use))
            .collect();
        let turns = self.turns.lock();
        let rank = |i: usize| {
            let turn = gateways[i]
                .socket_addr()
                .and_then(|addr| turns.by_addr.get(&normalize_mapped_addr(addr)))
                .copied()
                .unwrap_or_default();
            (!in_use[i], turn)
        };
        let mut chosen: Vec<usize> = Vec::new();
        for (i, gw) in gateways.iter().enumerate() {
            match chosen
                .iter_mut()
                .find(|c| gateways[**c].pub_key() == gw.pub_key())
            {
                Some(c) if rank(i) < rank(*c) => *c = i,
                Some(_) => {}
                None => chosen.push(i),
            }
        }
        chosen.into_iter().map(|i| gateways[i].clone()).collect()
    }

    /// [`Self::one_address_each`] of the addresses this node may use now.
    ///
    /// At some addresses a gateway serves this node only as a leaf, outside the
    /// ring (`ring::leaves`, #7074). Those are for a node without working IPv4:
    /// they are left out until the last dial to every other gateway address
    /// failed, and while the node is in the ring. Once it is a leaf it uses
    /// only those, so that it is never half in the ring;
    /// `Ring::leaf_links_to_drop` looks for a way back. A gateway is never a
    /// leaf.
    pub(crate) fn to_dial(
        &self,
        connections: &ConnectionManager,
        gateways: &[PeerKeyLocation],
        in_use: impl Fn(SocketAddr) -> bool,
    ) -> Vec<PeerKeyLocation> {
        let links = connections.ring_links();
        let others_failed = links == RingLinks::None && !connections.is_gateway() && {
            let turns = self.turns.lock();
            gateways
                .iter()
                .filter_map(|gw| gw.socket_addr())
                .filter(|addr| !connections.is_leaf_gateway_addr(*addr))
                .all(|addr| turns.failed.contains(&normalize_mapped_addr(addr)))
        };
        let usable: Vec<PeerKeyLocation> = gateways
            .iter()
            .filter(|gw| {
                gw.socket_addr().is_none_or(|addr| {
                    let as_leaf = connections.is_leaf_gateway_addr(addr);
                    in_use(addr)
                        || match links {
                            RingLinks::None => !as_leaf || others_failed,
                            RingLinks::Leaf => as_leaf,
                            RingLinks::Ring => !as_leaf,
                        }
                })
            })
            .cloned()
            .collect();
        self.one_address_each(&usable, in_use)
    }

    /// A dial to `addr` failed or was refused by its redial backoff: the
    /// gateway's other addresses, if it has any, come first now. Ignored unless
    /// `addr` is a configured gateway's.
    ///
    /// The redial backoff itself stays per address, unlike the backoff after a
    /// refusal: a dead path says nothing about the other. A gateway that is down
    /// is thus dialled at each address in turn, still once per round.
    pub(crate) fn try_others_first(&self, addr: SocketAddr) {
        let addr = normalize_mapped_addr(addr);
        if self.failed_at.lock().contains_key(&addr) {
            let mut turns = self.turns.lock();
            turns.highest += 1;
            let turn = turns.highest;
            turns.by_addr.insert(addr, turn);
        }
    }

    /// A connection to `addr` was made: stay with that address of the gateway.
    /// Ignored unless `addr` is a configured gateway's.
    pub(crate) fn record_connected(&self, addr: SocketAddr) {
        let addr = normalize_mapped_addr(addr);
        if self.failed_at.lock().contains_key(&addr) {
            let mut turns = self.turns.lock();
            turns.lowest -= 1;
            let turn = turns.lowest;
            turns.by_addr.insert(addr, turn);
            turns.failed.remove(&addr);
        }
    }

    fn set(&self, addr: SocketAddr, failed_at: Option<Instant>) {
        if let Some(entry) = self.failed_at.lock().get_mut(&normalize_mapped_addr(addr)) {
            *entry = failed_at;
        }
    }

    /// A dial to `addr` started: it may succeed, so an earlier failure no
    /// longer counts. Ignored unless `addr` is a configured gateway.
    pub(crate) fn record_started(&self, addr: SocketAddr) {
        self.set(addr, None);
    }

    /// A dial to `addr` failed. Ignored unless `addr` is a configured gateway.
    pub(crate) fn record_failure(&self, addr: SocketAddr) {
        self.set(addr, Some(Instant::now()));
        self.try_others_first(addr);
        let addr = normalize_mapped_addr(addr);
        if self.failed_at.lock().contains_key(&addr) {
            self.turns.lock().failed.insert(addr);
        }
    }

    /// Forget every failure. Called when any connection is established, to a
    /// gateway or not (the network is reachable, so earlier failures say
    /// nothing), and when the host resumes from suspend.
    pub(crate) fn reset(&self) {
        self.failed_at.lock().values_mut().for_each(|at| *at = None);
    }

    /// Whether a gateway other than this node is configured.
    fn has_remote_gateway(&self) -> bool {
        !self.failed_at.lock().is_empty()
    }

    /// Whether the last dial to every address of every remote gateway (at least
    /// one) failed at `since` or later, whenever it started, and none is being
    /// dialled now.
    pub(crate) fn all_failed_since(&self, since: Instant) -> bool {
        let failed_at = self.failed_at.lock();
        !failed_at.is_empty()
            && failed_at
                .values()
                .all(|at| at.is_some_and(|at| at >= since))
    }
}

/// Whether this node has gateways to join through and currently no connection
/// at all, in the ring or outside it (#4166). It says nothing about how long
/// that has been so, nor whether it is about to end.
///
/// `false` for a node with no gateway but itself: an isolated or
/// single-gateway network has nobody to connect to, and its answers are final.
pub(crate) fn has_no_connection(op_manager: &OpManager) -> bool {
    let connections = &op_manager.ring.connection_manager;
    connections.connection_count() == 0
        && connections.transient_count() == 0
        && connections.open_transport_count() == 0
        && op_manager.gateway_dials.has_remote_gateway()
}

/// Decides, for one client GET, that this node is not connected (#4166).
///
/// The evidence has to be fresh: a dial to every remote gateway, at each of its
/// addresses, failed after both the start of the GET and the last moment this
/// node was seen with a connection, and none is being dialled now. A failure from before says
/// little: redials are 30 to 90 s apart (`PeerConnectionBackoff`), and the
/// network may have come back since. So a node that is only slow to connect
/// keeps retrying until one fresh round of dials has failed. The cost is that
/// a GET on a cut-off node may have to wait for the next redial of each
/// gateway: typically up to about 90 s plus the dial, longer with many
/// gateways or with several addresses each, which are dialled in turn. If the evidence never completes (a gateway blocked by local
/// policy is never dialled), the GET runs out its retries and still ends as
/// not connected, by [`has_no_connection`].
///
/// Only gateway dials count as running. A dial to a cached peer does not hold
/// the answer back; those run at startup, before the gateway rounds.
///
/// Lives as long as the GET, across its attempts.
#[derive(Debug)]
pub(crate) struct ConnectionWatch {
    started: Instant,
    /// Failures from before this do not count.
    evidence_from: Instant,
    last_look: Instant,
}

impl ConnectionWatch {
    pub(crate) fn start() -> Self {
        let now = Instant::now();
        Self {
            started: now,
            evidence_from: now,
            last_look: now,
        }
    }

    /// Resolves once this node is known not to be connected; pends for as long
    /// as it is not. Dropping the future keeps what was learnt.
    pub(crate) async fn until_not_connected(&mut self, op_manager: &OpManager) {
        loop {
            let now = Instant::now();
            if !has_no_connection(op_manager)
                || now.duration_since(self.last_look) > NOT_CONNECTED_MAX_GAP
            {
                self.evidence_from = now;
            }
            self.last_look = now;
            if now.duration_since(self.started) >= NOT_CONNECTED_MIN_SEARCH
                && has_no_connection(op_manager)
                && op_manager
                    .gateway_dials
                    .all_failed_since(self.evidence_from)
            {
                return;
            }
            tokio::time::sleep(NOT_CONNECTED_POLL).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #4166: "every gateway failed" needs a finished, failed dial to each
    /// remote gateway, recent enough. This node's own entry (found by key, at
    /// whatever address) and unknown addresses do not count, and a new dial or
    /// any connection clears it.
    #[tokio::test(start_paused = true)]
    async fn gateway_dials_all_failed_needs_a_fresh_failure_of_every_remote_gateway() {
        let (own, a, b) = (gw(4001), gw(4002), gw(4003));
        let addr = |p: &PeerKeyLocation| p.socket_addr().unwrap();
        let dials = GatewayDials::new(&[own.clone(), a.clone(), b.clone()], own.pub_key());
        let start = Instant::now();
        assert!(!dials.all_failed_since(start), "nothing dialled yet");
        dials.record_failure(addr(&a));
        dials.record_failure(addr(&gw(4999)));
        assert!(!dials.all_failed_since(start), "b was not dialled");
        let SocketAddr::V4(b_v4) = addr(&b) else {
            unreachable!("gw() builds IPv4")
        };
        dials.record_failure(SocketAddr::from((b_v4.ip().to_ipv6_mapped(), b_v4.port())));
        assert!(dials.all_failed_since(start));

        tokio::time::advance(Duration::from_secs(1)).await;
        let later = Instant::now();
        assert!(!dials.all_failed_since(later), "both failures are too old");
        dials.record_failure(addr(&a));
        assert!(!dials.all_failed_since(later), "b's failure is too old");
        dials.record_started(addr(&a));
        assert!(!dials.all_failed_since(start), "a is being dialled");
        dials.record_failure(addr(&a));
        assert!(dials.all_failed_since(start));
        dials.reset();
        assert!(!dials.all_failed_since(start));

        for none in [vec![], vec![own.clone()]] {
            let dials = GatewayDials::new(&none, own.pub_key());
            assert!(!dials.has_remote_gateway());
            assert!(!dials.all_failed_since(start), "no remote gateway");
        }
    }

    /// #4166: failures reported while the watch was not looking do not count,
    /// since a connection may have come and gone unseen; a new one does.
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn connection_watch_collects_afresh_after_a_gap() {
        let gateway = gw(4004);
        let (op_manager, _rx, _, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_gateways(
                "connection-watch-gap",
                0,
                std::slice::from_ref(&gateway),
            )
            .await;
        let addr = gateway.socket_addr().unwrap();
        let mut watch = ConnectionWatch::start();
        let ends_within = async |watch: &mut ConnectionWatch, secs| {
            let limit = Duration::from_secs(secs);
            tokio::time::timeout(limit, watch.until_not_connected(&op_manager))
                .await
                .is_ok()
        };
        assert!(!ends_within(&mut watch, 1).await);
        op_manager.gateway_dials.record_failure(addr);
        tokio::time::sleep(NOT_CONNECTED_MIN_SEARCH).await;
        assert!(!ends_within(&mut watch, 4).await, "reported in the gap");
        op_manager.gateway_dials.record_failure(addr);
        assert!(ends_within(&mut watch, 1).await, "a fresh failure");
    }

    /// #3666: a gateway counts once whatever number of addresses it has. The
    /// address used is the first until it fails, then the next, then round
    /// again, and one that connected is kept until it fails.
    #[test]
    fn one_address_each_moves_on_after_a_failure_and_keeps_what_connected() {
        let v4: SocketAddr = "192.0.2.1:31337".parse().unwrap();
        let v6: SocketAddr = "[2001:db8::1]:31337".parse().unwrap();
        let own = gw(4001);
        for (first, second) in [(v4, v6), (v6, v4)] {
            let key = gw(4005).pub_key().clone();
            let other = gw(4006);
            let gateways = [
                PeerKeyLocation::new(key.clone(), first),
                PeerKeyLocation::new(key, second),
                other.clone(),
            ];
            let dials = GatewayDials::new(&gateways, own.pub_key());
            let now = |in_use: Option<SocketAddr>| {
                let chosen = dials.one_address_each(&gateways, |addr| Some(addr) == in_use);
                assert_eq!(chosen.len(), 2, "one entry per gateway: {chosen:?}");
                assert_eq!(chosen[1], other, "the other gateway is unaffected");
                chosen[0].socket_addr().unwrap()
            };
            assert_eq!(now(None), first);
            assert_eq!(now(Some(second)), second, "an address in use wins");
            dials.record_failure(first);
            assert_eq!(now(None), second);
            dials.record_failure(second);
            assert_eq!(now(None), first, "round again");
            dials.try_others_first(first);
            assert_eq!(now(None), second);
            dials.record_connected(second);
            dials.reset();
            assert_eq!(now(None), second, "a connection does not revive the first");
            dials.record_failure(second);
            assert_eq!(now(None), first);
            // Not configured: nothing is kept for it.
            dials.record_failure("192.0.2.99:1".parse().unwrap());
            assert_eq!(dials.turns.lock().by_addr.len(), 2);
        }
    }

    /// #3666: a client operation on a node with no connections goes to one
    /// address of a gateway, to the other once a dial to the first has failed,
    /// and never to the same gateway a second time through its other address.
    #[tokio::test]
    async fn bootstrap_target_moves_to_a_gateways_other_address() {
        let first = gw(4010);
        let second = PeerKeyLocation::new(
            first.pub_key().clone(),
            "[2001:db8::1]:4010".parse().unwrap(),
        );
        let (op_manager, _rx, _, _guards) =
            crate::operations::route_attempt::driver_test_support::op_manager_with_peers_and_gateways(
                "bootstrap-target-3666",
                0,
                &[first.clone(), second.clone()],
            )
            .await;
        let addr = |p: &PeerKeyLocation| p.socket_addr().unwrap();
        let target = |tried: &[SocketAddr]| {
            bootstrap_gateway_target(&op_manager, |a| tried.contains(&a)).map(|(_, a)| a)
        };
        assert_eq!(target(&[]), Some(addr(&first)));
        assert_eq!(target(&[addr(&first)]), None, "asked already");
        op_manager.gateway_dials.record_failure(addr(&first));
        assert_eq!(target(&[addr(&first)]), Some(addr(&second)));
    }

    /// #3666: a gateway is only known to be out of reach once each of its
    /// addresses has failed.
    #[test]
    fn all_failed_needs_every_address_of_a_gateway() {
        let (a, own) = (gw(4007), gw(4001));
        let second = PeerKeyLocation::new(a.pub_key().clone(), "[2001:db8::1]:1".parse().unwrap());
        let gateways = [a.clone(), second.clone()];
        let dials = GatewayDials::new(&gateways, own.pub_key());
        let start = Instant::now();
        dials.record_failure(a.socket_addr().unwrap());
        assert!(!dials.all_failed_since(start));
        dials.record_failure(second.socket_addr().unwrap());
        assert!(dials.all_failed_since(start));
    }

    #[test]
    fn addresses_of_same_gateway_go_by_key() {
        let (a, b) = (gw(4008), gw(4009));
        let second: SocketAddr = "[2001:db8::1]:1".parse().unwrap();
        let gateways = [
            a.clone(),
            b.clone(),
            PeerKeyLocation::new(a.pub_key().clone(), second),
        ];
        let (a, b) = (a.socket_addr().unwrap(), b.socket_addr().unwrap());
        for (addr, expected) in [
            (a, vec![a, second]),
            (second, vec![a, second]),
            (b, vec![b]),
        ] {
            assert_eq!(addresses_of_same_gateway(&gateways, addr), expected);
        }
        let unknown = "192.0.2.99:1".parse().unwrap();
        assert_eq!(addresses_of_same_gateway(&gateways, unknown), vec![unknown]);
    }

    fn gw(port: u16) -> PeerKeyLocation {
        let key = crate::transport::TransportPublicKey::from_bytes([port as u8; 32]);
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        PeerKeyLocation::new(key, addr)
    }

    /// Regression for #4361: a node with an empty ring but configured
    /// gateways must select a gateway instead of exhausting. Before the
    /// fix, every op on a freshly-bootstrapped node misbehaved without
    /// sending a single wire message.
    #[test]
    fn bootstrap_fallback_selects_gateway_when_ring_empty() {
        let gateway = gw(4001);
        let selected = select_bootstrap_gateway(0, std::slice::from_ref(&gateway), None, |_| false);
        let (peer, addr) = selected.expect("empty ring + configured gateway must select it");
        assert_eq!(peer.socket_addr(), gateway.socket_addr());
        assert_eq!(addr, gateway.socket_addr().unwrap());
    }

    /// The fallback must stay out of the way when the ring has ANY
    /// connections — a non-empty ring means normal routing had its
    /// chance and exhaustion is genuine.
    #[test]
    fn bootstrap_fallback_inactive_when_ring_non_empty() {
        let gateway = gw(4001);
        assert!(
            select_bootstrap_gateway(1, &[gateway], None, |_| false).is_none(),
            "fallback must not fire with ring connections present"
        );
    }

    /// A gateway node must never select itself (self-loop guard), but
    /// must still be able to fall back to OTHER configured gateways.
    #[test]
    fn bootstrap_fallback_skips_self() {
        let gw1 = gw(4001);
        let gw2 = gw(4002);
        let own_addr = gw1.socket_addr();
        let selected =
            select_bootstrap_gateway(0, &[gw1.clone(), gw2.clone()], own_addr, |_| false);
        let (peer, _) = selected.expect("second gateway should be selected");
        assert_eq!(
            peer.socket_addr(),
            gw2.socket_addr(),
            "self gateway must be skipped"
        );
        assert!(
            select_bootstrap_gateway(0, std::slice::from_ref(&gw1), gw1.socket_addr(), |_| false)
                .is_none(),
            "sole self gateway must yield no fallback"
        );
    }

    /// Already-tried/visited gateways are excluded, so retries cannot
    /// loop on the same gateway and a request that already traversed a
    /// gateway is never bounced back to it.
    #[test]
    fn bootstrap_fallback_excludes_tried_gateways() {
        let gw1 = gw(4001);
        let gw2 = gw(4002);
        let tried = [gw1.socket_addr().unwrap()];
        let selected = select_bootstrap_gateway(0, &[gw1.clone(), gw2.clone()], None, |addr| {
            tried.contains(&addr)
        });
        let (peer, _) = selected.expect("untried gateway should be selected");
        assert_eq!(peer.socket_addr(), gw2.socket_addr());
        let all_tried = [gw1.socket_addr().unwrap(), gw2.socket_addr().unwrap()];
        assert!(
            select_bootstrap_gateway(0, &[gw1, gw2], None, |addr| all_tried.contains(&addr))
                .is_none(),
            "all gateways tried must yield no fallback"
        );
    }

    /// Boundary: a node with an empty ring but NO configured gateways has
    /// nothing to fall back to, so selection yields `None` and the caller
    /// keeps its genuinely-isolated path (PUT finalizes locally, UPDATE /
    /// SUBSCRIBE return an explicit error). The fallback is strictly
    /// additive — it never fires when there is no usable gateway.
    #[test]
    fn bootstrap_fallback_none_when_no_gateways_configured() {
        assert!(
            select_bootstrap_gateway(0, &[], None, |_| false).is_none(),
            "empty ring with no configured gateways must yield no fallback"
        );
    }
}
