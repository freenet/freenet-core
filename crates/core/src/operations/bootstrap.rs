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

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

use crate::node::OpManager;
use crate::ring::PeerKeyLocation;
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
/// would mis-key both. Failover diversity comes from the exclusion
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
    select_bootstrap_gateway(
        op_manager.ring.connection_manager.connection_count(),
        &op_manager.configured_gateways,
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

/// When the last dial to each configured gateway failed (#4166).
///
/// Written by the event loop, read by client GETs. Holds the configured
/// gateways other than this node only, so it cannot grow.
#[derive(Debug)]
pub(crate) struct GatewayDials {
    /// `None` while a dial is running, before the first one, and once any
    /// connection has been made since the failure.
    failed_at: Mutex<HashMap<SocketAddr, Option<Instant>>>,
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

    /// Whether the last dial to every remote gateway (at least one) failed at
    /// `since` or later, whenever it started, and none is being dialled now.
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
/// The evidence has to be fresh: a dial to every remote gateway failed after
/// both the start of the GET and the last moment this node was seen with a
/// connection, and none is being dialled now. A failure from before says
/// little: redials are 30 to 90 s apart (`PeerConnectionBackoff`), and the
/// network may have come back since. So a node that is only slow to connect
/// keeps retrying until one fresh round of dials has failed. The cost is that
/// a GET on a cut-off node may have to wait for the next redial of each
/// gateway: typically up to about 90 s plus the dial, longer with many
/// gateways. If the evidence never completes (a gateway blocked by local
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
