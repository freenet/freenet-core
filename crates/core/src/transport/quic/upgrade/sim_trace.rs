//! What a simulation test can see of the QUIC upgrades of its nodes, and the two
//! faults it can inject (#5940, step e5a-5b). Compiled for tests only.
//!
//! The test takes a [`QuicUpgradeTrace`] from `SimNetwork::quic_upgrade_trace`
//! before the run. Each node's transport finds it when it opens, by its network.
//! The handle holds its data in an `Arc`, so it can be read after the run has
//! consumed the network.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use super::policy::QuicPathPermits;

type Version = (u8, u8, u16);

/// One thing a node's upgrades did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuicUpgradeRecord {
    /// Since the first record, on the clock of the runtime that recorded it. The
    /// direct runner has one runtime, so times compare across nodes. Under turmoil
    /// each host's clock starts when its runtime is built, so compare times only
    /// within one node.
    pub at: Duration,
    pub node: SocketAddr,
    pub peer: SocketAddr,
    /// The session's number in its node; 0 for a node with QUIC off, and for a
    /// record about no session (an injected fault, with the node as `peer`).
    pub session: u64,
    /// An `Outcome` in its `Debug` form, or `received ...`, `sent ...`,
    /// `closed path with ...`, `stale connection ...`, `session ended`,
    /// `injected an Initial`, `failed the endpoint at <ms> ms`.
    pub what: String,
    /// The path permits the node held just after this.
    pub permits: usize,
}

#[derive(Default)]
struct TraceData {
    records: Mutex<Vec<QuicUpgradeRecord>>,
    wrong_record: Mutex<BTreeSet<SocketAddr>>,
    down_at: Mutex<BTreeMap<SocketAddr, Duration>>,
    permits: Mutex<BTreeMap<SocketAddr, QuicPathPermits>>,
    connections: Mutex<BTreeMap<SocketAddr, usize>>,
    /// Nodes that receive an extra Initial each time they allow a peer.
    initial_on_attempt: Mutex<BTreeSet<SocketAddr>>,
    /// A data ramp start of the test's own, in seconds on the virtual clock;
    /// negative for one before the run began.
    ramp_start: Mutex<Option<i64>>,
    /// Nodes that run the release's own share instead ([`QuicUpgradeTrace::run_without_ramp`]).
    no_ramp: Mutex<BTreeSet<SocketAddr>>,
    /// Nodes that build their paths to refuse data while they advertise the bit.
    refuse_data: Mutex<BTreeSet<SocketAddr>>,
    /// Version remappings applied when the upgrade machine reads a peer's
    /// reported version: `reported -> as_version`.
    version_remaps: Mutex<BTreeMap<Version, Version>>,
    /// Per-peer version remappings checked before `version_remaps`:
    /// `(peer_addr, reported) -> as_version`.
    peer_version_remaps: Mutex<BTreeMap<(SocketAddr, Version), Version>>,
    /// Nodes that rebuild their QUIC endpoint when it dies
    /// ([`QuicUpgradeTrace::rebuild_endpoint`]).
    rebuild: Mutex<BTreeSet<SocketAddr>>,
    /// Nodes treated as exiting for their supervisor when their endpoint
    /// dies ([`QuicUpgradeTrace::supervise`]).
    supervised: Mutex<BTreeSet<SocketAddr>>,
}

/// A network's upgrade records. Clones share them.
#[derive(Clone, Default)]
pub struct QuicUpgradeTrace {
    data: Arc<TraceData>,
    epoch: Arc<Mutex<Option<tokio::time::Instant>>>,
}

impl QuicUpgradeTrace {
    /// Every record so far, in the order they happened.
    pub fn records(&self) -> Vec<QuicUpgradeRecord> {
        self.data.records.lock().clone()
    }

    /// The time now, on the clock of [`QuicUpgradeRecord::at`].
    pub fn now(&self) -> Duration {
        let now = tokio::time::Instant::now();
        now.saturating_duration_since(*self.epoch.lock().get_or_insert(now))
    }

    /// What `node` recorded about `peer`, in order.
    pub fn of(&self, node: SocketAddr, peer: SocketAddr) -> Vec<QuicUpgradeRecord> {
        self.records()
            .into_iter()
            .filter(|record| record.node == node && record.peer == peer)
            .collect()
    }

    /// Records of `node` about anyone whose `what` starts with `prefix`.
    pub fn matching(&self, node: SocketAddr, prefix: &str) -> Vec<QuicUpgradeRecord> {
        self.records()
            .into_iter()
            .filter(|record| record.node == node && record.what.starts_with(prefix))
            .collect()
    }

    /// The UDP connections `node`'s transport opened, with QUIC on or off.
    pub fn connections_opened(&self, node: SocketAddr) -> usize {
        self.data
            .connections
            .lock()
            .get(&node)
            .copied()
            .unwrap_or(0)
    }

    /// The path permits `node` holds now; `None` when it has no upgrades.
    pub fn permits_in_use(&self, node: SocketAddr) -> Option<usize> {
        self.data
            .permits
            .lock()
            .get(&node)
            .map(QuicPathPermits::in_use)
    }

    /// `node` compares a new path's key with a record that does not match, so it
    /// closes the path with IDENTITY_MISMATCH. The handshake itself is pinned to
    /// the right key: a record that disagrees with the pinned key cannot be made
    /// any other way from outside the node.
    pub fn make_record_wrong(&self, node: SocketAddr) {
        self.data.wrong_record.lock().insert(node);
    }

    /// Each time `node` allows a peer's address, it receives at once an Initial
    /// with that address as its source and a connection ID the peer never used,
    /// so the Initial gets there before anything the peer sends.
    pub fn send_initial_on_each_attempt(&self, node: SocketAddr) {
        self.data.initial_on_attempt.lock().insert(node);
    }

    /// Every node with no `quic-data-percent` ramps its data share
    /// (`slice::ramp_percent`) from a start `ago` before the run began (zero:
    /// from the run's start), in place of the release's
    /// `QUIC_DATA_RAMP_START`, so a short run can cover any part of the ramp
    /// on the real curve.
    pub fn ramp_data_started_before(&self, ago: Duration) {
        *self.data.ramp_start.lock() = Some(-i64::try_from(ago.as_secs()).unwrap_or(i64::MAX));
    }

    /// `node` takes no ramp from [`Self::ramp_data_started_before`]: it runs the
    /// share this build gives with no ramp (`QUIC_DATA_RAMP_START = None`, so
    /// the fixed `QUIC_DATA_PERCENT`), as a node on the emergency-stop release
    /// does.
    pub fn run_without_ramp(&self, node: SocketAddr) {
        self.data.no_ramp.lock().insert(node);
    }

    /// `node` advertises its data bit but builds every path to refuse data, as a
    /// node with a gating bug would. Its peer sends data, the node refuses it and
    /// closes the path, and the pair's data goes on UDP.
    pub fn refuse_data_while_advertising(&self, node: SocketAddr) {
        self.data.refuse_data.lock().insert(node);
    }

    /// A peer at `peer` that reports `reported` is treated as running
    /// `as_version` when the upgrade machine reads its version. Scoped to
    /// `(peer, reported)` so multiple peers in the same simulation can remap
    /// the same wire-advertised version (for example `min`) to different
    /// targets without colliding, and a broken wire override that fails to
    /// advertise `reported` still does not match.
    ///
    /// # Panics
    /// If `(peer, reported)` is already mapped to a different version.
    pub fn remap_peer_version(&self, peer: SocketAddr, reported: Version, as_version: Version) {
        let mut remaps = self.data.peer_version_remaps.lock();
        if let Some(&prev) = remaps.get(&(peer, reported)) {
            assert_eq!(
                prev, as_version,
                "conflicting remap for peer {peer} reporting {reported:?}: \
                 {prev:?} vs {as_version:?}"
            );
        }
        remaps.insert((peer, reported), as_version);
    }

    /// Any peer that reports `reported` is treated as running `as_version`
    /// when the upgrade machine reads its version (unless a per-peer entry
    /// from [`Self::remap_peer_version`] matches first). Distinct `reported`
    /// versions can be remapped independently.
    ///
    /// # Panics
    /// If `reported` is already mapped to a different version.
    pub fn remap_version(&self, reported: Version, as_version: Version) {
        let mut remaps = self.data.version_remaps.lock();
        if let Some(&prev) = remaps.get(&reported) {
            assert_eq!(
                prev, as_version,
                "conflicting remap for reported version {reported:?}: {prev:?} vs {as_version:?}"
            );
        }
        remaps.insert(reported, as_version);
    }

    /// A peer that reports `real` is treated as running `release` when the machine
    /// reads its version. Only for what the crate's version cannot yet show: this
    /// tree carries the negotiation and reports the last release, which is below
    /// the floor until the release bump. A peer advertising an older version is
    /// not affected.
    pub fn run_as_release(&self, real: Version, release: Version) {
        self.remap_version(real, release);
    }

    /// `node`'s QUIC endpoint driver fails `at` after its transport opens, on the
    /// path clock (the network's VirtualTime in simulation). The node records
    /// `failed the endpoint at <ms> ms` with that clock's time.
    pub fn fail_endpoint_at(&self, node: SocketAddr, at: Duration) {
        self.data.down_at.lock().insert(node, at);
    }

    /// `node` rebuilds its QUIC endpoint in process when it dies, as a node
    /// with no supervisor does once `quic::rebuild::ENDPOINT_REBUILD` is on
    /// (#6272). The node records `rebuilt the endpoint at <ms> ms` on the path
    /// clock for each endpoint it builds in place of a dead one. A fault set
    /// with [`Self::fail_endpoint_at`] fails only the first endpoint.
    pub fn rebuild_endpoint(&self, node: SocketAddr) {
        self.data.rebuild.lock().insert(node);
    }

    /// `node` counts as exiting for its supervisor when its endpoint dies, as
    /// a node run with `FREENET_SUPERVISED` does, for the decision whether it
    /// rebuilds the endpoint (`quic::rebuild::enabled_at`): it never does.
    pub fn supervise(&self, node: SocketAddr) {
        self.data.supervised.lock().insert(node);
    }

    pub(crate) fn node(&self, addr: SocketAddr) -> NodeTrace {
        NodeTrace {
            trace: self.clone(),
            addr,
        }
    }
}

/// A [`QuicUpgradeTrace`], for one node.
#[derive(Clone)]
pub(crate) struct NodeTrace {
    trace: QuicUpgradeTrace,
    addr: SocketAddr,
}

impl NodeTrace {
    pub(crate) fn connection_opened(&self) {
        *self
            .trace
            .data
            .connections
            .lock()
            .entry(self.addr)
            .or_default() += 1;
    }

    pub(crate) fn record(&self, peer: SocketAddr, session: u64, what: String) {
        let at = self.trace.now();
        let permits = self
            .trace
            .data
            .permits
            .lock()
            .get(&self.addr)
            .map_or(0, QuicPathPermits::in_use);
        self.trace.data.records.lock().push(QuicUpgradeRecord {
            at,
            node: self.addr,
            peer,
            session,
            what,
            permits,
        });
    }

    /// The version the machine reads for `peer` when it reports `reported`.
    pub(crate) fn peer_version(
        &self,
        peer: SocketAddr,
        reported: Option<Version>,
    ) -> Option<Version> {
        let reported = reported?;
        if let Some(&mapped) = self
            .trace
            .data
            .peer_version_remaps
            .lock()
            .get(&(peer, reported))
        {
            return Some(mapped);
        }
        let remaps = self.trace.data.version_remaps.lock();
        Some(remaps.get(&reported).copied().unwrap_or(reported))
    }

    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub(crate) fn initial_on_each_attempt(&self) -> bool {
        self.trace
            .data
            .initial_on_attempt
            .lock()
            .contains(&self.addr)
    }

    /// Deliver `datagram` to this node's socket, as sent from `source`, and
    /// record that it was (`injected an Initial`), so a test can check the
    /// hook ran rather than infer it. Nothing is recorded when the node's
    /// network cannot be found.
    pub(crate) fn deliver_to_node(&self, datagram: Vec<u8>, source: SocketAddr) {
        if crate::transport::in_memory_socket::deliver_packet_at(self.addr, datagram, source) {
            self.record(source, 0, "injected an Initial".to_string());
        }
    }

    pub(crate) fn data_ramp_start(&self) -> Option<i64> {
        if self.runs_without_ramp() {
            return None;
        }
        *self.trace.data.ramp_start.lock()
    }

    /// Whether this node runs as the emergency-stop release
    /// ([`QuicUpgradeTrace::run_without_ramp`]).
    pub(crate) fn runs_without_ramp(&self) -> bool {
        self.trace.data.no_ramp.lock().contains(&self.addr)
    }

    pub(crate) fn refuses_data_while_advertising(&self) -> bool {
        self.trace.data.refuse_data.lock().contains(&self.addr)
    }

    pub(crate) fn wrong_record(&self) -> bool {
        self.trace.data.wrong_record.lock().contains(&self.addr)
    }

    pub(crate) fn down_at(&self) -> Option<Duration> {
        self.trace.data.down_at.lock().get(&self.addr).copied()
    }

    /// Whether this node rebuilds its endpoint ([`QuicUpgradeTrace::rebuild_endpoint`]).
    pub(crate) fn rebuilds_endpoint(&self) -> bool {
        self.trace.data.rebuild.lock().contains(&self.addr)
    }

    /// Whether this node counts as supervised ([`QuicUpgradeTrace::supervise`]).
    pub(crate) fn supervised(&self) -> bool {
        self.trace.data.supervised.lock().contains(&self.addr)
    }

    pub(crate) fn register_permits(&self, permits: QuicPathPermits) {
        self.trace.data.permits.lock().insert(self.addr, permits);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remap_version_supports_multiple_non_identity_remaps_and_peer_isolation() {
        let trace = QuicUpgradeTrace::default();
        let node = trace.node(([127, 0, 0, 1], 30000).into());
        let peer_a: SocketAddr = ([127, 0, 0, 1], 30001).into();
        let peer_b: SocketAddr = ([127, 0, 0, 1], 30002).into();
        let peer_c: SocketAddr = ([127, 0, 0, 1], 30003).into();

        // No remaps configured: versions pass through unchanged.
        assert_eq!(node.peer_version(peer_a, None), None);
        assert_eq!(node.peer_version(peer_a, Some((1, 0, 0))), Some((1, 0, 0)));

        // Two distinct non-identity global remaps coexist (neither could pass
        // by falling back to the unmapped input).
        trace.run_as_release((0, 2, 153), (0, 2, 154));
        trace.remap_version((0, 2, 157), (0, 2, 148));
        assert_eq!(
            node.peer_version(peer_a, Some((0, 2, 153))),
            Some((0, 2, 154))
        );
        assert_eq!(
            node.peer_version(peer_a, Some((0, 2, 157))),
            Some((0, 2, 148))
        );
        assert_eq!(
            node.peer_version(peer_a, Some((0, 2, 160))),
            Some((0, 2, 160))
        );
        assert_eq!(node.peer_version(peer_a, None), None);

        // Per-peer remaps isolate two peers reporting the same version and
        // take precedence over global remaps without affecting other peers.
        trace.remap_peer_version(peer_a, (0, 2, 157), (0, 2, 147));
        trace.remap_peer_version(peer_b, (0, 2, 157), (0, 2, 149));
        assert_eq!(
            node.peer_version(peer_a, Some((0, 2, 157))),
            Some((0, 2, 147))
        );
        assert_eq!(
            node.peer_version(peer_b, Some((0, 2, 157))),
            Some((0, 2, 149))
        );
        assert_eq!(
            node.peer_version(peer_c, Some((0, 2, 157))),
            Some((0, 2, 148)),
            "peer without a per-peer entry falls back to the global remap"
        );
        // If peer_a reports a different version than expected, its per-peer
        // entry does not match.
        assert_eq!(node.peer_version(peer_a, Some((1, 0, 0))), Some((1, 0, 0)));
        // Non-identity global `run_as_release` entry is still intact.
        assert_eq!(
            node.peer_version(peer_b, Some((0, 2, 153))),
            Some((0, 2, 154))
        );

        // Re-inserting the same mapping is idempotent.
        trace.remap_version((0, 2, 157), (0, 2, 148));
        trace.remap_peer_version(peer_a, (0, 2, 157), (0, 2, 147));
    }

    #[test]
    #[should_panic(expected = "conflicting remap for reported version")]
    fn remap_version_rejects_conflicting_overwrite() {
        let trace = QuicUpgradeTrace::default();
        trace.remap_version((0, 2, 157), (0, 2, 148));
        trace.remap_version((0, 2, 157), (0, 2, 149));
    }

    #[test]
    #[should_panic(expected = "conflicting remap for peer")]
    fn remap_peer_version_rejects_conflicting_overwrite() {
        let trace = QuicUpgradeTrace::default();
        let peer: SocketAddr = ([127, 0, 0, 1], 30001).into();
        trace.remap_peer_version(peer, (0, 2, 157), (0, 2, 148));
        trace.remap_peer_version(peer, (0, 2, 157), (0, 2, 149));
    }
}
