//! Counters for this node's own failed attempts to join or connect, exported
//! on `router_snapshot` (#6813). Counts only: no address, peer id or key is
//! recorded. Each counter is incremented by the code that makes the decision
//! (see the call sites), never derived from other collections.
//!
//! Reasons not counted here because an existing counter already covers them:
//! - native setup timed out as joiner: `native_setup_outcome` event
//!   (`timed_out`, side `connect_joiner`);
//! - accepted but never promoted: `bootstrap_transient_expired`.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

static HOLE_PUNCH_DEADLINE: AtomicU64 = AtomicU64::new(0);
static CONNECT_REJECTED: AtomicU64 = AtomicU64::new(0);

/// The outbound UDP hole-punch hit its deadline ("max connection attempts
/// reached", `transport/connection_handler.rs`).
pub(crate) fn record_hole_punch_deadline() {
    HOLE_PUNCH_DEADLINE.fetch_add(1, Relaxed);
}

/// This node, as joiner, received an explicit `ConnectMsg::Rejected`
/// (`operations/connect/op_ctx_task.rs`). The message carries only the
/// desired location, not the relay's reject reason, so this is one bucket.
pub(crate) fn record_connect_rejected() {
    CONNECT_REJECTED.fetch_add(1, Relaxed);
}

/// Totals since the process started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct JoinFailureTotals {
    pub hole_punch_deadline: u64,
    pub connect_rejected: u64,
}

pub(crate) fn totals() -> JoinFailureTotals {
    JoinFailureTotals {
        hole_punch_deadline: HOLE_PUNCH_DEADLINE.load(Relaxed),
        connect_rejected: CONNECT_REJECTED.load(Relaxed),
    }
}

impl JoinFailureTotals {
    /// Write these totals into the router snapshot's join-failure fields.
    pub(crate) fn fill_router_snapshot(&self, snapshot: &mut crate::router::RouterSnapshotInfo) {
        snapshot.join_failure_hole_punch_deadline_total = Some(self.hole_punch_deadline);
        snapshot.join_failure_connect_rejected_total = Some(self.connect_rejected);
    }
}

/// Tracks how long this node has continuously been connected to a gateway
/// only through transient connections while holding no ring connection.
#[derive(Debug, Default)]
pub(crate) struct GatewayTransientOnlyTimer {
    since: Option<std::time::Instant>,
}

impl GatewayTransientOnlyTimer {
    /// Advance at `now`; returns whole seconds spent continuously in the
    /// state, `0` when not in it.
    pub(crate) fn observe(
        &mut self,
        now: std::time::Instant,
        ring_connections: u64,
        transient_gateway_connections: u64,
    ) -> u64 {
        if ring_connections == 0 && transient_gateway_connections > 0 {
            now.duration_since(*self.since.get_or_insert(now)).as_secs()
        } else {
            self.since = None;
            0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn counters_increment() {
        let before = totals();
        record_hole_punch_deadline();
        record_connect_rejected();
        let after = totals();
        assert!(after.hole_punch_deadline > before.hole_punch_deadline);
        assert!(after.connect_rejected > before.connect_rejected);
    }

    #[test]
    fn fill_maps_each_field_to_its_own_snapshot_field() {
        use arbitrary::{Arbitrary, Unstructured};
        let mut u = Unstructured::new(&[0u8; 4096]);
        let mut snap = crate::router::RouterSnapshotInfo::arbitrary(&mut u).unwrap();
        JoinFailureTotals {
            hole_punch_deadline: 3,
            connect_rejected: 5,
        }
        .fill_router_snapshot(&mut snap);
        assert_eq!(snap.join_failure_hole_punch_deadline_total, Some(3));
        assert_eq!(snap.join_failure_connect_rejected_total, Some(5));
    }

    #[test]
    fn timer_counts_continuous_time_and_resets() {
        let t0 = Instant::now();
        let mut t = GatewayTransientOnlyTimer::default();
        assert_eq!(t.observe(t0, 0, 2), 0);
        assert_eq!(t.observe(t0 + Duration::from_secs(90), 0, 3), 90);
        // Leaving the state (a ring connection appears) resets it.
        assert_eq!(t.observe(t0 + Duration::from_secs(100), 1, 3), 0);
        assert_eq!(t.observe(t0 + Duration::from_secs(110), 0, 3), 0);
        assert_eq!(t.observe(t0 + Duration::from_secs(140), 0, 0), 0);
        assert_eq!(t.observe(t0 + Duration::from_secs(150), 0, 1), 0);
        assert_eq!(t.observe(t0 + Duration::from_secs(160), 0, 1), 10);
    }

    /// Source pins: every recording site must stay wired.
    #[test]
    fn hole_punch_site_records() {
        let hp = include_str!("../transport/connection_handler.rs");
        let marker = "Outbound handshake failed: max connection attempts reached";
        let at = hp.find(marker).expect("hole-punch deadline site moved");
        let tail = &hp[at..at + 600];
        assert!(
            tail.contains("crate::node::join_failure::record_hole_punch_deadline()"),
            "hole-punch deadline no longer counted"
        );
    }

    #[test]
    fn connect_rejected_site_records() {
        let cr = include_str!("../operations/connect/op_ctx_task.rs");
        let marker = "connect driver: explicit rejection from relay";
        let at = cr.find(marker).expect("CONNECT rejected site moved");
        let tail = &cr[at..at + 400];
        assert!(
            tail.contains("crate::node::join_failure::record_connect_rejected()"),
            "CONNECT rejection no longer counted"
        );
    }

    #[test]
    fn totals_exported_on_router_snapshot() {
        let ring = include_str!("../ring.rs");
        assert!(
            ring.contains(
                "crate::node::join_failure::totals().fill_router_snapshot(&mut snapshot)"
            ),
            "join-failure totals not exported on router_snapshot"
        );
    }
}
