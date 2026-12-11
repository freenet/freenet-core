//! CONNECT-rejection counters for this node's own CONNECT attempts, exported
//! on `router_snapshot` (#6813). Counts only: no address, peer id or key is
//! recorded. Each counter is incremented at the receive site that makes the
//! decision, never derived from other collections.
//!
//! Counts are per attempt, since process start (they reset on restart), and
//! include maintenance CONNECTs made while the node is healthy, not only
//! joins. Other join-failure reasons are already reported elsewhere:
//! - outbound hole-punch failures (deadline, send error): `transport_snapshot`
//!   `nat_fail_*`, classified by `classify_nat_failure`;
//! - native setup timed out as joiner: `native_setup_outcome` (`timed_out`);
//! - accepted but never promoted: `bootstrap_transient_expired`.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

static CONNECT_REJECTED: AtomicU64 = AtomicU64::new(0);
static CONNECT_REJECTED_ISOLATED: AtomicU64 = AtomicU64::new(0);

/// This node, as joiner, received an explicit `ConnectMsg::Rejected`
/// (`operations/connect/op_ctx_task.rs`). The message carries only the
/// desired location, not the relay's reject reason, so this is one bucket.
/// `isolated` is whether the node had zero ring connections at that moment.
pub(crate) fn record_connect_rejected(isolated: bool) {
    CONNECT_REJECTED.fetch_add(1, Relaxed);
    if isolated {
        CONNECT_REJECTED_ISOLATED.fetch_add(1, Relaxed);
    }
}

/// Totals since the process started.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct JoinFailureTotals {
    pub connect_rejected: u64,
    pub connect_rejected_isolated: u64,
}

pub(crate) fn totals() -> JoinFailureTotals {
    JoinFailureTotals {
        connect_rejected: CONNECT_REJECTED.load(Relaxed),
        connect_rejected_isolated: CONNECT_REJECTED_ISOLATED.load(Relaxed),
    }
}

impl JoinFailureTotals {
    /// Write these totals into the router snapshot's fields.
    pub(crate) fn fill_router_snapshot(&self, snapshot: &mut crate::router::RouterSnapshotInfo) {
        snapshot.connect_rejected_received_total = Some(self.connect_rejected);
        snapshot.connect_rejected_while_isolated_total = Some(self.connect_rejected_isolated);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Source with `//` comment lines removed, so a commented-out call fails.
    fn code(src: &str) -> String {
        src.lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn after<'a>(src: &'a str, marker: &str, len: usize) -> &'a str {
        let at = src.find(marker).expect("marker moved");
        &src[at..(at + len).min(src.len())]
    }

    #[test]
    fn record_counts_total_and_isolated_separately() {
        let before = totals();
        record_connect_rejected(false);
        let mid = totals();
        assert_eq!(mid.connect_rejected, before.connect_rejected + 1);
        assert_eq!(
            mid.connect_rejected_isolated,
            before.connect_rejected_isolated
        );
        record_connect_rejected(true);
        let after = totals();
        assert_eq!(after.connect_rejected, mid.connect_rejected + 1);
        assert_eq!(
            after.connect_rejected_isolated,
            mid.connect_rejected_isolated + 1
        );
    }

    #[test]
    fn fill_maps_each_field_to_its_own_snapshot_field() {
        use arbitrary::{Arbitrary, Unstructured};
        let mut u = Unstructured::new(&[0u8; 4096]);
        let mut snap = crate::router::RouterSnapshotInfo::arbitrary(&mut u).unwrap();
        JoinFailureTotals {
            connect_rejected: 5,
            connect_rejected_isolated: 2,
        }
        .fill_router_snapshot(&mut snap);
        assert_eq!(snap.connect_rejected_received_total, Some(5));
        assert_eq!(snap.connect_rejected_while_isolated_total, Some(2));
    }

    /// The `Rejected` arm records, and passes the isolation decision made
    /// from the ring's connection count at that site.
    #[test]
    fn connect_rejected_site_records_with_isolation_decision() {
        let src = code(include_str!("../operations/connect/op_ctx_task.rs"));
        let tail = after(&src, "connect driver: explicit rejection from relay", 600);
        let squashed: String = tail.split_whitespace().collect();
        assert!(
            squashed.contains(
                "crate::node::join_failure::record_connect_rejected(op_manager.ring.connection_manager.connection_count()==0,);"
            ),
            "CONNECT rejection no longer counted with the isolation decision"
        );
    }

    #[test]
    fn totals_exported_on_router_snapshot() {
        let ring = code(include_str!("../ring.rs"));
        assert!(
            ring.contains(
                "crate::node::join_failure::totals().fill_router_snapshot(&mut snapshot);"
            ),
            "join-failure totals not exported on router_snapshot"
        );
    }

    /// The gateway-transient gauge is fed by `transient_gateway_count()`, not
    /// by the all-transients count.
    #[test]
    fn gateway_gauge_uses_gateway_count() {
        let ring = code(include_str!("../ring.rs"));
        let squashed: String = ring.split_whitespace().collect();
        assert!(
            squashed.contains(
                "snapshot.transient_gateway_connections=Some(cm.transient_gateway_count()asu64);"
            ),
            "transient_gateway_connections no longer fed by transient_gateway_count()"
        );
    }
}
