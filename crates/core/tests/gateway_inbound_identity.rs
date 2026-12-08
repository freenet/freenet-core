#![cfg(feature = "test-network")]
//! Regression test: gateways must register inbound peers under their real identities
//! rather than collapsing multiple connections under a placeholder.
//!
//! This targets the bug where `HandshakeEvent::InboundEstablished` arrived with `peer=None`
//! and the bridge synthesized a PeerId with its own pubkey, never re-keying to the remote.
//! The result: gateways had zero routable neighbors even though peers connected successfully.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use freenet_test_network::{Backend, FreenetBinary, TestNetwork};

/// Gateways should expose every joined remote peer under its real peer ID
/// (and never under the gateway's own ID) in raw node diagnostics.
// Real spawned node processes talk over real sockets, so this test must use a
// real-time Tokio runtime (not `start_paused = true`, which immediately advances
// connectivity and RPC timeouts while waiting on child-process I/O).
#[test_log::test(tokio::test(flavor = "multi_thread", worker_threads = 2))]
async fn gateway_records_real_peer_ids_on_inbound() -> anyhow::Result<()> {
    // Small, fast loopback network: 1 gateway + 2 peers.
    // 60s connectivity_timeout gives debug-build CI runner startup headroom.
    let network = TestNetwork::builder()
        .backend(Backend::Local)
        .gateways(1)
        .peers(2)
        .require_connectivity(0.5) // Allow startup even if the bug is present; assertions below enforce correctness.
        .connectivity_timeout(Duration::from_secs(60))
        .preserve_temp_dirs_on_failure(true)
        .binary(FreenetBinary::Path(PathBuf::from(env!(
            "CARGO_BIN_EXE_freenet"
        ))))
        .extra_args_all(["--disable-auto-update", "--ws-api-address", "127.0.0.1"])
        .build()
        .await?;

    // Query raw `collect_diagnostics()` rather than `ring_snapshot()`, because
    // `ring_snapshot()` strips `conn == self.peer_id` before returning (which
    // would make the self-ID assertion vacuous). Poll up to 15s so staggered
    // peers finish binding their WebSocket listeners and connecting without
    // paying a blind fixed sleep.
    let deadline = Instant::now() + Duration::from_secs(15);

    loop {
        let diagnostics = network.collect_diagnostics().await?;
        assert_eq!(
            diagnostics.peers.len(),
            3,
            "expected 1 gateway and 2 peers in diagnostics"
        );

        let gateways: Vec<_> = diagnostics.peers.iter().filter(|p| p.is_gateway).collect();
        assert_eq!(
            gateways.len(),
            1,
            "expected exactly one gateway in diagnostics"
        );
        let gateway = gateways[0];

        // Fail immediately if the gateway itself responded and reported its own
        // peer ID as a neighbor, even while another peer is still booting.
        if gateway.error.is_none()
            && gateway
                .connected_peer_ids
                .iter()
                .any(|peer_id| peer_id == &gateway.peer_id)
        {
            network.dump_logs(None);
            anyhow::bail!(
                "gateway connections must reference remote peers, not itself (gateway={}, conns={:?})",
                gateway.peer_id,
                gateway.connected_peer_ids
            );
        }

        let peer_errors: Vec<(&str, &str)> = diagnostics
            .peers
            .iter()
            .filter_map(|p| p.error.as_deref().map(|err| (p.peer_id.as_str(), err)))
            .collect();

        if peer_errors.is_empty() {
            let expected_peers: BTreeSet<String> = diagnostics
                .peers
                .iter()
                .filter(|p| !p.is_gateway)
                .map(|p| p.peer_id.clone())
                .collect();
            assert_eq!(
                expected_peers.len(),
                2,
                "expected two distinct non-gateway peer IDs"
            );

            let observed: BTreeSet<String> = gateway.connected_peer_ids.iter().cloned().collect();
            if observed == expected_peers {
                return Ok(());
            }

            if Instant::now() >= deadline {
                network.dump_logs(None);
                anyhow::bail!(
                    "gateway did not record exact remote peer IDs within 15s: expected {:?}, got {:?}",
                    expected_peers,
                    gateway.connected_peer_ids
                );
            }
        } else if Instant::now() >= deadline {
            network.dump_logs(None);
            anyhow::bail!(
                "diagnostics queries still failing after 15s: {:?}",
                peer_errors
            );
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}
