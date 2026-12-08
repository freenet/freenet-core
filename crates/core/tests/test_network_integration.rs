#![cfg(feature = "test-network")]
//! Integration test demonstrating freenet-test-network usage
//!
//! This shows how much simpler tests become with the test-network crate

use std::path::PathBuf;
use std::time::Duration;

use freenet_stdlib::client_api::WebApi;
use freenet_test_network::{Backend, FreenetBinary, TestNetwork};
use serial_test::serial;
use testresult::TestResult;
use tokio_tungstenite::connect_async;
use tracing::info;

// Helper to get or create a loopback network.
// 60s connectivity_timeout gives debug-build CI runner startup headroom.
async fn get_network() -> TestNetwork {
    TestNetwork::builder()
        .backend(Backend::Local)
        .gateways(1)
        .peers(2)
        .connectivity_timeout(Duration::from_secs(60))
        .preserve_temp_dirs_on_failure(true)
        .binary(FreenetBinary::Path(PathBuf::from(env!(
            "CARGO_BIN_EXE_freenet"
        ))))
        .extra_args_all(["--disable-auto-update", "--ws-api-address", "127.0.0.1"])
        .build()
        .await
        .expect("Failed to start test network")
}

#[test_log::test(tokio::test)]
#[serial]
async fn test_network_connectivity() -> TestResult {
    let network = get_network().await;

    // Just verify we can connect to all peers
    let gw_url = format!("{}?encodingProtocol=native", network.gateway(0).ws_url());
    let (stream, _) = connect_async(&gw_url).await?;
    let _gw_client = WebApi::start(stream);

    let peer_url = format!("{}?encodingProtocol=native", network.peer(0).ws_url());
    let (stream, _) = connect_async(&peer_url).await?;
    let _peer_client = WebApi::start(stream);

    info!("Successfully connected to gateway and peer");
    Ok(())
}

#[test_log::test(tokio::test)]
#[serial]
async fn test_multiple_connections() -> TestResult {
    let network = get_network().await;

    // Each test gets its own connections - no conflicts
    let url1 = format!("{}?encodingProtocol=native", network.gateway(0).ws_url());
    let (stream1, _) = connect_async(&url1).await?;
    let _client1 = WebApi::start(stream1);

    let url2 = format!("{}?encodingProtocol=native", network.peer(0).ws_url());
    let (stream2, _) = connect_async(&url2).await?;
    let _client2 = WebApi::start(stream2);

    let url3 = format!("{}?encodingProtocol=native", network.peer(1).ws_url());
    let (stream3, _) = connect_async(&url3).await?;
    let _client3 = WebApi::start(stream3);

    info!("Multiple WebSocket connections work");
    Ok(())
}

/// Verify that every node in a loopback TestNetwork reports a valid ring
/// location via `NodeDiagnostics` after startup.
///
/// Note: `freenet-test-network` passes `--public-network-address` to local
/// peers, so this loopback check validates the diagnostics reporting path;
/// `ObservedAddress` discovery for peers without a preconfigured public
/// address is covered by NAT tests.
#[test_log::test(tokio::test)]
#[serial]
async fn test_all_peers_have_ring_locations() -> TestResult {
    use std::time::Instant;
    use tokio::time::sleep;

    let network = get_network().await;
    let deadline = Instant::now() + Duration::from_secs(15);

    loop {
        let diagnostics = network.collect_diagnostics().await?;
        assert_eq!(
            diagnostics.peers.len(),
            3,
            "expected 1 gateway and 2 peers in diagnostics"
        );

        let peer_errors: Vec<(&str, &str)> = diagnostics
            .peers
            .iter()
            .filter_map(|p| p.error.as_deref().map(|err| (p.peer_id.as_str(), err)))
            .collect();

        if peer_errors.is_empty() {
            let missing_locations: Vec<_> = diagnostics
                .peers
                .iter()
                .filter(|peer| {
                    !peer
                        .location
                        .as_deref()
                        .and_then(|s| s.parse::<f64>().ok())
                        .is_some_and(|loc| (0.0..=1.0).contains(&loc))
                })
                .map(|peer| (peer.peer_id.clone(), peer.location.clone()))
                .collect();

            if missing_locations.is_empty() {
                info!("All {} peers have ring locations", diagnostics.peers.len());
                return Ok(());
            }

            if Instant::now() >= deadline {
                network.dump_logs(None);
                panic!(
                    "Peers missing valid ring locations after 15s: {:?}",
                    missing_locations
                );
            }
        } else if Instant::now() >= deadline {
            network.dump_logs(None);
            panic!(
                "Diagnostics queries still failing after 15s: {:?}",
                peer_errors
            );
        }

        sleep(Duration::from_millis(250)).await;
    }
}
