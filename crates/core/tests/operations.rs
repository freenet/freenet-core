use anyhow::{Context as _, bail, ensure};
use freenet::test_utils::{
    self, TestContext, load_contract, load_delegate, make_get, make_get_with_blocking, make_put,
    make_put_with_blocking, make_subscribe, make_update, verify_contract_exists,
};
use freenet_macros::freenet_test;
use freenet_stdlib::{
    client_api::{ClientRequest, ContractResponse, HostResponse, QueryResponse, WebApi},
    prelude::*,
};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::LazyLock;
use std::time::Duration;
use tokio::time::timeout;
use tokio_tungstenite::connect_async;

/// Per-test 32-byte XChaCha20-Poly1305 key used when issuing
/// `RegisterDelegate` calls in this integration test suite. The value
/// is arbitrary — these tests exercise the wire protocol and the
/// server-side encrypt/decrypt round-trip, not key management. Hardcoded
/// so it is reproducible across runs without pulling in `rand` here.
const TEST_DELEGATE_CIPHER: [u8; 32] = [
    0xa1, 0x9c, 0x42, 0x7e, 0x55, 0x3d, 0xe1, 0x08, 0xb4, 0xc7, 0x77, 0x21, 0x1f, 0x09, 0xd5, 0x6a,
    0x4e, 0x83, 0xee, 0x12, 0x6d, 0xaa, 0x90, 0x35, 0x88, 0x14, 0xc2, 0xfb, 0x29, 0x47, 0x6c, 0xb0,
];
/// Per-test 24-byte nonce field. Servers running freenet-core 0.2.60 or
/// later ignore it completely: per-write random nonces landed in #4143, and
/// #4146 made `register_delegate` discard the client-supplied cipher/nonce,
/// so the value never reaches any encrypt or decrypt path. Any constant
/// value works.
const TEST_DELEGATE_NONCE: [u8; 24] = [0u8; 24];

async fn get_contract(
    client: &mut WebApi,
    key: ContractKey,
    temp_dir: impl AsRef<Path>,
) -> anyhow::Result<(ContractContainer, WrappedState)> {
    const MAX_ATTEMPTS: usize = 3;
    const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(60);
    const MAX_RESPONSES_PER_ATTEMPT: usize = 20;

    for attempt in 1..=MAX_ATTEMPTS {
        tracing::info!("GET contract attempt {attempt}/{MAX_ATTEMPTS}");
        make_get(client, key, true, false).await?;

        // Limit iterations to avoid infinite loop on unexpected responses
        for _ in 0..MAX_RESPONSES_PER_ATTEMPT {
            let resp = tokio::time::timeout(ATTEMPT_TIMEOUT, client.recv()).await;
            match resp {
                Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                    key,
                    contract: Some(contract),
                    state,
                }))) => {
                    verify_contract_exists(temp_dir.as_ref(), key).await?;
                    tracing::info!("GET contract succeeded on attempt {attempt}");
                    return Ok((contract, state));
                }
                Ok(Ok(other)) => {
                    tracing::warn!("unexpected response while waiting for get: {:?}", other);
                    // Continue to next iteration to drain pending messages
                }
                Ok(Err(e)) => {
                    tracing::warn!("GET attempt {attempt} error receiving response: {}", e);
                    break; // Break inner loop to retry
                }
                Err(_) => {
                    tracing::warn!("GET attempt {attempt} timed out waiting for response");
                    break; // Break inner loop to retry
                }
            }
        }

        if attempt == MAX_ATTEMPTS {
            bail!("GET contract failed after {MAX_ATTEMPTS} attempts");
        }

        // Drain any stray responses/errors before retrying to keep the client state clean
        loop {
            match tokio::time::timeout(Duration::from_millis(200), client.recv()).await {
                Ok(Ok(resp)) => {
                    tracing::warn!("Discarding stray response prior to GET retry: {:?}", resp);
                }
                Ok(Err(err)) => {
                    tracing::warn!("Discarding stray error prior to GET retry: {}", err);
                }
                Err(_) => break,
            }
        }

        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    unreachable!("get_contract loop should always return or bail");
}

async fn send_put_with_retry(
    client: &mut WebApi,
    state: WrappedState,
    contract: ContractContainer,
    description: &str,
    expected_key: Option<ContractKey>,
) -> anyhow::Result<()> {
    const MAX_ATTEMPTS: usize = 3;
    const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(60);
    for attempt in 1..=MAX_ATTEMPTS {
        tracing::info!("Sending {} (attempt {attempt}/{MAX_ATTEMPTS})", description);

        make_put(client, state.clone(), contract.clone(), false).await?;

        match tokio::time::timeout(ATTEMPT_TIMEOUT, client.recv()).await {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
                if let Some(expected) = expected_key {
                    ensure!(
                        key == expected,
                        "{} returned unexpected contract key (expected {}, got {})",
                        description,
                        expected,
                        key
                    );
                }
                tracing::info!("{description} succeeded on attempt {attempt}");
                return Ok(());
            }
            Ok(Ok(other)) => {
                tracing::warn!(
                    "{} attempt {attempt} returned unexpected response: {:?}",
                    description,
                    other
                );
            }
            Ok(Err(e)) => {
                tracing::warn!(
                    "{} attempt {attempt} failed while receiving response: {}",
                    description,
                    e
                );
            }
            Err(_) => {
                tracing::warn!(
                    "{} attempt {attempt} timed out waiting for response",
                    description
                );
            }
        }

        if attempt == MAX_ATTEMPTS {
            bail!("{description} failed after {MAX_ATTEMPTS} attempts");
        }

        // Drain any stray responses/errors before retrying to keep the client state clean.
        loop {
            match tokio::time::timeout(Duration::from_millis(200), client.recv()).await {
                Ok(Ok(resp)) => {
                    tracing::warn!(
                        "Discarding stray response prior to retrying {}: {:?}",
                        description,
                        resp
                    );
                }
                Ok(Err(err)) => {
                    tracing::warn!(
                        "Discarding stray error prior to retrying {}: {}",
                        description,
                        err
                    );
                }
                Err(_) => break,
            }
        }

        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    unreachable!("send_put_with_retry loop should always return or bail");
}

/// Test PUT operation across two peers (gateway and peer)
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4,
    aggregate_events = "always"
)]
async fn test_put_contract(ctx: &mut TestContext) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let peer_a = ctx.node("peer-a")?;
    let gateway = ctx.node("gateway")?;
    let ws_api_port_peer_a = peer_a.ws_port;
    let ws_api_port_peer_b = gateway.ws_port;

    tracing::info!("Node A (peer-a) ws_port: {}", ws_api_port_peer_a);
    tracing::info!("Node B (gateway) ws_port: {}", ws_api_port_peer_b);

    // Connect to node A's websocket API
    let uri = peer_a.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api_a = WebApi::start(stream);

    make_put(
        &mut client_api_a,
        wrapped_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    // Wait for put response (increased timeout for CI environments)
    tracing::info!("Waiting for PUT response...");
    let resp = tokio::time::timeout(Duration::from_secs(120), client_api_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            tracing::info!("PUT successful for contract: {}", key);
            assert_eq!(key, contract_key);
        }
        Ok(Ok(other)) => {
            tracing::warn!("unexpected response while waiting for put: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Error receiving put response: {}", e);
        }
        Err(_) => {
            bail!("Timeout waiting for put response after 120 seconds");
        }
    }

    {
        // Wait for get response from node A
        tracing::info!("getting contract from A");
        let (response_contract, response_state) =
            get_contract(&mut client_api_a, contract_key, &gateway.temp_dir_path).await?;
        let response_key = response_contract.key();

        // Verify the responses
        assert_eq!(response_key, contract_key);
        assert_eq!(response_contract, contract);
        assert_eq!(response_state, wrapped_state);
    }

    {
        // Connect to node B's websocket API
        let uri = gateway.ws_url();
        let (stream, _) = connect_async(&uri).await?;
        let mut client_api_b = WebApi::start(stream);

        // Wait for get response from node B
        let (response_contract, response_state) =
            get_contract(&mut client_api_b, contract_key, &gateway.temp_dir_path).await?;
        let response_key = response_contract.key();

        // Verify the responses
        assert_eq!(response_key, contract_key);
        assert_eq!(response_contract, contract);
        assert_eq!(response_state, wrapped_state);

        // Properly close the client
        client_api_b
            .send(ClientRequest::Disconnect { cause: None })
            .await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Close the first client as well
    client_api_a
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    Ok(())
}

#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_update_contract(ctx: &mut TestContext) -> TestResult {
    // Load test contract
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state with empty todo list
    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let peer_a = ctx.node("peer-a")?;
    let gateway = ctx.node("gateway")?;

    // Log data directories for debugging
    tracing::info!("Node A (peer-a) data dir: {:?}", peer_a.temp_dir_path);
    tracing::info!("Node B (gw) data dir: {:?}", gateway.temp_dir_path);

    // Connect to node A websocket API
    let uri = peer_a.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api_a = WebApi::start(stream);

    // Put contract with initial state
    make_put(
        &mut client_api_a,
        wrapped_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    // Wait for put response (increased timeout for CI environments)
    tracing::info!("Waiting for PUT response...");
    let resp = tokio::time::timeout(Duration::from_secs(120), client_api_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            tracing::info!("PUT successful for contract: {}", key);
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
        }
        Ok(Ok(other)) => {
            tracing::warn!("unexpected response while waiting for put: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Error receiving put response: {}", e);
        }
        Err(_) => {
            bail!("Timeout waiting for put response after 120 seconds");
        }
    }

    // Create a new to-do list by deserializing the current state, adding a task, and serializing it back
    let mut todo_list: test_utils::TodoList = serde_json::from_slice(wrapped_state.as_ref())
        .unwrap_or_else(|_| test_utils::TodoList {
            tasks: Vec::new(),
            version: 0,
        });

    // Add a task directly to the list
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "Implement contract".to_string(),
        description: "Create a smart contract for the todo list".to_string(),
        completed: false,
        priority: 3,
    });

    // Serialize the updated list back to bytes
    let updated_bytes = serde_json::to_vec(&todo_list).unwrap();
    let updated_state = WrappedState::from(updated_bytes);

    let expected_version_after_update = todo_list.version + 1;

    make_update(&mut client_api_a, contract_key, updated_state.clone()).await?;

    // Wait for update response
    let resp = tokio::time::timeout(Duration::from_secs(30), client_api_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key,
            summary: _,
        }))) => {
            assert_eq!(
                key, contract_key,
                "Contract key mismatch in UPDATE response"
            );
        }
        Ok(Ok(other)) => {
            bail!("unexpected response while waiting for update: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Client A: Error receiving update response: {}", e);
        }
        Err(_) => {
            bail!("Client A: Timeout waiting for update response");
        }
    }

    // Verify the updated state with GET
    // The UPDATE response indicates the operation was accepted, but state persistence/propagation
    // may have a small delay. Poll until the expected version is observed.
    {
        const MAX_VERSION_POLL_ATTEMPTS: usize = 30;
        const VERSION_POLL_INTERVAL: Duration = Duration::from_secs(2);

        let expected_todo_list: test_utils::TodoList =
            serde_json::from_slice(updated_state.as_ref())
                .expect("Failed to deserialize expected state");

        let mut response_todo_list: Option<test_utils::TodoList> = None;

        for attempt in 1..=MAX_VERSION_POLL_ATTEMPTS {
            let (response_contract, response_state) =
                get_contract(&mut client_api_a, contract_key, &gateway.temp_dir_path).await?;

            assert_eq!(
                response_contract.key(),
                contract_key,
                "Contract key mismatch in GET response"
            );
            assert_eq!(
                response_contract, contract,
                "Contract content mismatch in GET response"
            );

            let todo_list: test_utils::TodoList = serde_json::from_slice(response_state.as_ref())
                .expect("Failed to deserialize response state");

            tracing::info!(
                "Version poll attempt {attempt}/{MAX_VERSION_POLL_ATTEMPTS}: got version {}, expected {}",
                todo_list.version,
                expected_version_after_update
            );

            if todo_list.version == expected_version_after_update {
                response_todo_list = Some(todo_list);
                break;
            }

            if attempt < MAX_VERSION_POLL_ATTEMPTS {
                tokio::time::sleep(VERSION_POLL_INTERVAL).await;
            }
        }

        let response_todo_list = response_todo_list.ok_or_else(|| {
            anyhow::anyhow!(
                "Version mismatch after {} attempts: expected {}, never observed",
                MAX_VERSION_POLL_ATTEMPTS,
                expected_version_after_update
            )
        })?;

        assert_eq!(
            response_todo_list.tasks.len(),
            expected_todo_list.tasks.len(),
            "Number of tasks should match"
        );

        // Verify that the task exists and has the correct values
        assert_eq!(response_todo_list.tasks.len(), 1, "Should have one task");
        assert_eq!(response_todo_list.tasks[0].id, 1, "Task ID should be 1");
        assert_eq!(
            response_todo_list.tasks[0].title, "Implement contract",
            "Task title should match"
        );

        tracing::info!(
            "Successfully verified updated state for contract {}",
            contract_key
        );

        // Print states for debugging
        tracing::debug!(
            "Response state: {:?}, Expected state: {:?}",
            response_todo_list,
            expected_todo_list
        );
    }

    Ok(())
}

/// Test that a second PUT to an already cached contract persists the merged state.
/// This is a regression test for issue #1995.
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_put_merge_persists_state(ctx: &mut TestContext) -> TestResult {
    // Load test contract
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state with empty todo list
    let initial_state = test_utils::create_empty_todo_list();
    let initial_wrapped_state = WrappedState::from(initial_state);

    let peer_a = ctx.node("peer-a")?;
    let gateway = ctx.node("gateway")?;

    tracing::info!("Node A data dir: {:?}", peer_a.temp_dir_path);
    tracing::info!("Node B (gw) data dir: {:?}", gateway.temp_dir_path);

    // Connect to node A's websocket API
    let uri = peer_a.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api_a = WebApi::start(stream);

    send_put_with_retry(
        &mut client_api_a,
        initial_wrapped_state.clone(),
        contract.clone(),
        "first PUT (initial hosting)",
        Some(contract_key),
    )
    .await?;

    // Wait a bit to ensure state is fully cached
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Create updated state with more data (simulating a state merge)
    let mut updated_todo_list: test_utils::TodoList =
        serde_json::from_slice(initial_wrapped_state.as_ref()).unwrap();

    // Add multiple tasks to make the state larger
    for i in 1..=5 {
        updated_todo_list.tasks.push(test_utils::Task {
            id: i,
            title: format!("Task {}", i),
            description: format!("Description for task {}", i),
            completed: false,
            priority: i as u8,
        });
    }

    let updated_bytes = serde_json::to_vec(&updated_todo_list).unwrap();
    let updated_wrapped_state = WrappedState::from(updated_bytes);

    tracing::info!(
        "Initial state size: {} bytes, Updated state size: {} bytes",
        initial_wrapped_state.as_ref().len(),
        updated_wrapped_state.as_ref().len()
    );

    send_put_with_retry(
        &mut client_api_a,
        updated_wrapped_state.clone(),
        contract.clone(),
        "second PUT (merge)",
        Some(contract_key),
    )
    .await?;

    // Wait a bit to ensure the merge and persistence completes
    tokio::time::sleep(Duration::from_secs(2)).await;

    // The key test: GET from gateway to verify it persisted the merged state
    // This is the bug from issue #1995 - gateway receives PUT for already-cached
    // contract, merges state, but doesn't persist it
    let uri = gateway.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api_gateway = WebApi::start(stream);

    tracing::info!("Getting contract from gateway to verify merged state was persisted...");
    let (response_contract_gw, response_state_gw) = get_contract(
        &mut client_api_gateway,
        contract_key,
        &gateway.temp_dir_path,
    )
    .await?;

    assert_eq!(response_contract_gw.key(), contract_key);

    let response_todo_list_gw: test_utils::TodoList =
        serde_json::from_slice(response_state_gw.as_ref())
            .expect("Failed to deserialize state from gateway");

    tracing::info!(
        "Gateway returned state with {} tasks, size {} bytes",
        response_todo_list_gw.tasks.len(),
        response_state_gw.as_ref().len()
    );

    // This is the key assertion for issue #1995:
    // Gateway received a PUT for an already-cached contract, merged the states,
    // and should have PERSISTED the merged state (not just computed it)
    assert_eq!(
        response_todo_list_gw.tasks.len(),
        5,
        "Gateway should return merged state with 5 tasks (issue #1995: merged state must be persisted)"
    );

    // Verify the state size matches as additional confirmation
    assert_eq!(
        response_state_gw.as_ref().len(),
        updated_wrapped_state.as_ref().len(),
        "Gateway state size should match the updated state"
    );

    tracing::info!(
        "✓ Test passed: Gateway correctly persisted merged state after second PUT (issue #1995 fixed)"
    );

    // Cleanup
    client_api_a
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    client_api_gateway
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    Ok(())
}

// This test validates the REMOTE subscription path (local subscribe → remote update):
//
// Architecture being tested:
// - Client on Node A subscribes to a contract
// - Contract is updated on Node B (or gateway)
// - UPDATE propagates through the network to Node A
// - Node A's upsert_contract_state() is called with the new state
// - This triggers send_update_notification() which delivers to the local subscriber
//
// Combined with test_get_with_subscribe_flag (which tests local subscribe → local update),
// this provides full coverage of the executor notification delivery paths.
//
// NOTE: This test was previously disabled due to race conditions in subscription propagation.
// Re-enabled to verify if the flakiness (issue #1798, #2494) has been resolved.
// The test expects multiple clients across different nodes to receive subscription updates.
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "node-a", "node-b"],
    timeout_secs = 600,
    startup_wait_secs = 40,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_multiple_clients_subscription(ctx: &mut TestContext) -> TestResult {
    // Load test contract
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state with empty todo list
    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    // Get node information from context
    let node_a = ctx.node("node-a")?;
    let node_b = ctx.node("node-b")?;
    let gateway = ctx.node("gateway")?;

    // Log data directories for debugging
    tracing::info!("Node A data dir: {:?}", node_a.temp_dir_path);
    tracing::info!("Gateway data dir: {:?}", gateway.temp_dir_path);
    tracing::info!("Node B data dir: {:?}", node_b.temp_dir_path);

    // Connect first client to node A's websocket API
    tracing::info!("Starting WebSocket connections after 40s startup wait");
    let start_time = std::time::Instant::now();
    let uri_a = node_a.ws_url();
    let (stream1, _) = connect_async(&uri_a).await?;
    let mut client_api1_node_a = WebApi::start(stream1);

    // Connect second client to node A's websocket API
    let (stream2, _) = connect_async(&uri_a).await?;
    let mut client_api2_node_a = WebApi::start(stream2);

    // Connect third client to node B's websocket API (different node)
    let uri_b = node_b.ws_url();
    let (stream3, _) = connect_async(&uri_b).await?;
    let mut client_api_node_b = WebApi::start(stream3);

    // First client puts contract with initial state (without subscribing).
    // Retry up to 3 times — under CI resource pressure, peer connections can
    // drop during the first PUT attempt before the mesh is fully stable.
    const PUT_MAX_ATTEMPTS: usize = 3;
    let mut put_last_err: Option<anyhow::Error> = None;
    for put_attempt in 1..=PUT_MAX_ATTEMPTS {
        tracing::info!(
            "Client 1: Starting PUT attempt {}/{} (elapsed: {:?})",
            put_attempt,
            PUT_MAX_ATTEMPTS,
            start_time.elapsed()
        );
        if let Err(e) = make_put(
            &mut client_api1_node_a,
            wrapped_state.clone(),
            contract.clone(),
            false, // subscribe=false - no automatic subscription
        )
        .await
        {
            put_last_err = Some(e);
            tracing::warn!(
                "Client 1: PUT send failed on attempt {}, retrying...",
                put_attempt
            );
            tokio::time::sleep(Duration::from_secs(2)).await;
            continue;
        }

        // Wait for put response, draining stale messages
        let mut put_succeeded = false;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                put_last_err = Some(anyhow::anyhow!("Timeout waiting for put response"));
                break;
            }
            match tokio::time::timeout(remaining, client_api1_node_a.recv()).await {
                Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
                    assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
                    tracing::info!(
                        "Client 1: PUT completed successfully on attempt {} (elapsed: {:?})",
                        put_attempt,
                        start_time.elapsed()
                    );
                    put_succeeded = true;
                    break;
                }
                Ok(Ok(other)) => {
                    tracing::warn!("unexpected response while waiting for put: {:?}", other);
                }
                Ok(Err(e)) => {
                    put_last_err = Some(anyhow::anyhow!("Error receiving put response: {}", e));
                    break;
                }
                Err(_) => {
                    put_last_err = Some(anyhow::anyhow!("Timeout waiting for put response"));
                    break;
                }
            }
        }

        if put_succeeded {
            put_last_err = None;
            break;
        }

        tracing::warn!(
            "Client 1: PUT attempt {} failed: {}; retrying after delay...",
            put_attempt,
            put_last_err.as_ref().unwrap()
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    if let Some(e) = put_last_err {
        bail!("PUT failed after {} attempts: {}", PUT_MAX_ATTEMPTS, e);
    }

    // Explicitly subscribe client 1 to the contract using make_subscribe
    make_subscribe(&mut client_api1_node_a, contract_key).await?;

    // Wait for subscribe response
    loop {
        let resp = tokio::time::timeout(Duration::from_secs(30), client_api1_node_a.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed,
            }))) => {
                assert_eq!(
                    key, contract_key,
                    "Contract key mismatch in SUBSCRIBE response"
                );
                assert!(subscribed, "Failed to subscribe to contract");
                tracing::info!("Client 1: Successfully subscribed to contract {}", key);
                break;
            }
            Ok(Ok(other)) => {
                tracing::warn!(
                    "Client 1: unexpected response while waiting for subscribe: {:?}",
                    other
                );
            }
            Ok(Err(e)) => {
                bail!("Client 1: Error receiving subscribe response: {}", e);
            }
            Err(_) => {
                bail!("Client 1: Timeout waiting for subscribe response");
            }
        }
    }

    // Second client gets the contract (without subscribing)
    make_get(&mut client_api2_node_a, contract_key, true, false).await?;

    // Wait for get response on second client
    loop {
        let resp = tokio::time::timeout(Duration::from_secs(30), client_api2_node_a.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                key,
                contract: Some(_),
                state: _,
            }))) => {
                assert_eq!(key, contract_key, "Contract key mismatch in GET response");
                break;
            }
            Ok(Ok(other)) => {
                tracing::warn!("unexpected response while waiting for get: {:?}", other);
            }
            Ok(Err(e)) => {
                bail!("Error receiving get response: {}", e);
            }
            Err(_) => {
                bail!("Timeout waiting for get response");
            }
        }
    }

    // Explicitly subscribe client 2 to the contract using make_subscribe
    make_subscribe(&mut client_api2_node_a, contract_key).await?;

    // Wait for subscribe response
    loop {
        let resp = tokio::time::timeout(Duration::from_secs(30), client_api2_node_a.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed,
            }))) => {
                assert_eq!(
                    key, contract_key,
                    "Contract key mismatch in SUBSCRIBE response"
                );
                assert!(subscribed, "Failed to subscribe to contract");
                tracing::info!("Client 2: Successfully subscribed to contract {}", key);
                break;
            }
            Ok(Ok(other)) => {
                tracing::warn!(
                    "Client 2: unexpected response while waiting for subscribe: {:?}",
                    other
                );
            }
            Ok(Err(e)) => {
                bail!("Client 2: Error receiving subscribe response: {}", e);
            }
            Err(_) => {
                bail!("Client 2: Timeout waiting for subscribe response");
            }
        }
    }

    // Third client gets the contract from node C (without subscribing)
    // Add delay to allow contract to propagate from Node A to Node B/C
    tracing::info!("Waiting 5 seconds for contract to propagate across nodes...");
    tokio::time::sleep(Duration::from_secs(5)).await;

    tracing::info!(
        "Client 3: Sending GET request for contract {} to Node B",
        contract_key
    );
    let get_start = std::time::Instant::now();
    make_get(&mut client_api_node_b, contract_key, true, false).await?;

    // Wait for get response on third client
    // Note: Contract propagation from Node A to Node B can take 5-10s locally, longer in CI
    loop {
        let resp = tokio::time::timeout(Duration::from_secs(60), client_api_node_b.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                key,
                contract: Some(_),
                state: _,
            }))) => {
                let elapsed = get_start.elapsed();
                tracing::info!("Client 3: Received GET response after {:?}", elapsed);
                assert_eq!(
                    key, contract_key,
                    "Contract key mismatch in GET response for client 3"
                );
                break;
            }
            Ok(Ok(other)) => {
                tracing::warn!(
                    "Client 3: unexpected response while waiting for get: {:?}",
                    other
                );
            }
            Ok(Err(e)) => {
                bail!("Client 3: Error receiving get response: {}", e);
            }
            Err(_) => {
                let elapsed = get_start.elapsed();
                bail!(
                    "Client 3: Timeout waiting for get response after {:?}. Contract may not have propagated from Node A to Node B",
                    elapsed
                );
            }
        }
    }

    // Explicitly subscribe client 3 to the contract using make_subscribe
    make_subscribe(&mut client_api_node_b, contract_key).await?;

    // Wait for subscribe response
    loop {
        let resp = tokio::time::timeout(Duration::from_secs(60), client_api_node_b.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed,
            }))) => {
                assert_eq!(
                    key, contract_key,
                    "Contract key mismatch in SUBSCRIBE response for client 3"
                );
                assert!(subscribed, "Failed to subscribe to contract for client 3");
                tracing::info!("Client 3: Successfully subscribed to contract {}", key);
                break;
            }
            Ok(Ok(other)) => {
                tracing::warn!(
                    "Client 3: unexpected response while waiting for subscribe: {:?}",
                    other
                );
            }
            Ok(Err(e)) => {
                bail!("Client 3: Error receiving subscribe response: {}", e);
            }
            Err(_) => {
                bail!("Client 3: Timeout waiting for subscribe response");
            }
        }
    }

    tracing::info!("All clients subscribed, proceeding with UPDATE operation");

    // Create a new to-do list by deserializing the current state, adding a task, and serializing it back
    let mut todo_list: test_utils::TodoList = serde_json::from_slice(wrapped_state.as_ref())
        .unwrap_or_else(|_| test_utils::TodoList {
            tasks: Vec::new(),
            version: 0,
        });

    // Add a task directly to the list
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "Test multiple clients".to_string(),
        description: "Verify that update notifications are received by multiple clients"
            .to_string(),
        completed: false,
        priority: 5,
    });

    // Serialize the updated list back to bytes
    let updated_bytes = serde_json::to_vec(&todo_list).unwrap();
    let updated_state = WrappedState::from(updated_bytes);

    // First client updates the contract
    make_update(&mut client_api1_node_a, contract_key, updated_state.clone()).await?;

    // Wait for update response and notifications on all clients
    let mut client1_received_notification = false;
    let mut client2_received_notification = false;
    let mut client_node_b_received_notification = false;
    let mut received_update_response = false;

    // Expected task after update
    let expected_task = test_utils::Task {
        id: 1,
        title: "Test multiple clients".to_string(),
        description: "Verify that update notifications are received by multiple clients"
            .to_string(),
        completed: false,
        priority: 5,
    };

    let start_time = std::time::Instant::now();
    while start_time.elapsed() < Duration::from_secs(90)
        && (!received_update_response
            || !client1_received_notification
            || !client2_received_notification
            || !client_node_b_received_notification)
    {
        // Check for messages on client 1
        if !received_update_response || !client1_received_notification {
            let resp =
                tokio::time::timeout(Duration::from_secs(1), client_api1_node_a.recv()).await;
            match resp {
                Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
                    key,
                    summary: _,
                }))) => {
                    assert_eq!(
                        key, contract_key,
                        "Contract key mismatch in UPDATE response"
                    );
                    tracing::info!("Client 1: Received update response for contract {}", key);
                    received_update_response = true;
                }
                Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                    key,
                    update,
                }))) => {
                    assert_eq!(
                        key, contract_key,
                        "Contract key mismatch in UPDATE notification for client 1"
                    );

                    // Verify update content
                    match update {
                        UpdateData::State(state) => {
                            let received_todo_list: test_utils::TodoList =
                                serde_json::from_slice(state.as_ref())
                                    .expect("Failed to deserialize state from update notification");

                            assert_eq!(received_todo_list.tasks.len(), 1, "Should have one task");
                            assert_eq!(
                                received_todo_list.tasks[0].id, expected_task.id,
                                "Task ID should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].title, expected_task.title,
                                "Task title should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].description, expected_task.description,
                                "Task description should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].completed, expected_task.completed,
                                "Task completed status should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].priority, expected_task.priority,
                                "Task priority should match"
                            );

                            tracing::info!("Client 1: Successfully verified update content");
                        }
                        UpdateData::Delta(_)
                        | UpdateData::StateAndDelta { .. }
                        | UpdateData::RelatedState { .. }
                        | UpdateData::RelatedDelta { .. }
                        | UpdateData::RelatedStateAndDelta { .. }
                        // `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0;
                        // the wildcard handles future variants the same way as
                        // any other unexpected variant in this assertion.
                        | _ => {
                            tracing::warn!(
                                "Client 1: Received unexpected update type: {:?}",
                                update
                            );
                        }
                    }

                    tracing::info!(
                        "✅ Client 1: Successfully received update notification for contract {}",
                        key
                    );
                    client1_received_notification = true;
                }
                Ok(Ok(other)) => {
                    tracing::debug!("Client 1: Received unexpected response: {:?}", other);
                }
                Ok(Err(e)) => {
                    tracing::debug!("Client 1: Error receiving response: {}", e);
                }
                Err(_) => {
                    // Timeout is expected, just continue
                }
            }
        }

        // Check for notification on client 2
        if !client2_received_notification {
            let resp =
                tokio::time::timeout(Duration::from_secs(1), client_api2_node_a.recv()).await;
            match resp {
                Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                    key,
                    update,
                }))) => {
                    assert_eq!(
                        key, contract_key,
                        "Contract key mismatch in UPDATE notification for client 2"
                    );

                    // Verify update content
                    match update {
                        UpdateData::State(state) => {
                            let received_todo_list: test_utils::TodoList =
                                serde_json::from_slice(state.as_ref())
                                    .expect("Failed to deserialize state from update notification");

                            assert_eq!(received_todo_list.tasks.len(), 1, "Should have one task");
                            assert_eq!(
                                received_todo_list.tasks[0].id, expected_task.id,
                                "Task ID should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].title, expected_task.title,
                                "Task title should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].description, expected_task.description,
                                "Task description should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].completed, expected_task.completed,
                                "Task completed status should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].priority, expected_task.priority,
                                "Task priority should match"
                            );

                            tracing::info!("Client 2: Successfully verified update content");
                        }
                        UpdateData::Delta(_)
                        | UpdateData::StateAndDelta { .. }
                        | UpdateData::RelatedState { .. }
                        | UpdateData::RelatedDelta { .. }
                        | UpdateData::RelatedStateAndDelta { .. }
                        // `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0;
                        // the wildcard handles future variants the same way as
                        // any other unexpected variant in this assertion.
                        | _ => {
                            tracing::warn!(
                                "Client 2: Received unexpected update type: {:?}",
                                update
                            );
                        }
                    }

                    tracing::info!(
                        "✅ Client 2: Successfully received update notification for contract {}",
                        key
                    );
                    client2_received_notification = true;
                }
                Ok(Ok(other)) => {
                    tracing::debug!("Client 2: Received unexpected response: {:?}", other);
                }
                Ok(Err(e)) => {
                    tracing::debug!("Client 2: Error receiving response: {}", e);
                }
                Err(_) => {
                    // Timeout is expected, just continue
                }
            }
        }

        // Check for notification on client 3 (on different node)
        if !client_node_b_received_notification {
            let resp = tokio::time::timeout(Duration::from_secs(1), client_api_node_b.recv()).await;
            match resp {
                Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                    key,
                    update,
                }))) => {
                    assert_eq!(
                        key, contract_key,
                        "Contract key mismatch in UPDATE notification for client 3"
                    );

                    // Verify update content
                    match update {
                        UpdateData::State(state) => {
                            let received_todo_list: test_utils::TodoList =
                                serde_json::from_slice(state.as_ref())
                                    .expect("Failed to deserialize state from update notification");

                            assert_eq!(received_todo_list.tasks.len(), 1, "Should have one task");
                            assert_eq!(
                                received_todo_list.tasks[0].id, expected_task.id,
                                "Task ID should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].title, expected_task.title,
                                "Task title should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].description, expected_task.description,
                                "Task description should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].completed, expected_task.completed,
                                "Task completed status should match"
                            );
                            assert_eq!(
                                received_todo_list.tasks[0].priority, expected_task.priority,
                                "Task priority should match"
                            );

                            tracing::info!(
                                "Client 3: Successfully verified update content (cross-node)"
                            );
                        }
                        UpdateData::Delta(_)
                        | UpdateData::StateAndDelta { .. }
                        | UpdateData::RelatedState { .. }
                        | UpdateData::RelatedDelta { .. }
                        | UpdateData::RelatedStateAndDelta { .. }
                        // `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0;
                        // the wildcard handles future variants the same way as
                        // any other unexpected variant in this assertion.
                        | _ => {
                            tracing::warn!(
                                "Client 3: Received unexpected update type: {:?}",
                                update
                            );
                        }
                    }

                    tracing::info!(
                        "✅ Client 3: Successfully received update notification for contract {} (cross-node)",
                        key
                    );
                    client_node_b_received_notification = true;
                }
                Ok(Ok(other)) => {
                    tracing::debug!("Client 3: Received unexpected response: {:?}", other);
                }
                Ok(Err(e)) => {
                    tracing::debug!("Client 3: Error receiving response: {}", e);
                }
                Err(_) => {
                    // Timeout is expected, just continue
                }
            }
        }

        // Small delay before trying again
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Assert that we received the update response and all clients received notifications
    assert!(
        received_update_response,
        "Did not receive update response within timeout period"
    );
    assert!(
        client1_received_notification,
        "Client 1 did not receive update notification within timeout period"
    );
    assert!(
        client2_received_notification,
        "Client 2 did not receive update notification within timeout period"
    );
    assert!(
        client_node_b_received_notification,
        "Client 3 did not receive update notification within timeout period (cross-node)"
    );

    // Properly close all clients
    client_api1_node_a
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    client_api2_node_a
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    client_api_node_b
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    tokio::time::sleep(Duration::from_millis(200)).await;

    Ok(())
}

#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "node-a"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_get_with_subscribe_flag(ctx: &mut TestContext) -> TestResult {
    // This test validates the LOCAL subscription path (Issue #2075 decoupling):
    //
    // Architecture being tested:
    // - Both clients connect to the SAME node (node-a) via websocket
    // - Client 2 subscribes via GET with subscribe=true
    // - The subscription is registered LOCALLY via register_contract_notifier()
    //   in the executor, NOT via network peer registration in ring.hosting_manager
    // - When Client 1 updates the contract, the update notification is delivered
    //   directly through the executor's notification channels (send_update_notification)
    //
    // This test confirms that local subscriptions work independently of network
    // subscription propagation - no remote peer registration is required.

    // Load test contract
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state with empty todo list
    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let node_a = ctx.node("node-a")?;
    let gateway = ctx.node("gateway")?;

    // Log data directories for debugging
    tracing::info!("Node A data dir: {:?}", node_a.temp_dir_path);
    tracing::info!("Node B (gw) data dir: {:?}", gateway.temp_dir_path);

    // Connect first client to node A's websocket API (for putting the contract)
    let uri_a = node_a.ws_url();
    let (stream1, _) = connect_async(&uri_a).await?;
    let mut client_api1_node_a = WebApi::start(stream1);

    tracing::info!("Client 1: Put contract with initial state");

    // First client puts contract with initial state (without subscribing)
    make_put(
        &mut client_api1_node_a,
        wrapped_state.clone(),
        contract.clone(),
        false, // subscribe=false
    )
    .await?;

    // Wait for put response (increased timeout for CI environments)
    let resp = tokio::time::timeout(Duration::from_secs(45), client_api1_node_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
        }
        Ok(Ok(other)) => {
            bail!("unexpected response while waiting for put: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Client 1: Error receiving put response: {}", e);
        }
        Err(_) => {
            bail!("Client 1: Timeout waiting for put response");
        }
    }

    tracing::warn!("Client 1: Successfully put contract {}", contract_key);

    // Connect second client to node A's websocket API (for getting with auto-subscribe)
    let (stream2, _) = connect_async(&uri_a).await?;
    let mut client_api2_node_a = WebApi::start(stream2);

    // Second client gets the contract with auto-subscribe
    make_get(&mut client_api2_node_a, contract_key, true, true).await?;

    // Wait for get response on second client
    let resp = tokio::time::timeout(Duration::from_secs(30), client_api2_node_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key,
            contract: Some(_),
            state: _,
        }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in GET response");
        }
        Ok(Ok(other)) => {
            bail!("unexpected response while waiting for get: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Client 2: Error receiving get response: {}", e);
        }
        Err(_) => {
            bail!("Client 2: Timeout waiting for get response");
        }
    }

    // At this point, Client 2's subscription is registered LOCALLY in the executor
    // via register_contract_notifier(). The subscription is NOT registered in the
    // network's ring.hosting_manager.subscribers - that's only for remote peer subscriptions.
    // This validates the decoupled architecture from Issue #2075.
    tracing::info!(
        "Client 2: Local subscription registered via GET with subscribe=true - \
         notification delivery will use executor channels, not network broadcast"
    );

    // Create a new to-do list by deserializing the current state, adding a task, and serializing it back
    let mut todo_list: test_utils::TodoList = serde_json::from_slice(wrapped_state.as_ref())
        .unwrap_or_else(|_| test_utils::TodoList {
            tasks: Vec::new(),
            version: 0,
        });

    // Add a task directly to the list
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "Test auto-subscribe with GET".to_string(),
        description: "Verify that auto-subscribe works with GET operation".to_string(),
        completed: false,
        priority: 5,
    });

    // Serialize the updated list back to bytes
    let updated_bytes = serde_json::to_vec(&todo_list).unwrap();
    let updated_state = WrappedState::from(updated_bytes);

    // First client updates the contract
    make_update(&mut client_api1_node_a, contract_key, updated_state.clone()).await?;

    // Wait for update response
    let resp = tokio::time::timeout(Duration::from_secs(30), client_api1_node_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key,
            summary: _,
        }))) => {
            assert_eq!(
                key, contract_key,
                "Contract key mismatch in UPDATE response"
            );
        }
        Ok(Ok(other)) => {
            bail!("unexpected response while waiting for update: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Client 1: Error receiving update response: {}", e);
        }
        Err(_) => {
            bail!("Client 1: Timeout waiting for update response");
        }
    }

    // Expected task after update
    let expected_task = test_utils::Task {
        id: 1,
        title: "Test auto-subscribe with GET".to_string(),
        description: "Verify that auto-subscribe works with GET operation".to_string(),
        completed: false,
        priority: 5,
    };

    // Wait for update notification on client 2 (should be auto-subscribed)
    let mut client2_node_a_received_notification = false;

    // Try for up to 30 seconds to receive the notification
    let start_time = std::time::Instant::now();
    while start_time.elapsed() < Duration::from_secs(30) && !client2_node_a_received_notification {
        let resp = tokio::time::timeout(Duration::from_secs(1), client_api2_node_a.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                key,
                update,
            }))) => {
                assert_eq!(
                    key, contract_key,
                    "Contract key mismatch in UPDATE notification for client 2"
                );

                // Verify update content
                match update {
                    UpdateData::State(state) => {
                        let received_todo_list: test_utils::TodoList =
                            serde_json::from_slice(state.as_ref())
                                .expect("Failed to deserialize state from update notification");

                        assert_eq!(received_todo_list.tasks.len(), 1, "Should have one task");
                        assert_eq!(
                            received_todo_list.tasks[0].id, expected_task.id,
                            "Task ID should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].title, expected_task.title,
                            "Task title should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].description, expected_task.description,
                            "Task description should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].completed, expected_task.completed,
                            "Task completed status should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].priority, expected_task.priority,
                            "Task priority should match"
                        );

                        tracing::info!("Client 1: Successfully verified update content");
                    }
                    UpdateData::Delta(_)
                    | UpdateData::StateAndDelta { .. }
                    | UpdateData::RelatedState { .. }
                    | UpdateData::RelatedDelta { .. }
                    | UpdateData::RelatedStateAndDelta { .. }
                    // `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0;
                    // wildcard handles future variants as unexpected.
                    | _ => {
                        tracing::warn!("Client 1: Received unexpected update type: {:?}", update);
                    }
                }
                client2_node_a_received_notification = true;
                break;
            }
            Ok(Ok(other)) => {
                bail!("unexpected response while waiting for update: {:?}", other);
            }
            Ok(Err(e)) => {
                tracing::error!("Client 2: Timeout waiting for update: {}", e);
            }
            Err(_) => {
                tracing::error!("Client 2: Timeout waiting for update response");
            }
        }

        // Small delay before trying again
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Assert that Client 2 received the notification, proving that:
    // 1. Local subscription via GET with subscribe=true works correctly
    // 2. The executor's send_update_notification() delivers to local subscribers
    // 3. Network peer registration is NOT required for same-node subscriptions
    assert!(
        client2_node_a_received_notification,
        "Client 2 did not receive update notification - local subscription path failed. \
         This validates that executor notification channels work independently of network \
         subscription propagation (Issue #2075 decoupling)."
    );

    tracing::info!(
        "SUCCESS: Local subscription delivered update via executor channels - \
         no network registration was required"
    );

    Ok(())
}

// FIXME Update notification is not received
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "node-a"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_put_with_subscribe_flag(ctx: &mut TestContext) -> TestResult {
    // Load test contract
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state with empty todo list
    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let node_a = ctx.node("node-a")?;
    let gateway = ctx.node("gateway")?;

    // Log data directories for debugging
    tracing::info!("Node A data dir: {:?}", node_a.temp_dir_path);
    tracing::info!("Gateway data dir: {:?}", gateway.temp_dir_path);

    // Connect first client to node A's websocket API (for putting with auto-subscribe)
    let uri_a = node_a.ws_url();
    let (stream1, _) = connect_async(&uri_a).await?;
    let mut client_api1 = WebApi::start(stream1);

    // Connect second client to node A's websocket API (for updating the contract)
    let (stream2, _) = connect_async(&uri_a).await?;
    let mut client_api2 = WebApi::start(stream2);

    // First client puts contract with initial state and auto-subscribes
    let put_start = std::time::Instant::now();
    tracing::info!(
        contract = %contract_key,
        client = 1,
        subscribe = true,
        phase = "put_request",
        "Sending PUT request"
    );
    make_put(
        &mut client_api1,
        wrapped_state.clone(),
        contract.clone(),
        true, // subscribe=true for auto-subscribe
    )
    .await?;

    // Wait for put response
    let mut put_response_received = false;
    let start = std::time::Instant::now();
    while !put_response_received && start.elapsed() < Duration::from_secs(30) {
        let resp = tokio::time::timeout(Duration::from_secs(5), client_api1.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
                assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
                tracing::info!(
                    contract = %contract_key,
                    client = 1,
                    elapsed_ms = put_start.elapsed().as_millis(),
                    phase = "put_response",
                    "PUT response received"
                );
                put_response_received = true;
            }
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed: _,
            }))) => {
                bail!(
                    "Client 1: Received unexpected SubscribeResponse for contract {key} - \
                         sub-operations should not send client notifications"
                );
            }
            Ok(Ok(other)) => {
                tracing::debug!(
                    contract = %contract_key,
                    client = 1,
                    elapsed_ms = start.elapsed().as_millis(),
                    response = ?other,
                    "Received unexpected response while waiting for PUT"
                );
            }
            Ok(Err(e)) => {
                tracing::error!(
                    contract = %contract_key,
                    client = 1,
                    elapsed_ms = start.elapsed().as_millis(),
                    error = %e,
                    phase = "put_error",
                    "WebSocket error receiving PUT response"
                );
                bail!("WebSocket error while waiting for PUT response: {}", e);
            }
            Err(_) => {
                tracing::debug!(
                    contract = %contract_key,
                    client = 1,
                    elapsed_ms = start.elapsed().as_millis(),
                    "Waiting for PUT response (no message in 5s)"
                );
            }
        }
    }

    if !put_response_received {
        tracing::error!(
            contract = %contract_key,
            client = 1,
            elapsed_ms = start.elapsed().as_millis(),
            phase = "put_timeout",
            "PUT response timeout after 30 seconds"
        );
        bail!("Client 1: Did not receive PUT response within 30 seconds");
    }

    // Second client gets the contract (without subscribing)
    // Use retry loop to handle transient UDP packet loss in CI (see issue #2682)
    let get_start = std::time::Instant::now();
    let mut get_response_received = false;
    const MAX_GET_ATTEMPTS: u32 = 3;
    const GET_ATTEMPT_TIMEOUT_SECS: u64 = 15;

    for attempt in 1..=MAX_GET_ATTEMPTS {
        tracing::info!(
            contract = %contract_key,
            client = 2,
            attempt,
            max_attempts = MAX_GET_ATTEMPTS,
            phase = "get_request",
            "Sending GET request"
        );
        make_get(&mut client_api2, contract_key, true, false).await?;

        // Wait for get response on second client
        let attempt_start = std::time::Instant::now();
        while !get_response_received
            && attempt_start.elapsed() < Duration::from_secs(GET_ATTEMPT_TIMEOUT_SECS)
        {
            let resp = tokio::time::timeout(Duration::from_secs(5), client_api2.recv()).await;
            match resp {
                Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                    key,
                    contract: Some(_),
                    state: _,
                }))) => {
                    assert_eq!(key, contract_key, "Contract key mismatch in GET response");
                    tracing::info!(
                        contract = %contract_key,
                        client = 2,
                        attempt,
                        elapsed_ms = get_start.elapsed().as_millis(),
                        phase = "get_response",
                        "GET response received"
                    );
                    get_response_received = true;
                }
                Ok(Ok(other)) => {
                    tracing::debug!(
                        contract = %contract_key,
                        client = 2,
                        attempt,
                        elapsed_ms = attempt_start.elapsed().as_millis(),
                        response = ?other,
                        "Received unexpected response while waiting for GET"
                    );
                }
                Ok(Err(e)) => {
                    tracing::error!(
                        contract = %contract_key,
                        client = 2,
                        attempt,
                        elapsed_ms = attempt_start.elapsed().as_millis(),
                        error = %e,
                        phase = "get_error",
                        "WebSocket error receiving GET response"
                    );
                    bail!("WebSocket error while waiting for GET response: {}", e);
                }
                Err(_) => {
                    tracing::debug!(
                        contract = %contract_key,
                        client = 2,
                        attempt,
                        elapsed_ms = attempt_start.elapsed().as_millis(),
                        "Waiting for GET response (no message in 5s)"
                    );
                }
            }
        }

        if get_response_received {
            break;
        }

        if attempt < MAX_GET_ATTEMPTS {
            tracing::warn!(
                contract = %contract_key,
                client = 2,
                attempt,
                elapsed_ms = get_start.elapsed().as_millis(),
                phase = "get_retry",
                "GET response not received within {}s, retrying (attempt {}/{})",
                GET_ATTEMPT_TIMEOUT_SECS,
                attempt,
                MAX_GET_ATTEMPTS
            );
        }
    }

    if !get_response_received {
        tracing::error!(
            contract = %contract_key,
            client = 2,
            elapsed_ms = get_start.elapsed().as_millis(),
            phase = "get_timeout",
            "GET response timeout after {} attempts ({} seconds each)",
            MAX_GET_ATTEMPTS,
            GET_ATTEMPT_TIMEOUT_SECS
        );
        bail!(
            "Client 2: Did not receive GET response after {} attempts",
            MAX_GET_ATTEMPTS
        );
    }

    // Create a new to-do list by deserializing the current state, adding a task, and serializing it back
    let mut todo_list: test_utils::TodoList = serde_json::from_slice(wrapped_state.as_ref())
        .unwrap_or_else(|_| test_utils::TodoList {
            tasks: Vec::new(),
            version: 0,
        });

    // Add a task directly to the list
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "Test auto-subscribe with PUT".to_string(),
        description: "Verify that auto-subscribe works with PUT operation".to_string(),
        completed: false,
        priority: 5,
    });

    // Serialize the updated list back to bytes
    let updated_bytes = serde_json::to_vec(&todo_list).unwrap();
    let updated_state = WrappedState::from(updated_bytes);

    // Second client updates the contract
    let update_start = std::time::Instant::now();
    tracing::info!(
        contract = %contract_key,
        client = 2,
        phase = "update_request",
        "Sending UPDATE request to trigger notification"
    );
    make_update(&mut client_api2, contract_key, updated_state.clone()).await?;

    // Wait for update response
    let mut update_response_received = false;
    let start = std::time::Instant::now();
    while !update_response_received && start.elapsed() < Duration::from_secs(30) {
        let resp = tokio::time::timeout(Duration::from_secs(5), client_api2.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
                key,
                summary: _,
            }))) => {
                assert_eq!(
                    key, contract_key,
                    "Contract key mismatch in UPDATE response"
                );
                tracing::info!(
                    contract = %contract_key,
                    client = 2,
                    elapsed_ms = update_start.elapsed().as_millis(),
                    phase = "update_response",
                    "UPDATE response received"
                );
                update_response_received = true;
            }
            Ok(Ok(other)) => {
                tracing::debug!(
                    contract = %contract_key,
                    client = 2,
                    elapsed_ms = start.elapsed().as_millis(),
                    response = ?other,
                    "Received unexpected response while waiting for UPDATE"
                );
            }
            Ok(Err(e)) => {
                tracing::error!(
                    contract = %contract_key,
                    client = 2,
                    elapsed_ms = start.elapsed().as_millis(),
                    error = %e,
                    phase = "update_error",
                    "WebSocket error receiving UPDATE response"
                );
                bail!("WebSocket error while waiting for UPDATE response: {}", e);
            }
            Err(_) => {
                tracing::debug!(
                    contract = %contract_key,
                    client = 2,
                    elapsed_ms = start.elapsed().as_millis(),
                    "Waiting for UPDATE response (no message in 5s)"
                );
            }
        }
    }

    if !update_response_received {
        tracing::error!(
            contract = %contract_key,
            client = 2,
            elapsed_ms = start.elapsed().as_millis(),
            phase = "update_timeout",
            "UPDATE response timeout after 30 seconds"
        );
        bail!("Client 2: Did not receive UPDATE response within 30 seconds");
    }

    // Expected task after update
    let expected_task = test_utils::Task {
        id: 1,
        title: "Test auto-subscribe with PUT".to_string(),
        description: "Verify that auto-subscribe works with PUT operation".to_string(),
        completed: false,
        priority: 5,
    };

    // Wait for update notification on client 1 (should be auto-subscribed from PUT)
    let mut client1_received_notification = false;
    let notification_start = std::time::Instant::now();
    tracing::info!(
        contract = %contract_key,
        client = 1,
        phase = "notification_wait",
        "Waiting for UPDATE notification (auto-subscribed via PUT)"
    );

    // Try for up to 30 seconds to receive the notification
    while notification_start.elapsed() < Duration::from_secs(30) && !client1_received_notification {
        let resp = tokio::time::timeout(Duration::from_secs(1), client_api1.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                key,
                update,
            }))) => {
                assert_eq!(
                    key, contract_key,
                    "Contract key mismatch in UPDATE notification for client 1"
                );

                // Verify update content
                match update {
                    UpdateData::State(state) => {
                        let received_todo_list: test_utils::TodoList =
                            serde_json::from_slice(state.as_ref())
                                .expect("Failed to deserialize state from update notification");

                        assert_eq!(received_todo_list.tasks.len(), 1, "Should have one task");
                        assert_eq!(
                            received_todo_list.tasks[0].id, expected_task.id,
                            "Task ID should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].title, expected_task.title,
                            "Task title should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].description, expected_task.description,
                            "Task description should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].completed, expected_task.completed,
                            "Task completed status should match"
                        );
                        assert_eq!(
                            received_todo_list.tasks[0].priority, expected_task.priority,
                            "Task priority should match"
                        );

                        tracing::info!(
                            contract = %contract_key,
                            client = 1,
                            elapsed_ms = notification_start.elapsed().as_millis(),
                            phase = "notification_received",
                            "UPDATE notification received and verified"
                        );
                    }
                    UpdateData::Delta(_)
                    | UpdateData::StateAndDelta { .. }
                    | UpdateData::RelatedState { .. }
                    | UpdateData::RelatedDelta { .. }
                    | UpdateData::RelatedStateAndDelta { .. }
                    // `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0;
                    // wildcard handles future variants as unexpected.
                    | _ => {
                        tracing::warn!(
                            contract = %contract_key,
                            client = 1,
                            update_type = ?update,
                            "Received unexpected update type in notification"
                        );
                    }
                }
                client1_received_notification = true;
                break;
            }
            Ok(Ok(other)) => {
                tracing::debug!(
                    contract = %contract_key,
                    client = 1,
                    elapsed_ms = notification_start.elapsed().as_millis(),
                    response = ?other,
                    "Received unexpected response while waiting for notification"
                );
            }
            Ok(Err(e)) => {
                tracing::error!(
                    contract = %contract_key,
                    client = 1,
                    elapsed_ms = notification_start.elapsed().as_millis(),
                    error = %e,
                    phase = "notification_error",
                    "WebSocket error receiving notification"
                );
                bail!(
                    "WebSocket error while waiting for update notification: {}",
                    e
                );
            }
            Err(_) => {
                // Timeout on recv - this is expected, just continue looping
            }
        }

        // Small delay before trying again
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Assert that client 1 received the notification (proving auto-subscribe worked)
    if !client1_received_notification {
        tracing::error!(
            contract = %contract_key,
            client = 1,
            elapsed_ms = notification_start.elapsed().as_millis(),
            phase = "notification_timeout",
            "UPDATE notification not received within 30 seconds - auto-subscribe via PUT may have failed"
        );
    }
    assert!(
        client1_received_notification,
        "Client 1 did not receive update notification within timeout period (auto-subscribe via PUT failed)"
    );

    tracing::info!(
        contract = %contract_key,
        phase = "test_complete",
        "test_put_with_subscribe_flag completed successfully"
    );
    Ok(())
}

/// Tests that PUT with blocking_subscribe=true completes successfully.
/// The PUT response should arrive only after the subscription is established.
/// No SubscribeResponse should leak to the client (subscription is a sub-operation).
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "node-a"],
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_put_with_blocking_subscribe(ctx: &mut TestContext) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let node_a = ctx.node("node-a")?;

    let uri_a = node_a.ws_url();
    let (stream1, _) = connect_async(&uri_a).await?;
    let mut client_api1 = WebApi::start(stream1);

    // PUT with subscribe=true AND blocking_subscribe=true
    let put_start = std::time::Instant::now();
    tracing::info!(
        contract = %contract_key,
        subscribe = true,
        blocking_subscribe = true,
        phase = "put_request",
        "Sending blocking subscribe PUT request"
    );
    make_put_with_blocking(
        &mut client_api1,
        wrapped_state.clone(),
        contract.clone(),
        true, // subscribe
        true, // blocking_subscribe
    )
    .await?;

    // Wait for put response — with blocking_subscribe, the response should only
    // arrive after the subscription is established (not before).
    let mut put_response_received = false;
    let start = std::time::Instant::now();
    while !put_response_received && start.elapsed() < Duration::from_secs(45) {
        let resp = tokio::time::timeout(Duration::from_secs(5), client_api1.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
                assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
                tracing::info!(
                    contract = %contract_key,
                    elapsed_ms = put_start.elapsed().as_millis(),
                    phase = "put_response",
                    "Blocking subscribe PUT response received"
                );
                put_response_received = true;
            }
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed: _,
            }))) => {
                bail!(
                    "Received unexpected SubscribeResponse for contract {key} - \
                         sub-operations should not send client notifications"
                );
            }
            Ok(Ok(other)) => {
                tracing::debug!(
                    response = ?other,
                    "Received unexpected response while waiting for blocking PUT"
                );
            }
            Ok(Err(e)) => {
                bail!("WebSocket error while waiting for PUT response: {}", e);
            }
            Err(_) => {
                tracing::debug!(
                    elapsed_ms = start.elapsed().as_millis(),
                    "Waiting for blocking PUT response (no message in 5s)"
                );
            }
        }
    }

    ensure!(
        put_response_received,
        "Did not receive PUT response within 45 seconds for blocking_subscribe=true"
    );

    tracing::info!(
        contract = %contract_key,
        elapsed_ms = put_start.elapsed().as_millis(),
        phase = "test_complete",
        "test_put_with_blocking_subscribe completed successfully"
    );
    Ok(())
}

/// Tests that GET with blocking_subscribe=true completes successfully.
/// The GET response should arrive and no SubscribeResponse should leak.
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "node-a"],
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_get_with_blocking_subscribe(ctx: &mut TestContext) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let node_a = ctx.node("node-a")?;

    let uri_a = node_a.ws_url();

    // First put the contract (non-blocking, no subscribe)
    let (stream1, _) = connect_async(&uri_a).await?;
    let mut client_api1 = WebApi::start(stream1);

    make_put(
        &mut client_api1,
        wrapped_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    let resp = tokio::time::timeout(Duration::from_secs(45), client_api1.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
        }
        other => bail!("Unexpected response waiting for PUT: {:?}", other),
    }

    // Now GET with blocking_subscribe=true
    let (stream2, _) = connect_async(&uri_a).await?;
    let mut client_api2 = WebApi::start(stream2);

    tracing::info!(
        contract = %contract_key,
        subscribe = true,
        blocking_subscribe = true,
        phase = "get_request",
        "Sending blocking subscribe GET request"
    );
    make_get_with_blocking(&mut client_api2, contract_key, true, true, true).await?;

    // Wait for GET response
    let mut get_response_received = false;
    let start = std::time::Instant::now();
    while !get_response_received && start.elapsed() < Duration::from_secs(45) {
        let resp = tokio::time::timeout(Duration::from_secs(5), client_api2.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                key,
                contract: _,
                state: _,
            }))) => {
                assert_eq!(key, contract_key, "Contract key mismatch in GET response");
                tracing::info!(
                    contract = %contract_key,
                    elapsed_ms = start.elapsed().as_millis(),
                    phase = "get_response",
                    "Blocking subscribe GET response received"
                );
                get_response_received = true;
            }
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed: _,
            }))) => {
                bail!(
                    "Received unexpected SubscribeResponse for contract {key} - \
                         sub-operations should not send client notifications"
                );
            }
            Ok(Ok(other)) => {
                tracing::debug!(
                    response = ?other,
                    "Received unexpected response while waiting for blocking GET"
                );
            }
            Ok(Err(e)) => {
                bail!("WebSocket error while waiting for GET response: {}", e);
            }
            Err(_) => {
                tracing::debug!(
                    elapsed_ms = start.elapsed().as_millis(),
                    "Waiting for blocking GET response (no message in 5s)"
                );
            }
        }
    }

    ensure!(
        get_response_received,
        "Did not receive GET response within 45 seconds for blocking_subscribe=true"
    );

    tracing::info!(
        contract = %contract_key,
        elapsed_ms = start.elapsed().as_millis(),
        phase = "test_complete",
        "test_get_with_blocking_subscribe completed successfully"
    );
    Ok(())
}

#[freenet_test(
    precompile_delegates = ["test-delegate-integration"],
    health_check_readiness = true,
    nodes = ["gateway", "client-node"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_delegate_request(ctx: &mut TestContext) -> TestResult {
    const TEST_DELEGATE: &str = "test-delegate-integration";

    // Load delegate (built before the timeout by `precompile_delegates`)
    let params = Parameters::from(vec![]);
    let delegate = load_delegate(TEST_DELEGATE, params.clone())?;
    let delegate_key = delegate.key().clone();

    let client_node = ctx.node("client-node")?;
    let gateway = ctx.node("gateway")?;

    // Log data directories for debugging
    tracing::info!("Client node data dir: {:?}", client_node.temp_dir_path);
    tracing::info!("Gateway node data dir: {:?}", gateway.temp_dir_path);

    // Connect to the client node's WebSocket API
    let uri = client_node.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client = WebApi::start(stream);

    // Register the delegate in the node
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate {
                delegate: delegate.clone(),
                cipher: TEST_DELEGATE_CIPHER,
                nonce: TEST_DELEGATE_NONCE,
            },
        ))
        .await?;

    // Wait for registration response
    let resp = tokio::time::timeout(Duration::from_secs(10), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, values: _ } => {
            assert_eq!(
                key, delegate_key,
                "Delegate key mismatch in register response"
            );
            tracing::info!("Successfully registered delegate with key: {key}");
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => {
            bail!(
                "Unexpected response while waiting for register: {:?}",
                other
            );
        }
    }

    // Create message for the delegate
    #[derive(Debug, Serialize, Deserialize)]
    enum InboundAppMessage {
        TestRequest(String),
    }

    let _app_id = ContractInstanceId::new([0; 32]);
    let request_data = "test-request-data".to_string();
    let payload = bincode::serialize(&InboundAppMessage::TestRequest(request_data.clone()))?;
    let app_msg = ApplicationMessage::new(payload);

    // Send request to the delegate
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: params.clone(),
                inbound: vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
            },
        ))
        .await?;

    // Wait for delegate response
    let resp = tokio::time::timeout(Duration::from_secs(10), client.recv()).await??;

    match resp {
        HostResponse::DelegateResponse {
            key,
            values: outbound,
        } => {
            assert_eq!(key, delegate_key, "Delegate key mismatch in response");

            assert!(!outbound.is_empty(), "No output messages from delegate");

            let app_msg = match &outbound[0] {
                OutboundDelegateMsg::ApplicationMessage(msg) => msg,
                other @ OutboundDelegateMsg::RequestUserInput(_)
                | other @ OutboundDelegateMsg::ContextUpdated(_)
                | other @ OutboundDelegateMsg::GetContractRequest(_)
                | other @ OutboundDelegateMsg::PutContractRequest(_)
                | other @ OutboundDelegateMsg::UpdateContractRequest(_)
                | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
                | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
                | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
                    bail!("Expected ApplicationMessage, got {:?}", other)
                }
            };

            assert!(app_msg.processed, "Message not marked as processed");

            #[derive(Debug, Deserialize)]
            enum OutboundAppMessage {
                TestResponse(String, Vec<u8>),
            }

            let response: OutboundAppMessage = bincode::deserialize(&app_msg.payload)?;

            match response {
                OutboundAppMessage::TestResponse(text, data) => {
                    assert_eq!(
                        text,
                        format!("Processed: {request_data}"),
                        "Response text doesn't match expected format"
                    );
                    assert_eq!(
                        data,
                        vec![4, 5, 6],
                        "Response data doesn't match expected value"
                    );

                    tracing::info!("Successfully received and verified delegate response");
                }
            }
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => {
            bail!(
                "Unexpected response while waiting for delegate response: {:?}",
                other
            );
        }
    }

    Ok(())
}

/// E2E test: verifies that an attested contract is passed to the delegate process function.
///
/// This validates the fix from PR #1513 which ensured the `attested` parameter in
/// the delegate's `process()` function is non-None when the client connects via
/// WebSocket with a valid auth token linked to a contract (issue #1523).
///
/// Flow:
/// 1. Pre-register a token → ContractInstanceId in the node's attested_contracts map
/// 2. Connect via WebSocket with `Authorization: Bearer <token>` header
/// 3. Register and invoke the `test-delegate-attested` WASM delegate
/// 4. Assert the delegate received the correct ContractInstanceId bytes as `attested`
#[freenet_test(
    precompile_delegates = ["test-delegate-attested"],
    health_check_readiness = true,
    nodes = ["gateway"],
    timeout_secs = 120,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_attested_contract_passed_to_delegate(ctx: &mut TestContext) -> TestResult {
    use freenet::dev_tool::AuthToken;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    const TEST_DELEGATE: &str = "test-delegate-attested";

    #[derive(Debug, Serialize, Deserialize)]
    enum InboundAppMessage {
        CheckAttested,
    }

    #[derive(Debug, Deserialize)]
    enum OutboundAppMessage {
        Attested(Option<Vec<u8>>),
    }

    let gateway = ctx.node("gateway")?;

    // Step 1: pre-register a token → contract-id in the node's attested_contracts map.
    // This simulates a client that authenticated via an HTTP contract page before opening
    // a WebSocket connection.
    let token = AuthToken::from("test-attested-contract-token-e2e-12345".to_string());
    let expected_contract_id = ContractInstanceId::new([42u8; 32]);
    gateway.insert_origin_contract(token.clone(), expected_contract_id);

    // Step 2: compile / load the delegate WASM
    let params = Parameters::from(vec![]);
    let delegate = load_delegate(TEST_DELEGATE, params.clone())?;
    let delegate_key = delegate.key().clone();

    // Step 3: connect via WebSocket carrying the Bearer token.
    // The WebSocket proxy will look up the token in the shared attested_contracts map
    // and attach the resolved ContractInstanceId to every subsequent request.
    let ws_url = gateway.ws_url();
    let mut ws_request = ws_url.as_str().into_client_request()?;
    ws_request.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", token.as_str()).parse()?,
    );
    let (stream, _) = connect_async(ws_request).await?;
    let mut client = WebApi::start(stream);

    // Step 4: register the delegate
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate {
                delegate: delegate.clone(),
                cipher: TEST_DELEGATE_CIPHER,
                nonce: TEST_DELEGATE_NONCE,
            },
        ))
        .await?;

    let resp = timeout(Duration::from_secs(10), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, .. } => {
            assert_eq!(key, delegate_key, "Delegate key mismatch on register");
            tracing::info!("Delegate registered: {key}");
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Expected DelegateResponse on register, got {:?}", other),
    }

    // Step 5: send an ApplicationMessage that causes the delegate to echo back
    // whatever bytes it received in the `attested` parameter.
    let _app_id = ContractInstanceId::new([0; 32]);
    let payload = bincode::serialize(&InboundAppMessage::CheckAttested)?;
    let app_msg = ApplicationMessage::new(payload);

    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params,
                inbound: vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
            },
        ))
        .await?;

    // Step 6: verify the delegate received the correct attested bytes
    let resp = timeout(Duration::from_secs(10), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, values } => {
            assert_eq!(key, delegate_key, "Delegate key mismatch in response");
            ensure!(!values.is_empty(), "No output messages from delegate");

            let app_msg = match &values[0] {
                OutboundDelegateMsg::ApplicationMessage(m) => m,
                other @ OutboundDelegateMsg::RequestUserInput(_)
                | other @ OutboundDelegateMsg::ContextUpdated(_)
                | other @ OutboundDelegateMsg::GetContractRequest(_)
                | other @ OutboundDelegateMsg::PutContractRequest(_)
                | other @ OutboundDelegateMsg::UpdateContractRequest(_)
                | other @ OutboundDelegateMsg::SubscribeContractRequest(_)
                | other @ OutboundDelegateMsg::UnsubscribeContractRequest(_)
                | other @ OutboundDelegateMsg::SendDelegateMessage(_) => {
                    bail!("Expected ApplicationMessage, got {:?}", other)
                }
            };
            assert!(app_msg.processed, "Message not marked as processed");

            let response: OutboundAppMessage = bincode::deserialize(&app_msg.payload)?;
            match response {
                OutboundAppMessage::Attested(Some(bytes)) => {
                    let origin: MessageOrigin = bincode::deserialize(&bytes)
                        .expect("Failed to deserialize MessageOrigin from delegate response");
                    // Wildcard satisfies #[non_exhaustive] on MessageOrigin so
                    // future stdlib variants don't break this test at compile time.
                    #[allow(clippy::wildcard_enum_match_arm)]
                    match origin {
                        MessageOrigin::WebApp(contract_id) => {
                            assert_eq!(
                                contract_id, expected_contract_id,
                                "MessageOrigin contract ID does not match expected"
                            );
                        }
                        other => bail!("Expected MessageOrigin::WebApp, got {other:?}"),
                    }
                    tracing::info!(
                        "SUCCESS: MessageOrigin correctly passed to delegate process function"
                    );
                }
                OutboundAppMessage::Attested(None) => {
                    bail!(
                        "Delegate received origin=None but expected Some(MessageOrigin::WebApp(..)). \
                         The origin contract was NOT passed to the delegate process function."
                    );
                }
            }
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Expected DelegateResponse, got {:?}", other),
    }

    Ok(())
}

/// Ensure a client-only peer receives PutResponse when the contract is hosted on a third hop.
///
/// This test verifies that PUT responses are properly routed back through forwarding peers,
/// even when the contract is stored on a node that is multiple hops away from the client.
///
/// Network topology:
/// - peer-a (client): Far from contract location
/// - gateway: Intermediate node
/// - peer-c (target): Close to contract location
///
/// Expected flow:
/// 1. peer-a sends PUT → routes through gateway → stored on peer-c
/// 2. peer-c sends PUT response → routes back through gateway → received by peer-a
const THREE_HOP_TEST_CONTRACT: &str = "test-contract-integration";

static THREE_HOP_CONTRACT: LazyLock<(ContractContainer, freenet::dev_tool::Location)> =
    LazyLock::new(|| {
        let contract =
            test_utils::load_contract(THREE_HOP_TEST_CONTRACT, vec![].into()).expect("contract");
        let location = freenet::dev_tool::Location::from(&contract.key());
        (contract, location)
    });

fn three_hop_contract_location() -> freenet::dev_tool::Location {
    let (_, location) = &*THREE_HOP_CONTRACT;
    *location
}

fn three_hop_gateway_location() -> f64 {
    freenet::dev_tool::Location::new_rounded(three_hop_contract_location().as_f64() + 0.2).as_f64()
}

fn three_hop_peer_a_location() -> f64 {
    freenet::dev_tool::Location::new_rounded(three_hop_contract_location().as_f64() + 0.5).as_f64()
}

fn three_hop_peer_c_location() -> f64 {
    three_hop_contract_location().as_f64()
}

fn expected_three_hop_locations() -> [f64; 3] {
    [
        three_hop_gateway_location(),
        three_hop_peer_a_location(),
        three_hop_peer_c_location(),
    ]
}

#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a", "peer-c"],
    gateways = ["gateway"],
    node_configs = {
        "gateway": { location: three_hop_gateway_location() },
        "peer-a": { location: three_hop_peer_a_location() },
        "peer-c": { location: three_hop_peer_c_location() },
    },
    timeout_secs = 240,
    startup_wait_secs = 30,
    aggregate_events = "on_failure",
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_put_contract_three_hop_returns_response(ctx: &mut TestContext) -> TestResult {
    use freenet::dev_tool::Location;

    let (contract, contract_location) = {
        let (contract, location) = &*THREE_HOP_CONTRACT;
        (contract.clone(), *location)
    };
    let contract_key = contract.key();
    let node_locations = expected_three_hop_locations();

    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    // Get node information
    let gateway = ctx.node("gateway")?;
    let peer_a = ctx.node("peer-a")?;
    let peer_c = ctx.node("peer-c")?;

    assert_eq!(gateway.location, node_locations[0]);
    assert_eq!(peer_a.location, node_locations[1]);
    assert_eq!(peer_c.location, node_locations[2]);

    tracing::info!("Node A data dir: {:?}", peer_a.temp_dir_path);
    tracing::info!("Gateway node data dir: {:?}", gateway.temp_dir_path);
    tracing::info!("Node C data dir: {:?}", peer_c.temp_dir_path);
    tracing::info!("Contract location: {}", contract_location.as_f64());

    let gateway_distance = Location::new(gateway.location).distance(contract_location);
    let peer_a_distance = Location::new(peer_a.location).distance(contract_location);
    let peer_c_distance = Location::new(peer_c.location).distance(contract_location);

    // Ensure the contract should naturally route to peer-c to create the 3-hop path:
    // peer-a (client) -> gateway -> peer-c (closest to contract).
    assert!(
        peer_c_distance.as_f64() < gateway_distance.as_f64(),
        "peer-c must be closer to contract than the gateway for three-hop routing"
    );
    assert!(
        peer_c_distance.as_f64() < peer_a_distance.as_f64(),
        "peer-c must be closest node to the contract location"
    );
    tracing::info!(
        "Distances to contract - gateway: {}, peer-a: {}, peer-c: {}",
        gateway_distance.as_f64(),
        peer_a_distance.as_f64(),
        peer_c_distance.as_f64()
    );

    // Connect to peer A's WebSocket API
    let uri_a = peer_a.ws_url();
    let (stream_a, _) = connect_async(&uri_a).await?;
    let mut client_api_a = WebApi::start(stream_a);

    // Send PUT from peer A with retry to deflake occasional slow routing in CI.
    send_put_with_retry(
        &mut client_api_a,
        wrapped_state.clone(),
        contract.clone(),
        "three-hop put",
        Some(contract_key),
    )
    .await?;

    // Verify contract can be retrieved from peer C
    let uri_c = peer_c.ws_url();
    let (stream_c, _) = connect_async(&uri_c).await?;
    let mut client_api_c = WebApi::start(stream_c);
    // Allow routing to settle and retry GET a few times to deflake under CI load.
    const GET_RETRIES: usize = 3;
    let mut last_err = None;
    for attempt in 1..=GET_RETRIES {
        tracing::info!("Attempt {attempt}/{GET_RETRIES} to GET from peer C");
        tokio::time::sleep(Duration::from_secs(2)).await;
        match get_contract(&mut client_api_c, contract_key, &peer_c.temp_dir_path).await {
            Ok((response_contract, response_state)) => {
                assert_eq!(response_contract, contract);
                assert_eq!(response_state, wrapped_state);
                break;
            }
            Err(e) => {
                last_err = Some(e);
                continue;
            }
        }
    }
    if let Some(err) = last_err {
        bail!("GET from peer C failed after retries: {err}");
    }

    client_api_c
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Clean disconnect from peer A
    client_api_a
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Note: Gateway may not have the contract cached if the PUT routed directly
    // from peer-a to peer-c (which can happen when peers discover each other
    // through the gateway). In this case, GET from gateway will route to peer-c.
    //
    // Known issue: When gateway forwards GET to peer-c, the ReturnGet response
    // sometimes doesn't reach the client. This appears to be a race condition
    // in the GET response routing. The retry logic here is a workaround until
    // the root cause is identified (see CI logs for transaction flow).
    let uri_b = gateway.ws_url();
    let (stream_b, _) = connect_async(&uri_b).await?;
    let mut client_api_b = WebApi::start(stream_b);

    // GET from gateway - may need to route to peer-c if not cached locally
    // Use retry logic since network routing adds latency
    const GW_GET_RETRIES: usize = 3;
    let mut gw_last_err = None;
    for attempt in 1..=GW_GET_RETRIES {
        tracing::info!("Attempt {attempt}/{GW_GET_RETRIES} to GET from gateway");
        tokio::time::sleep(Duration::from_secs(1)).await;
        match get_contract(&mut client_api_b, contract_key, &gateway.temp_dir_path).await {
            Ok((gw_contract, gw_state)) => {
                assert_eq!(gw_contract, contract);
                assert_eq!(gw_state, wrapped_state);
                gw_last_err = None;
                break;
            }
            Err(e) => {
                gw_last_err = Some(e);
                if attempt < GW_GET_RETRIES {
                    tracing::warn!("Gateway GET attempt {attempt} failed, retrying...");
                }
            }
        }
    }
    if let Some(err) = gw_last_err {
        bail!("GET from gateway failed after retries: {err}");
    }

    client_api_b
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    tokio::time::sleep(Duration::from_millis(100)).await;

    Ok(())
}

#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-node"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 10,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_subscription_introspection(ctx: &mut TestContext) -> TestResult {
    // Load test contract - not used in this simplified test
    const TEST_CONTRACT: &str = "test-contract-integration";
    let _contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;

    // Create initial state - not used in this simplified test
    let _initial_state = test_utils::create_empty_todo_list();

    let gateway = ctx.node("gateway")?;
    let peer_node = ctx.node("peer-node")?;

    tracing::info!("Gateway data dir: {:?}", gateway.temp_dir_path);
    tracing::info!("Node data dir: {:?}", peer_node.temp_dir_path);

    // Connect to gateway websocket API
    let uri_gw = gateway.ws_url();
    let (stream_gw, _) = connect_async(&uri_gw).await?;
    let mut client_gw = WebApi::start(stream_gw);

    // Connect to node websocket API
    let uri_node = peer_node.ws_url();
    let (stream_node, _) = connect_async(&uri_node).await?;
    let _client_node = WebApi::start(stream_node);

    // First just test that we can query subscription info
    tracing::info!("Testing basic subscription query without any subscriptions");

    // Query subscription info from gateway
    tracing::info!("Querying subscription info from gateway");
    client_gw
        .send(ClientRequest::NodeQueries(
            freenet_stdlib::client_api::NodeQuery::SubscriptionInfo,
        ))
        .await?;

    // Wait for subscription info response
    let resp = timeout(Duration::from_secs(5), client_gw.recv()).await??;

    match resp {
        HostResponse::QueryResponse(QueryResponse::NetworkDebug(info)) => {
            tracing::info!("Gateway subscription info:");
            tracing::info!("  Connected peers: {:?}", info.connected_peers);
            tracing::info!("  Total subscriptions: {}", info.subscriptions.len());

            // Should be empty since we haven't subscribed to anything
            assert!(
                info.subscriptions.is_empty(),
                "Expected no subscriptions initially"
            );
            tracing::info!("Test passed - query subscription info works");
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::DelegateResponse { .. }
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => {
            bail!("Unexpected response: {:?}", other);
        }
    }

    Ok(())
}

#[freenet_test(
    precompile_contracts = ["test-contract-update-nochange"],
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_update_no_change_notification(ctx: &mut TestContext) -> TestResult {
    // Load test contract that properly handles NoChange
    const TEST_CONTRACT: &str = "test-contract-update-nochange";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state - a simple state that we can update
    #[derive(serde::Serialize, serde::Deserialize)]
    struct SimpleState {
        value: String,
        counter: u64,
    }

    let initial_state = SimpleState {
        value: "initial".to_string(),
        counter: 1,
    };
    let initial_state_bytes = serde_json::to_vec(&initial_state)?;
    let wrapped_state = WrappedState::from(initial_state_bytes);

    let peer_a = ctx.node("peer-a")?;
    let gateway = ctx.node("gateway")?;

    // Log data directories for debugging
    tracing::info!("Node A data dir: {:?}", peer_a.temp_dir_path);
    tracing::info!("Node B (gw) data dir: {:?}", gateway.temp_dir_path);

    // Connect to node A websocket API
    let uri = peer_a.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api_a = WebApi::start(stream);

    // Put contract with initial state
    make_put(
        &mut client_api_a,
        wrapped_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    // Wait for put response
    let resp = tokio::time::timeout(Duration::from_secs(30), client_api_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
        }
        Ok(Ok(other)) => {
            tracing::warn!("unexpected response while waiting for put: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Error receiving put response: {}", e);
        }
        Err(_) => {
            bail!("Timeout waiting for put response");
        }
    }

    // Now update with the EXACT SAME state (should trigger UpdateNoChange)
    tracing::info!("Sending UPDATE with identical state to trigger UpdateNoChange");
    make_update(&mut client_api_a, contract_key, wrapped_state.clone()).await?;

    // Wait for update response - THIS SHOULD NOT TIMEOUT
    let resp = tokio::time::timeout(Duration::from_secs(30), client_api_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key,
            summary: _,
        }))) => {
            assert_eq!(
                key, contract_key,
                "Contract key mismatch in UPDATE response"
            );
            tracing::info!("SUCCESS: Received UpdateResponse for no-change update");
        }
        Ok(Ok(other)) => {
            bail!("Unexpected response while waiting for update: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Error receiving update response: {}", e);
        }
        Err(_) => {
            // This is where the test will currently fail
            bail!(
                "TIMEOUT waiting for update response - UpdateNoChange bug: client not notified when update results in no state change"
            );
        }
    }

    Ok(())
}

/// Regression test for issue #2301: UPDATE broadcast NoChange false positive
///
/// This test verifies that when a node updates a contract, the update is properly
/// broadcast to other nodes that have cached the contract. Prior to the fix,
/// the change detection logic ran AFTER the local state was committed, causing
/// the comparison to always return NoChange and preventing any broadcast.
///
/// The test validates the fix by:
/// 1. Having peer-a PUT a contract
/// 2. Having gateway GET the contract (so it's cached on gateway)
/// 3. Having peer-a UPDATE the contract with new state
/// 4. Verifying that gateway's cached state is updated via broadcast
///
/// If the NoChange bug is present, gateway would still have the old state
/// because the UPDATE broadcast would be skipped.
// Test configuration values:
// - timeout_secs: 300s to account for slow CI environments and network propagation delays
// - startup_wait_secs: 30s timeout for health check (waits for WS + network join)
// - tokio_worker_threads: 4 to provide adequate concurrency for multi-node test
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    // Increased timeout for CI where 8 parallel tests compete for resources
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_update_broadcast_propagation_issue_2301(ctx: &mut TestContext) -> TestResult {
    // Load test contract
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state with empty todo list
    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_initial_state = WrappedState::from(initial_state);

    let peer_a = ctx.node("peer-a")?;
    let gateway = ctx.node("gateway")?;

    tracing::info!("Peer A data dir: {:?}", peer_a.temp_dir_path);
    tracing::info!("Gateway data dir: {:?}", gateway.temp_dir_path);

    // Connect to peer-a's websocket API
    let uri_peer_a = peer_a.ws_url();
    let (stream_a, _) = connect_async(&uri_peer_a).await?;
    let mut client_peer_a = WebApi::start(stream_a);

    // Connect to gateway's websocket API
    let uri_gateway = gateway.ws_url();
    let (stream_gw, _) = connect_async(&uri_gateway).await?;
    let mut client_gateway = WebApi::start(stream_gw);

    // Step 1: Peer-a puts the contract with initial state
    tracing::info!("Step 1: Peer-a putting contract with initial state");
    make_put(
        &mut client_peer_a,
        wrapped_initial_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    // Wait for put response from peer-a
    let resp = tokio::time::timeout(Duration::from_secs(120), client_peer_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
            tracing::info!("Peer-a: PUT successful for contract {}", key);
        }
        Ok(Ok(other)) => {
            bail!(
                "Peer-a: unexpected response while waiting for put: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Peer-a: Error receiving put response: {}", e);
        }
        Err(_) => {
            bail!("Peer-a: Timeout waiting for put response");
        }
    }

    // Step 2: Gateway gets the contract (this caches it on gateway)
    tracing::info!("Step 2: Gateway getting contract to cache it");
    make_get(&mut client_gateway, contract_key, true, false).await?;

    // Wait for get response on gateway
    // 120s to match PUT timeout — on slow CI runners, routing may not be fully populated
    let resp = tokio::time::timeout(Duration::from_secs(120), client_gateway.recv()).await;
    let initial_state_on_gateway: WrappedState = match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key,
            state,
            ..
        }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in GET response");
            tracing::info!("Gateway: GET successful, contract cached");
            state
        }
        Ok(Ok(other)) => {
            bail!(
                "Gateway: unexpected response while waiting for get: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Gateway: Error receiving get response: {}", e);
        }
        Err(_) => {
            bail!("Gateway: Timeout waiting for get response");
        }
    };

    // Step 3: Peer-a updates the contract with new state
    tracing::info!("Step 3: Peer-a updating contract with new state");

    // Create updated state (add a todo item)
    // Using expect() to fail fast if state is corrupted - this is a regression test,
    // so we want clear failure on any unexpected condition.
    let mut todo_list: test_utils::TodoList =
        serde_json::from_slice(wrapped_initial_state.as_ref())
            .expect("Failed to deserialize wrapped_initial_state as TodoList");
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "Issue 2301 regression test".to_string(),
        description: "This task should propagate to gateway via UPDATE broadcast".to_string(),
        completed: false,
        priority: 1,
    });
    let updated_bytes = serde_json::to_vec(&todo_list).unwrap();
    let wrapped_updated_state = WrappedState::from(updated_bytes);

    make_update(
        &mut client_peer_a,
        contract_key,
        wrapped_updated_state.clone(),
    )
    .await?;

    // Wait for update response on peer-a
    let resp = tokio::time::timeout(Duration::from_secs(30), client_peer_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key, ..
        }))) => {
            assert_eq!(
                key, contract_key,
                "Contract key mismatch in UPDATE response"
            );
            tracing::info!("Peer-a: UPDATE successful");
        }
        Ok(Ok(other)) => {
            bail!(
                "Peer-a: unexpected response while waiting for update: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Peer-a: Error receiving update response: {}", e);
        }
        Err(_) => {
            bail!("Peer-a: Timeout waiting for update response");
        }
    }

    // Step 4: Verify gateway received the update by polling GET
    //
    // Note: We poll GET instead of using subscription notifications because cross-node
    // subscription notifications have known reliability issues (see test_multiple_clients_subscription).
    // While polling doesn't prove the broadcast mechanism specifically, it verifies the end behavior
    // that this regression test cares about: gateway has the updated state.
    //
    // The key insight is that without the fix, the gateway would NEVER receive the update because
    // the broadcast would be skipped entirely due to the NoChange false positive.
    tracing::info!("Step 4: Verifying gateway received the update via polling GET");

    // Polling configuration
    const POLL_INTERVAL_SECS: u64 = 2; // Interval between GET requests
    const POLL_TIMEOUT_SECS: u64 = 30; // Maximum time to wait for update propagation

    let poll_start = std::time::Instant::now();
    let poll_timeout = Duration::from_secs(POLL_TIMEOUT_SECS);
    let mut gateway_received_update = false;

    while poll_start.elapsed() < poll_timeout {
        // Small delay between polls to avoid overwhelming the gateway
        tokio::time::sleep(Duration::from_secs(POLL_INTERVAL_SECS)).await;

        make_get(&mut client_gateway, contract_key, false, false).await?;

        let resp = tokio::time::timeout(Duration::from_secs(10), client_gateway.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                key,
                state,
                ..
            }))) => {
                assert_eq!(key, contract_key);

                // Check if the state has been updated
                if state.as_ref() != initial_state_on_gateway.as_ref() {
                    // State changed - verify it matches the expected updated state
                    let state_on_gateway: test_utils::TodoList =
                        serde_json::from_slice(state.as_ref())
                            .expect("Failed to deserialize gateway state");

                    if !state_on_gateway.tasks.is_empty()
                        && state_on_gateway.tasks[0].title == "Issue 2301 regression test"
                    {
                        tracing::info!(
                            "SUCCESS: Gateway received the UPDATE broadcast! State updated with {} task(s)",
                            state_on_gateway.tasks.len()
                        );
                        gateway_received_update = true;
                        break;
                    } else {
                        // State changed but doesn't match expected - log for debugging
                        tracing::warn!(
                            "Gateway state changed but did not match expected task. \
                             Tasks: {:?}, version: {}",
                            state_on_gateway.tasks,
                            state_on_gateway.version
                        );
                    }
                }
            }
            Ok(Ok(other)) => {
                tracing::warn!("Gateway poll: unexpected response: {:?}", other);
            }
            Ok(Err(e)) => {
                tracing::warn!("Gateway poll: error: {}", e);
            }
            Err(_) => {
                tracing::warn!("Gateway poll: timeout");
            }
        }

        tracing::debug!(
            "Gateway state not yet updated, polling... (elapsed: {:?})",
            poll_start.elapsed()
        );
    }

    // REGRESSION TEST: If the bug in issue #2301 is present, the UPDATE would not be
    // broadcast because change detection would return NoChange (false positive).
    // The fix ensures that in network mode, the state is not committed before the
    // network operation, allowing proper change detection and broadcasting.
    ensure!(
        gateway_received_update,
        "REGRESSION FAILURE (Issue #2301): Gateway did not receive UPDATE broadcast. \
         This indicates the NoChange false positive bug is present - the UPDATE was \
         not broadcast to other nodes because change detection incorrectly returned \
         NoChange after the local state was already committed."
    );

    tracing::info!(
        "Issue #2301 regression test passed: UPDATE broadcast propagation works correctly"
    );

    Ok(())
}

/// Regression test for issue #2326: Subscribe should complete locally when contract is cached,
/// even if remote peers exist that don't have the contract yet.
///
/// Before the fix, Subscribe would forward to a remote peer even when the contract was
/// cached locally. If that peer didn't have the contract, it would return subscribed=false,
/// causing the client to think subscription failed.
///
/// This test validates the real user scenario:
/// 1. Client does PUT (contract is cached locally)
/// 2. Client immediately does Subscribe (before propagation to other peers)
/// 3. Subscribe should succeed locally without network round-trip
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_put_then_immediate_subscribe_succeeds_locally_regression_2326(
    ctx: &mut TestContext,
) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let peer_a = ctx.node("peer-a")?;
    let ws_api_port = peer_a.ws_port;

    tracing::info!(
        "Regression test #2326: Testing PUT then immediate Subscribe on peer-a (ws_port: {})",
        ws_api_port
    );

    // Connect to peer-a's websocket API
    let uri = peer_a.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api = WebApi::start(stream);

    // Step 1: PUT with subscribe=false (like River room creation)
    tracing::info!("Step 1: PUT contract with subscribe=false");
    make_put(
        &mut client_api,
        wrapped_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    // Wait for PUT response
    let put_resp = tokio::time::timeout(Duration::from_secs(30), client_api.recv()).await;
    match put_resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            tracing::info!("PUT successful for contract: {}", key);
            assert_eq!(key, contract_key);
        }
        Ok(Ok(other)) => {
            bail!("Unexpected response while waiting for PUT: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Error receiving PUT response: {}", e);
        }
        Err(_) => {
            bail!("Timeout waiting for PUT response");
        }
    }

    // Step 2: IMMEDIATELY Subscribe (don't wait for propagation to gateway)
    // This is the critical part - the contract is local but gateway may not have it yet
    tracing::info!("Step 2: Immediately Subscribe (before propagation to gateway)");
    make_subscribe(&mut client_api, contract_key).await?;

    // Wait for Subscribe response (30s timeout for CI resilience)
    let sub_resp = tokio::time::timeout(Duration::from_secs(30), client_api.recv()).await;
    match sub_resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
            key,
            subscribed,
            ..
        }))) => {
            // REGRESSION CHECK: Before fix #2326, this would return subscribed=false
            // because Subscribe forwarded to gateway (which didn't have the contract yet)
            ensure!(
                subscribed,
                "REGRESSION FAILURE (Issue #2326): Subscribe returned subscribed=false. \
                 This indicates the bug is present - Subscribe forwarded to a remote peer \
                 instead of completing locally for a cached contract."
            );
            tracing::info!(
                "Subscribe successful for contract: {} (completed locally as expected)",
                key
            );
            assert_eq!(key, contract_key);
        }
        Ok(Ok(other)) => {
            bail!(
                "Unexpected response while waiting for Subscribe: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Error receiving Subscribe response: {}", e);
        }
        Err(_) => {
            bail!("Timeout waiting for Subscribe response");
        }
    }

    // Cleanup
    client_api
        .send(ClientRequest::Disconnect { cause: None })
        .await?;

    tracing::info!("Issue #2326 regression test passed: PUT then immediate Subscribe works");

    Ok(())
}

// NOTE: Removed test_subscription_tree_pruning, test_multiple_clients_prevent_premature_pruning,
// and test_subscription_pruning_sends_unsubscribed - these tested the old subscription tree model
// which was replaced with lease-based subscriptions in the 2026-01 refactor.

/// Regression test for GET NotFound response when no forwarding targets exist.
///
/// Previously, when a node received a GET request for a contract it doesn't have,
/// and had no other peers to forward the request to, it would silently drop the
/// request. The client would timeout after 60 seconds.
///
/// This test verifies that:
/// 1. GET for a non-existent contract returns NotFound quickly (< 30 seconds)
/// 2. The response is an explicit NotFound, not a timeout or generic error
///
/// Network topology:
/// - Gateway only (no connected peers)
///
/// When client requests a contract that doesn't exist:
/// 1. Gateway receives GET request from local client
/// 2. Gateway has no peers to forward to
/// 3. Gateway should immediately return NotFound to the client
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway"],
    timeout_secs = 60,
    startup_wait_secs = 5,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_get_notfound_no_forwarding_targets(ctx: &mut TestContext) -> TestResult {
    let gateway = ctx.node("gateway")?;

    tracing::info!("Gateway ws_port: {}", gateway.ws_port);

    // Give time for gateway to start
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Connect to gateway's websocket API
    let uri = gateway.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api = WebApi::start(stream);

    // Create a contract instance ID that definitely doesn't exist
    // Use a deterministic pattern that won't match any real contract
    let nonexistent_instance_id = ContractInstanceId::new([0xDE; 32]);

    tracing::info!(
        "Requesting non-existent contract: {}",
        nonexistent_instance_id
    );

    // Request the non-existent contract
    let get_request = ClientRequest::ContractOp(freenet_stdlib::client_api::ContractRequest::Get {
        key: nonexistent_instance_id,
        return_contract_code: true,
        subscribe: false,
        blocking_subscribe: false,
    });
    client_api.send(get_request).await?;

    // The key assertion: we should get NotFound QUICKLY (< 30 seconds)
    // NOT a 60+ second timeout
    let start = std::time::Instant::now();
    let resp = tokio::time::timeout(Duration::from_secs(30), client_api.recv()).await;
    let elapsed = start.elapsed();

    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::NotFound { instance_id }))) => {
            tracing::info!(
                "✓ Received NotFound response in {:?} for instance_id: {:?}",
                elapsed,
                instance_id
            );
            assert_eq!(
                instance_id, nonexistent_instance_id,
                "NotFound should be for the requested instance_id"
            );
            // Verify it was fast (not a timeout)
            assert!(
                elapsed < Duration::from_secs(20),
                "NotFound should be returned quickly, not after timeout. Took {:?}",
                elapsed
            );
        }
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse { key, .. }))) => {
            bail!(
                "Unexpectedly found contract {:?} - test assumes it doesn't exist",
                key
            );
        }
        Ok(Ok(other)) => {
            bail!("Unexpected response type: {:?} (expected NotFound)", other);
        }
        Ok(Err(e)) => {
            // An error is also acceptable if it's fast - the key is we don't timeout
            // "No ring connections found" is returned when gateway has no peers
            let err_str = e.to_string();
            if err_str.contains("no ring connections")
                || err_str.contains("No ring connections")
                || err_str.contains("not found")
            {
                tracing::info!(
                    "✓ Received fast error response in {:?}: {}",
                    elapsed,
                    err_str
                );
                assert!(
                    elapsed < Duration::from_secs(20),
                    "Error should be returned quickly, not after timeout. Took {:?}",
                    elapsed
                );
            } else {
                bail!(
                    "Unexpected error: {} (expected NotFound or network error)",
                    e
                );
            }
        }
        Err(_) => {
            bail!(
                "Timeout after 30 seconds waiting for NotFound response. \
                 This is the bug: GET should return NotFound immediately, \
                 not timeout waiting for a response that never comes."
            );
        }
    }

    tracing::info!("Test PASSED: GET for non-existent contract fails quickly (not timeout)");
    Ok(())
}

/// Regression test for PUT→UPDATE propagation bug.
///
/// When a PUT arrives at a node that's subscribed to the contract, and the
/// contract's summarize function accepts the incoming state as-is (e.g., "newer
/// version wins"), the PUT should trigger an UPDATE to notify other subscribers.
///
/// Previously, the code compared merged_value with the PUT input value:
///   `state_changed = merged_value != value`
/// This failed to detect changes when summarize returns the input unchanged,
/// because merged_value == value even though the STORED state changed.
///
/// The fix compares old stored state with new stored state instead.
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_put_triggers_update_for_subscribers(ctx: &mut TestContext) -> TestResult {
    // Load test contract
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Create initial state (version 1)
    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_initial_state = WrappedState::from(initial_state.clone());

    let peer_a = ctx.node("peer-a")?;
    let gateway = ctx.node("gateway")?;

    tracing::info!("Peer A data dir: {:?}", peer_a.temp_dir_path);
    tracing::info!("Gateway data dir: {:?}", gateway.temp_dir_path);

    // Connect to peer-a's websocket API
    let uri_peer_a = peer_a.ws_url();
    let (stream_a, _) = connect_async(&uri_peer_a).await?;
    let mut client_peer_a = WebApi::start(stream_a);

    // Connect to gateway's websocket API
    let uri_gateway = gateway.ws_url();
    let (stream_gw, _) = connect_async(&uri_gateway).await?;
    let mut client_gateway = WebApi::start(stream_gw);

    // Step 1: Peer-a puts the contract with initial state
    tracing::info!("Step 1: Peer-a putting contract with initial state (version 1)");
    make_put(
        &mut client_peer_a,
        wrapped_initial_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    // Wait for put response from peer-a
    let resp = tokio::time::timeout(Duration::from_secs(120), client_peer_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
            tracing::info!("Peer-a: Initial PUT successful for contract {}", key);
        }
        Ok(Ok(other)) => {
            bail!(
                "Peer-a: unexpected response while waiting for put: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Peer-a: Error receiving put response: {}", e);
        }
        Err(_) => {
            bail!("Peer-a: Timeout waiting for put response");
        }
    }

    // Step 2: Gateway gets the contract (this caches it on gateway)
    tracing::info!("Step 2: Gateway getting contract to cache it");
    make_get(&mut client_gateway, contract_key, true, false).await?;

    // Wait for get response on gateway
    // 120s to match PUT timeout — on slow CI runners, routing may not be fully populated
    let resp = tokio::time::timeout(Duration::from_secs(120), client_gateway.recv()).await;
    let initial_state_on_gateway: WrappedState = match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key,
            state,
            ..
        }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in GET response");
            tracing::info!("Gateway: GET successful, contract cached");
            state
        }
        Ok(Ok(other)) => {
            bail!(
                "Gateway: unexpected response while waiting for get: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Gateway: Error receiving get response: {}", e);
        }
        Err(_) => {
            bail!("Gateway: Timeout waiting for get response");
        }
    };

    // Step 3: Gateway subscribes to the contract
    tracing::info!("Step 3: Gateway subscribing to contract");
    make_subscribe(&mut client_gateway, contract_key).await?;

    // Wait for subscribe response
    let resp = tokio::time::timeout(Duration::from_secs(30), client_gateway.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
            key, ..
        }))) => {
            assert_eq!(
                key, contract_key,
                "Contract key mismatch in SUBSCRIBE response"
            );
            tracing::info!("Gateway: SUBSCRIBE successful for contract {}", key);
        }
        Ok(Ok(other)) => {
            bail!(
                "Gateway: unexpected response while waiting for subscribe: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Gateway: Error receiving subscribe response: {}", e);
        }
        Err(_) => {
            bail!("Gateway: Timeout waiting for subscribe response");
        }
    }

    // Give subscription time to propagate
    tokio::time::sleep(Duration::from_secs(2)).await;

    // Step 4: Peer-a PUTs an updated version of the contract
    // This is the key step - PUT (not UPDATE) should trigger UPDATE propagation
    // to subscribers when the stored state changes.
    tracing::info!("Step 4: Peer-a putting UPDATED contract state (version 2)");

    // Create updated state (add a todo item to simulate version 2)
    let mut todo_list: test_utils::TodoList =
        serde_json::from_slice(initial_state_on_gateway.as_ref())
            .expect("Failed to deserialize initial state as TodoList");
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "PUT→UPDATE regression test".to_string(),
        description: "This task should propagate to gateway when PUT triggers UPDATE".to_string(),
        completed: false,
        priority: 1,
    });
    let updated_bytes = serde_json::to_vec(&todo_list).unwrap();
    let wrapped_updated_state = WrappedState::from(updated_bytes);

    // PUT the updated state (not UPDATE - that's intentional!)
    make_put(
        &mut client_peer_a,
        wrapped_updated_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    // Wait for put response from peer-a
    let resp = tokio::time::timeout(Duration::from_secs(120), client_peer_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(
                key, contract_key,
                "Contract key mismatch in second PUT response"
            );
            tracing::info!("Peer-a: Second PUT successful for contract {}", key);
        }
        Ok(Ok(other)) => {
            bail!(
                "Peer-a: unexpected response while waiting for second put: {:?}",
                other
            );
        }
        Ok(Err(e)) => {
            bail!("Peer-a: Error receiving second put response: {}", e);
        }
        Err(_) => {
            bail!("Peer-a: Timeout waiting for second put response");
        }
    }

    // Step 5: Gateway should receive an UPDATE notification because it's subscribed
    // and the PUT should have triggered UPDATE propagation.
    tracing::info!("Step 5: Waiting for UPDATE notification on gateway (subscribed)");

    // Poll for update via GET since subscription notifications can be unreliable
    const POLL_INTERVAL_SECS: u64 = 2;
    const POLL_TIMEOUT_SECS: u64 = 30;

    let poll_start = std::time::Instant::now();
    let poll_timeout = Duration::from_secs(POLL_TIMEOUT_SECS);
    let mut gateway_received_update = false;

    while poll_start.elapsed() < poll_timeout {
        tokio::time::sleep(Duration::from_secs(POLL_INTERVAL_SECS)).await;

        make_get(&mut client_gateway, contract_key, false, false).await?;

        let resp = tokio::time::timeout(Duration::from_secs(10), client_gateway.recv()).await;
        match resp {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                key,
                state,
                ..
            }))) => {
                assert_eq!(key, contract_key);

                // Check if the state has been updated
                if state.as_ref() != initial_state_on_gateway.as_ref() {
                    let state_on_gateway: test_utils::TodoList =
                        serde_json::from_slice(state.as_ref())
                            .expect("Failed to deserialize gateway state");

                    if !state_on_gateway.tasks.is_empty()
                        && state_on_gateway.tasks[0].title == "PUT→UPDATE regression test"
                    {
                        tracing::info!(
                            "SUCCESS: Gateway received the UPDATE triggered by PUT! \
                             State updated with {} task(s)",
                            state_on_gateway.tasks.len()
                        );
                        gateway_received_update = true;
                        break;
                    }
                }
            }
            Ok(Ok(other)) => {
                tracing::warn!("Gateway poll: unexpected response: {:?}", other);
            }
            Ok(Err(e)) => {
                tracing::warn!("Gateway poll: error: {}", e);
            }
            Err(_) => {
                tracing::warn!("Gateway poll: timeout");
            }
        }

        tracing::debug!(
            "Gateway state not yet updated, polling... (elapsed: {:?})",
            poll_start.elapsed()
        );
    }

    // REGRESSION TEST: If the PUT→UPDATE conversion bug is present, the gateway
    // won't receive the update because PUT didn't trigger UPDATE propagation.
    // The bug was that `state_changed = merged_value != value` returned false
    // when summarize accepts the incoming state as-is, even though the STORED
    // state actually changed.
    ensure!(
        gateway_received_update,
        "REGRESSION FAILURE (PUT→UPDATE propagation): Gateway did not receive UPDATE \
         triggered by PUT. This indicates the bug is present: PUT on a subscribed \
         contract is not triggering UPDATE propagation when the contract's summarize \
         function accepts the incoming state as-is (merged_value == value)."
    );

    tracing::info!(
        "PUT→UPDATE propagation regression test passed: \
         PUT correctly triggers UPDATE for subscribers"
    );

    Ok(())
}

// ============ Delegate Contract Capability Tests ============

/// Commands matching test-delegate-capabilities DelegateCommand enum.
/// Must stay in sync with tests/test-delegate-capabilities/src/lib.rs.
#[derive(Debug, Serialize, Deserialize)]
enum DelegateCommand {
    GetContractState {
        contract_id: ContractInstanceId,
    },
    GetMultipleContractStates {
        contract_ids: Vec<ContractInstanceId>,
    },
    GetContractWithEcho {
        contract_id: ContractInstanceId,
        echo_message: String,
    },
    PutContractState {
        contract: ContractContainer,
        state: Vec<u8>,
    },
    UpdateContractState {
        contract_id: ContractInstanceId,
        state: Vec<u8>,
    },
    SubscribeContract {
        contract_id: ContractInstanceId,
    },
}

/// Responses matching test-delegate-capabilities DelegateResponse enum.
/// Must stay in sync with tests/test-delegate-capabilities/src/lib.rs.
#[derive(Debug, Serialize, Deserialize)]
enum DelegateCommandResponse {
    ContractState {
        contract_id: ContractInstanceId,
        state: Option<Vec<u8>>,
    },
    MultipleContractStates {
        results: Vec<(ContractInstanceId, Option<Vec<u8>>)>,
    },
    Echo {
        message: String,
    },
    ContractPutResult {
        contract_id: ContractInstanceId,
        success: bool,
        error: Option<String>,
    },
    ContractUpdateResult {
        contract_id: ContractInstanceId,
        success: bool,
        error: Option<String>,
    },
    ContractSubscribeResult {
        contract_id: ContractInstanceId,
        success: bool,
        error: Option<String>,
    },
    ContractNotificationReceived {
        contract_id: ContractInstanceId,
        new_state: Vec<u8>,
    },
    Error {
        message: String,
    },
}

/// E2E test: delegate issues PUT and UPDATE to a real contract via the WASM runtime.
///
/// Verifies the full delegate->contract capability pipeline:
/// 1. Register a real WASM delegate (test-delegate-capabilities)
/// 2. The delegate issues a PutContractRequest for a real WASM contract (test-contract-integration)
/// 3. The runtime processes the PUT via upsert_contract_state (with BroadcastStateChange)
/// 4. A direct GET confirms the contract state was stored
/// 5. The delegate issues an UpdateContractRequest with new state
/// 6. A direct GET confirms the updated state
#[freenet_test(
    precompile_delegates = ["test-delegate-capabilities"],
    health_check_readiness = true,
    nodes = ["gateway"],
    timeout_secs = 300,
    startup_wait_secs = 20,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_delegate_contract_put_and_update(ctx: &mut TestContext) -> TestResult {
    const TEST_DELEGATE: &str = "test-delegate-capabilities";
    const TEST_CONTRACT: &str = "test-contract-integration";

    // Load WASM modules
    let contract = load_contract(TEST_CONTRACT, Parameters::from(vec![]))?;
    let contract_key = contract.key();
    let delegate = load_delegate(TEST_DELEGATE, Parameters::from(vec![]))?;
    let delegate_key = delegate.key().clone();

    let gateway = ctx.node("gateway")?;

    tokio::time::sleep(Duration::from_secs(3)).await;

    // Connect to gateway WebSocket
    let uri = gateway.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client = WebApi::start(stream);

    // Step 1: Register the delegate
    tracing::info!("Step 1: Registering delegate");
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate {
                delegate: delegate.clone(),
                cipher: TEST_DELEGATE_CIPHER,
                nonce: TEST_DELEGATE_NONCE,
            },
        ))
        .await?;

    let resp = timeout(Duration::from_secs(30), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, .. } => {
            ensure!(key == delegate_key, "Delegate key mismatch on register");
            tracing::info!("Delegate registered: {key}");
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected register response: {:?}", other),
    }

    // Step 2: PUT contract via delegate
    let initial_state = test_utils::create_empty_todo_list();
    tracing::info!("Step 2: Delegate PUT contract (empty todo list)");

    let _app_id = ContractInstanceId::new([42u8; 32]);
    let put_cmd = DelegateCommand::PutContractState {
        contract: contract.clone(),
        state: initial_state.clone(),
    };
    let put_payload = bincode::serialize(&put_cmd)?;
    let app_msg = ApplicationMessage::new(put_payload);

    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: Parameters::from(vec![]),
                inbound: vec![InboundDelegateMsg::ApplicationMessage(app_msg)],
            },
        ))
        .await?;

    // Wait for delegate response (the response includes PutContractResponse routed back)
    let resp = timeout(Duration::from_secs(60), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, values } => {
            ensure!(key == delegate_key, "Delegate key mismatch on PUT response");
            tracing::info!("Delegate PUT response: {} outbound messages", values.len());

            // Find the ApplicationMessage containing ContractPutResult
            let put_result = values
                .iter()
                .find_map(|v| {
                    if let OutboundDelegateMsg::ApplicationMessage(msg) = v {
                        bincode::deserialize::<DelegateCommandResponse>(&msg.payload).ok()
                    } else {
                        None
                    }
                })
                .ok_or_else(|| anyhow::anyhow!("No ApplicationMessage in delegate PUT response"))?;

            match put_result {
                DelegateCommandResponse::ContractPutResult { success, error, .. } => {
                    ensure!(
                        success,
                        "Delegate PUT failed: {}",
                        error.unwrap_or_default()
                    );
                    tracing::info!("Delegate PUT succeeded");
                }
                other @ DelegateCommandResponse::ContractState { .. }
                | other @ DelegateCommandResponse::MultipleContractStates { .. }
                | other @ DelegateCommandResponse::Echo { .. }
                | other @ DelegateCommandResponse::ContractUpdateResult { .. }
                | other @ DelegateCommandResponse::ContractSubscribeResult { .. }
                | other @ DelegateCommandResponse::ContractNotificationReceived { .. }
                | other @ DelegateCommandResponse::Error { .. } => {
                    bail!("Expected ContractPutResult, got {:?}", other)
                }
            }
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected delegate PUT response: {:?}", other),
    }

    // Step 3: Verify contract state via direct GET
    tracing::info!("Step 3: Direct GET to verify PUT state");
    make_get(&mut client, contract_key, true, false).await?;

    let resp = timeout(Duration::from_secs(30), client.recv()).await??;
    match resp {
        HostResponse::ContractResponse(ContractResponse::GetResponse {
            state, contract, ..
        }) => {
            ensure!(contract.is_some(), "GET should return contract code");
            let stored: test_utils::TodoList = serde_json::from_slice(state.as_ref())?;
            ensure!(
                stored.tasks.is_empty(),
                "Initial state should be empty todo list, got {} tasks",
                stored.tasks.len()
            );
            tracing::info!(
                "GET confirmed: empty todo list stored (version {})",
                stored.version
            );
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::DelegateResponse { .. }
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected GET response: {:?}", other),
    }

    // Step 4: UPDATE contract via delegate (add a task)
    tracing::info!("Step 4: Delegate UPDATE contract (add a task)");
    let updated_state = test_utils::create_todo_list_with_item("Delegate E2E test task");
    let contract_instance_id = *contract_key.id();

    let update_cmd = DelegateCommand::UpdateContractState {
        contract_id: contract_instance_id,
        state: updated_state.clone(),
    };
    let update_payload = bincode::serialize(&update_cmd)?;
    let update_msg = ApplicationMessage::new(update_payload);

    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: Parameters::from(vec![]),
                inbound: vec![InboundDelegateMsg::ApplicationMessage(update_msg)],
            },
        ))
        .await?;

    let resp = timeout(Duration::from_secs(60), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, values } => {
            ensure!(
                key == delegate_key,
                "Delegate key mismatch on UPDATE response"
            );
            tracing::info!(
                "Delegate UPDATE response: {} outbound messages",
                values.len()
            );

            let update_result = values
                .iter()
                .find_map(|v| {
                    if let OutboundDelegateMsg::ApplicationMessage(msg) = v {
                        bincode::deserialize::<DelegateCommandResponse>(&msg.payload).ok()
                    } else {
                        None
                    }
                })
                .ok_or_else(|| {
                    anyhow::anyhow!("No ApplicationMessage in delegate UPDATE response")
                })?;

            match update_result {
                DelegateCommandResponse::ContractUpdateResult { success, error, .. } => {
                    ensure!(
                        success,
                        "Delegate UPDATE failed: {}",
                        error.unwrap_or_default()
                    );
                    tracing::info!("Delegate UPDATE succeeded");
                }
                other @ DelegateCommandResponse::ContractState { .. }
                | other @ DelegateCommandResponse::MultipleContractStates { .. }
                | other @ DelegateCommandResponse::Echo { .. }
                | other @ DelegateCommandResponse::ContractPutResult { .. }
                | other @ DelegateCommandResponse::ContractSubscribeResult { .. }
                | other @ DelegateCommandResponse::ContractNotificationReceived { .. }
                | other @ DelegateCommandResponse::Error { .. } => {
                    bail!("Expected ContractUpdateResult, got {:?}", other)
                }
            }
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected delegate UPDATE response: {:?}", other),
    }

    // Step 5: Verify updated state via direct GET
    tracing::info!("Step 5: Direct GET to verify UPDATE state");
    make_get(&mut client, contract_key, false, false).await?;

    let resp = timeout(Duration::from_secs(30), client.recv()).await??;
    match resp {
        HostResponse::ContractResponse(ContractResponse::GetResponse { state, .. }) => {
            let stored: test_utils::TodoList = serde_json::from_slice(state.as_ref())?;
            ensure!(
                stored.tasks.len() == 1,
                "Updated state should have 1 task, got {}",
                stored.tasks.len()
            );
            ensure!(
                stored.tasks[0].title == "Delegate E2E test task",
                "Task title mismatch: {}",
                stored.tasks[0].title
            );
            tracing::info!(
                "GET confirmed: 1 task stored (version {}), title: {}",
                stored.version,
                stored.tasks[0].title
            );
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::DelegateResponse { .. }
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected GET response after UPDATE: {:?}", other),
    }

    tracing::info!("Delegate contract PUT and UPDATE E2E test passed");
    Ok(())
}

/// E2E test for #5488: an UPDATE to a contract a delegate subscribed to runs
/// that delegate, and the delegate's output reaches the app that subscribed.
///
/// **What was uncovered.** The notification path has three legs and no test
/// crossed all three. `RuntimePool` hands every executor the notification
/// sender (three sites in `pool.rs`: the first executor, the ones built in the
/// loop, and a replacement after a worker is rebuilt); the executor's
/// post-commit fan-out looks up the contract's delegate subscribers and
/// enqueues one notification each (`send_delegate_contract_notifications`); and
/// the contract loop takes the receiver and runs the delegate for each
/// (`handle_delegate_notification`). An executor built without the sender
/// returns from the fan-out silently, so losing any one of those wiring sites
/// turns the path into a no-op on the executors it built, with no error
/// anywhere. This test guards only the first of the three: `pop_executor` hands
/// out the first free slot, so a sequential single-node run always lands on
/// slot 0. The loop-built and replacement sites are pinned by
/// `pool_executors_share_fast_path_caches_and_notification_sender` in `pool.rs`.
/// `test_delegate_subscribe_reaches_the_network_for_an_unseen_contract` covers
/// the subscribe being accepted, not notifications then flowing. This is that
/// second half.
///
/// **Why the notification is observable on this socket.** A notification-driven
/// delegate run has no originating client request to answer, so
/// `route_notification_outbound` fans the run's residual `ApplicationMessage`s
/// out through `delegate_app_registry` instead. This client is in that
/// registry: an app registers by talking to a delegate over a connection that
/// carries a notification channel, which any `ApplicationMessages` request
/// does (`client_events.rs`), so the `SubscribeContract` command in step 3 both
/// creates the subscription and registers the socket that observes it. Only a
/// local (loopback) registration receives delegate output, which the test
/// harness's connection is. What
/// arrives is a `DelegateResponse` holding exactly one value, because
/// `route_notification_outbound` builds one response per `ApplicationMessage`.
///
/// **Isolation from the rest of this binary.** Delegate subscriptions are a
/// process-global registry keyed by contract instance id, and the app registry
/// is keyed by delegate key; both are shared by every node in the test binary,
/// and only plain `cargo test` can see interference through them (nextest's
/// process-per-test hides it). So this test gives both its contract and its
/// delegate parameters that no other test uses, which makes its instance id and
/// its delegate key its own: nothing else here can update the contract it
/// subscribed to, and its notification cannot land on another test's delegate
/// socket. Step 5 still matches on the notification's `contract_id` rather than
/// accepting the first one to arrive, because that check is free and does not
/// depend on the paragraph above staying true.
///
/// **If this test fails, which leg broke.** Step 3 failing means the
/// subscription was never created, so steps 4 and 5 would be vacuous. Step 5
/// timing out after step 3 passed and the `UpdateResponse` arrived means the
/// commit happened and the notification did not: that is the path this test
/// exists to watch, and it is the shape a lost first-executor wiring site in
/// `pool.rs` produces.
#[freenet_test(
    precompile_delegates = ["test-delegate-capabilities"],
    health_check_readiness = true,
    nodes = ["gateway"],
    timeout_secs = 300,
    startup_wait_secs = 20,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_delegate_is_notified_when_a_subscribed_contract_updates(
    ctx: &mut TestContext,
) -> TestResult {
    const TEST_DELEGATE: &str = "test-delegate-capabilities";
    const TEST_CONTRACT: &str = "test-contract-integration";
    // Parameters nobody else in this binary uses, per "Isolation" above.
    const TEST_PARAMS: &[u8] = b"5488-delegate-notification";

    let contract = load_contract(TEST_CONTRACT, Parameters::from(TEST_PARAMS.to_vec()))?;
    let contract_key = contract.key();
    let contract_id = *contract_key.id();
    let delegate_params = Parameters::from(TEST_PARAMS.to_vec());
    let delegate = load_delegate(TEST_DELEGATE, delegate_params.clone())?;
    let delegate_key = delegate.key().clone();

    let gateway = ctx.node("gateway")?;
    tokio::time::sleep(Duration::from_secs(3)).await;

    let uri = gateway.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client = WebApi::start(stream);

    // Step 1: register the delegate.
    tracing::info!("Step 1: registering delegate");
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate {
                delegate: delegate.clone(),
                cipher: TEST_DELEGATE_CIPHER,
                nonce: TEST_DELEGATE_NONCE,
            },
        ))
        .await?;
    match timeout(Duration::from_secs(30), client.recv()).await?? {
        HostResponse::DelegateResponse { key, .. } => {
            ensure!(key == delegate_key, "delegate key mismatch on register");
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other @ HostResponse::StreamChunk { .. }
        | other @ HostResponse::StreamHeader { .. }
        | other => bail!("unexpected register response: {other:?}"),
    }

    // Step 2: PUT the contract from the client side, so the delegate subscribes
    // to state it did not write itself.
    tracing::info!("Step 2: client PUT of the contract");
    let initial_state = WrappedState::from(test_utils::create_empty_todo_list());
    make_put(&mut client, initial_state, contract.clone(), false).await?;
    loop {
        match timeout(Duration::from_secs(60), client.recv()).await?? {
            HostResponse::ContractResponse(ContractResponse::PutResponse { key }) => {
                ensure!(key == contract_key, "PUT answered for another contract");
                break;
            }
            other @ HostResponse::ContractResponse(_)
            | other @ HostResponse::DelegateResponse { .. }
            | other @ HostResponse::QueryResponse(_)
            | other @ HostResponse::Ok
            | other @ HostResponse::StreamChunk { .. }
            | other @ HostResponse::StreamHeader { .. }
            | other => {
                tracing::debug!("ignored while awaiting PutResponse: {other:?}")
            }
        }
    }

    // Step 3: the delegate subscribes. Sending this as an ApplicationMessages
    // request is also what registers this socket as an app of the delegate, so
    // step 5 has somewhere to be delivered.
    tracing::info!("Step 3: delegate subscribes to the contract");
    let subscribe_cmd = DelegateCommand::SubscribeContract { contract_id };
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: delegate_params.clone(),
                inbound: vec![InboundDelegateMsg::ApplicationMessage(
                    ApplicationMessage::new(bincode::serialize(&subscribe_cmd)?),
                )],
            },
        ))
        .await?;
    match timeout(Duration::from_secs(60), client.recv()).await?? {
        HostResponse::DelegateResponse { key, values } => {
            ensure!(key == delegate_key, "delegate key mismatch on subscribe");
            let response = values
                .iter()
                .find_map(|v| {
                    if let OutboundDelegateMsg::ApplicationMessage(msg) = v {
                        bincode::deserialize::<DelegateCommandResponse>(&msg.payload).ok()
                    } else {
                        None
                    }
                })
                .ok_or_else(|| {
                    anyhow::anyhow!("no ApplicationMessage in the delegate subscribe response")
                })?;
            match response {
                DelegateCommandResponse::ContractSubscribeResult { success, error, .. } => {
                    ensure!(
                        success,
                        "delegate SUBSCRIBE failed, so steps 4 and 5 would prove nothing: {}",
                        error.unwrap_or_default()
                    );
                }
                other @ DelegateCommandResponse::ContractState { .. }
                | other @ DelegateCommandResponse::MultipleContractStates { .. }
                | other @ DelegateCommandResponse::Echo { .. }
                | other @ DelegateCommandResponse::ContractPutResult { .. }
                | other @ DelegateCommandResponse::ContractUpdateResult { .. }
                | other @ DelegateCommandResponse::ContractNotificationReceived { .. }
                | other @ DelegateCommandResponse::Error { .. } => {
                    bail!("expected ContractSubscribeResult, got {other:?}")
                }
            }
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other @ HostResponse::StreamChunk { .. }
        | other @ HostResponse::StreamHeader { .. }
        | other => bail!("unexpected subscribe response: {other:?}"),
    }

    // Step 4: update the contract from the client side. This is the commit the
    // delegate must hear about, and it reaches the fan-out through the ordinary
    // UPDATE path rather than through anything delegate-specific.
    tracing::info!("Step 4: client UPDATE of the subscribed contract");
    let updated_bytes = test_utils::create_todo_list_with_item("notification for #5488");
    make_update(
        &mut client,
        contract_key,
        WrappedState::from(updated_bytes.clone()),
    )
    .await?;

    // Step 5: the notification. The UpdateResponse and the notification are two
    // independent arrivals on one socket with no guaranteed order, so receive
    // until the notification shows up and record whether the commit was
    // acknowledged, which is what distinguishes "the update never happened" from
    // "the update happened and nothing was notified".
    tracing::info!("Step 5: awaiting the delegate's contract notification");
    let mut update_acknowledged = false;
    let notified_state = loop {
        let next = match timeout(Duration::from_secs(60), client.recv()).await {
            Ok(res) => res?,
            Err(_) => bail!(
                "no ContractNotificationReceived within 60s of the UPDATE \
                 (update_acknowledged={update_acknowledged}). With the subscribe \
                 confirmed in step 3, an acknowledged update and no notification \
                 means the commit did not reach the delegate: the executor's \
                 notification sender is unwired, the fan-out found no subscriber, \
                 the contract loop never ran the delegate, or its output was not \
                 routed to this socket through the app registry"
            ),
        };
        match next {
            HostResponse::ContractResponse(ContractResponse::UpdateResponse { key, .. }) => {
                ensure!(key == contract_key, "UPDATE answered for another contract");
                update_acknowledged = true;
            }
            HostResponse::DelegateResponse { key, values } => {
                ensure!(
                    key == delegate_key,
                    "a notification arrived for delegate {key}, which is not this \
                     test's delegate"
                );
                ensure!(
                    values.len() == 1,
                    "route_notification_outbound builds one response per \
                     ApplicationMessage, so a notification carries exactly one \
                     value; got {}",
                    values.len()
                );
                let Some(OutboundDelegateMsg::ApplicationMessage(msg)) = values.first() else {
                    bail!("notification carried something other than an ApplicationMessage");
                };
                match bincode::deserialize::<DelegateCommandResponse>(&msg.payload)? {
                    DelegateCommandResponse::ContractNotificationReceived {
                        contract_id: notified_id,
                        new_state,
                    } => {
                        ensure!(
                            notified_id == contract_id,
                            "notification for contract {notified_id}, expected \
                             {contract_id}"
                        );
                        break new_state;
                    }
                    other @ DelegateCommandResponse::ContractState { .. }
                    | other @ DelegateCommandResponse::MultipleContractStates { .. }
                    | other @ DelegateCommandResponse::Echo { .. }
                    | other @ DelegateCommandResponse::ContractPutResult { .. }
                    | other @ DelegateCommandResponse::ContractUpdateResult { .. }
                    | other @ DelegateCommandResponse::ContractSubscribeResult { .. }
                    | other @ DelegateCommandResponse::Error { .. } => {
                        bail!("expected ContractNotificationReceived, got {other:?}")
                    }
                }
            }
            other @ HostResponse::ContractResponse(_)
            | other @ HostResponse::QueryResponse(_)
            | other @ HostResponse::Ok
            | other @ HostResponse::StreamChunk { .. }
            | other @ HostResponse::StreamHeader { .. }
            | other => {
                tracing::debug!("ignored while awaiting the notification: {other:?}")
            }
        }
    };

    // The delegate is handed the committed state, so what it reports back must
    // be the state the UPDATE installed. Asserting the bytes is what makes this
    // a test of the notification's CONTENT and not just of its arrival.
    let notified: test_utils::TodoList = serde_json::from_slice(&notified_state)?;
    ensure!(
        notified.tasks.len() == 1 && notified.tasks[0].title == "notification for #5488",
        "the notified state is not the state the UPDATE installed: {notified:?}"
    );
    ensure!(
        notified_state == updated_bytes,
        "the notified state differs from the state the UPDATE installed"
    );

    tracing::info!("Delegate contract notification E2E test passed");
    Ok(())
}

/// E2E test: delegate issues GET to retrieve a contract's state.
///
/// This test verifies:
/// 1. PUT a contract directly via the client API
/// 2. Register a delegate
/// 3. The delegate issues a GetContractRequest
/// 4. The runtime fetches the state and sends GetContractResponse back to the delegate
/// 5. The delegate wraps the result as an ApplicationMessage
#[freenet_test(
    precompile_delegates = ["test-delegate-capabilities"],
    health_check_readiness = true,
    nodes = ["gateway"],
    timeout_secs = 300,
    startup_wait_secs = 20,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_delegate_contract_get(ctx: &mut TestContext) -> TestResult {
    const TEST_DELEGATE: &str = "test-delegate-capabilities";
    const TEST_CONTRACT: &str = "test-contract-integration";

    let contract = load_contract(TEST_CONTRACT, Parameters::from(vec![]))?;
    let contract_key = contract.key();
    let delegate = load_delegate(TEST_DELEGATE, Parameters::from(vec![]))?;
    let delegate_key = delegate.key().clone();

    let gateway = ctx.node("gateway")?;

    tokio::time::sleep(Duration::from_secs(3)).await;

    let uri = gateway.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client = WebApi::start(stream);

    // Step 1: PUT contract directly so state exists in the store
    let initial_state = test_utils::create_todo_list_with_item("Pre-existing task");
    tracing::info!("Step 1: Direct PUT of contract with initial state");
    make_put(
        &mut client,
        WrappedState::from(initial_state.clone()),
        contract.clone(),
        false,
    )
    .await?;

    let resp = timeout(Duration::from_secs(30), client.recv()).await??;
    match resp {
        HostResponse::ContractResponse(ContractResponse::PutResponse { key }) => {
            ensure!(key == contract_key, "PUT key mismatch");
            tracing::info!("Direct PUT succeeded");
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::DelegateResponse { .. }
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected PUT response: {:?}", other),
    }

    // Step 2: Register delegate
    tracing::info!("Step 2: Registering delegate");
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate {
                delegate: delegate.clone(),
                cipher: TEST_DELEGATE_CIPHER,
                nonce: TEST_DELEGATE_NONCE,
            },
        ))
        .await?;

    let resp = timeout(Duration::from_secs(30), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, .. } => {
            ensure!(key == delegate_key, "Delegate key mismatch on register");
            tracing::info!("Delegate registered");
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected register response: {:?}", other),
    }

    // Step 3: GET contract via delegate
    tracing::info!("Step 3: Delegate GET contract state");
    let contract_instance_id = *contract_key.id();
    let _app_id = ContractInstanceId::new([42u8; 32]);

    let get_cmd = DelegateCommand::GetContractState {
        contract_id: contract_instance_id,
    };
    let get_payload = bincode::serialize(&get_cmd)?;
    let get_msg = ApplicationMessage::new(get_payload);

    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: Parameters::from(vec![]),
                inbound: vec![InboundDelegateMsg::ApplicationMessage(get_msg)],
            },
        ))
        .await?;

    let resp = timeout(Duration::from_secs(60), client.recv()).await??;
    match resp {
        HostResponse::DelegateResponse { key, values } => {
            ensure!(key == delegate_key, "Delegate key mismatch on GET response");

            let get_result = values
                .iter()
                .find_map(|v| {
                    if let OutboundDelegateMsg::ApplicationMessage(msg) = v {
                        bincode::deserialize::<DelegateCommandResponse>(&msg.payload).ok()
                    } else {
                        None
                    }
                })
                .ok_or_else(|| anyhow::anyhow!("No ApplicationMessage in delegate GET response"))?;

            match get_result {
                DelegateCommandResponse::ContractState { state, .. } => {
                    let state_bytes =
                        state.ok_or_else(|| anyhow::anyhow!("GET returned None state"))?;
                    let todo: test_utils::TodoList = serde_json::from_slice(&state_bytes)?;
                    ensure!(
                        todo.tasks.len() == 1,
                        "Expected 1 task from GET, got {}",
                        todo.tasks.len()
                    );
                    ensure!(
                        todo.tasks[0].title == "Pre-existing task",
                        "Task title mismatch: {}",
                        todo.tasks[0].title
                    );
                    tracing::info!(
                        "Delegate GET returned correct state: {} tasks, version {}",
                        todo.tasks.len(),
                        todo.version
                    );
                }
                other @ DelegateCommandResponse::MultipleContractStates { .. }
                | other @ DelegateCommandResponse::Echo { .. }
                | other @ DelegateCommandResponse::ContractPutResult { .. }
                | other @ DelegateCommandResponse::ContractUpdateResult { .. }
                | other @ DelegateCommandResponse::ContractSubscribeResult { .. }
                | other @ DelegateCommandResponse::ContractNotificationReceived { .. }
                | other @ DelegateCommandResponse::Error { .. } => {
                    bail!("Expected ContractState, got {:?}", other)
                }
            }
        }
        other @ HostResponse::ContractResponse(_)
        | other @ HostResponse::QueryResponse(_)
        | other @ HostResponse::Ok
        | other => bail!("Unexpected delegate GET response: {:?}", other),
    }

    tracing::info!("Delegate contract GET E2E test passed");
    Ok(())
}

// ============================================================================
// #5542: a V1 delegate's GET and SUBSCRIBE must reach the network
// ============================================================================

/// Does this node have LOCAL PRESENCE of `key` — hosting it, or holding a
/// subscription lease for it?
///
/// `collect_contract_states` documents absence from `contract_states` as
/// meaning "not locally present" (it is the same signal the #3945 web
/// subresource gate relies on), which is what makes it usable as a
/// precondition here.
///
/// It is a PROXY, and the gap is worth naming: this reads the ring's hosting
/// and subscription view, while the delegate arm under test gates on
/// `Executor::lookup_key`, i.e. the contract store. A node can in principle
/// disagree between the two. It is the only local-presence answer a client can
/// get — `NodeQuery::NeighborHostingInfo`, which would answer more directly, is
/// unimplemented (`client_events.rs`: "NeighborHostingInfo query not yet
/// implemented").
async fn node_has_contract_locally(client: &mut WebApi, key: ContractKey) -> anyhow::Result<bool> {
    let config = freenet_stdlib::client_api::NodeDiagnosticsConfig {
        include_node_info: false,
        include_network_info: false,
        include_subscriptions: false,
        contract_keys: vec![key],
        include_system_metrics: false,
        include_detailed_peer_info: false,
        include_subscriber_peer_ids: false,
    };
    client
        .send(ClientRequest::NodeQueries(
            freenet_stdlib::client_api::NodeQuery::NodeDiagnostics { config },
        ))
        .await?;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        match timeout(Duration::from_secs(5), client.recv()).await {
            Ok(Ok(HostResponse::QueryResponse(QueryResponse::NodeDiagnostics(response)))) => {
                return Ok(response.contract_states.contains_key(&key.to_string()));
            }
            Ok(Ok(other)) => tracing::debug!(?other, "ignoring while awaiting diagnostics"),
            Ok(Err(e)) => bail!("websocket error awaiting diagnostics: {e}"),
            Err(_) => {}
        }
    }
    bail!("no NodeDiagnostics response within 30s")
}

/// Drive one `test-delegate-capabilities` command over `client` and return the
/// `DelegateCommandResponse` the delegate produced.
///
/// Shared by the two #5542 tests so they exercise byte-identical plumbing; the
/// interesting difference between them is the command, not the transport.
async fn run_delegate_command(
    client: &mut WebApi,
    delegate_key: &DelegateKey,
    params: &Parameters<'static>,
    command: &DelegateCommand,
    wait: Duration,
) -> anyhow::Result<DelegateCommandResponse> {
    let payload = bincode::serialize(command)?;
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::ApplicationMessages {
                key: delegate_key.clone(),
                params: params.clone(),
                inbound: vec![InboundDelegateMsg::ApplicationMessage(
                    ApplicationMessage::new(payload),
                )],
            },
        ))
        .await?;

    let deadline = std::time::Instant::now() + wait;
    while std::time::Instant::now() < deadline {
        match timeout(Duration::from_secs(5), client.recv()).await {
            Ok(Ok(HostResponse::DelegateResponse { key, values })) => {
                ensure!(&key == delegate_key, "delegate key mismatch on response");
                if let Some(parsed) = values.iter().find_map(|v| {
                    if let OutboundDelegateMsg::ApplicationMessage(msg) = v {
                        bincode::deserialize::<DelegateCommandResponse>(&msg.payload).ok()
                    } else {
                        None
                    }
                }) {
                    return Ok(parsed);
                }
                tracing::debug!(?values, "delegate response with no parsable app message");
            }
            Ok(Ok(other)) => tracing::debug!(?other, "ignoring while awaiting delegate response"),
            Ok(Err(e)) => bail!("websocket error awaiting delegate response: {e}"),
            Err(_) => {}
        }
    }
    bail!("no delegate response within {wait:?}")
}

/// Register `delegate` on `client` and wait for the acknowledgement.
async fn register_delegate(
    client: &mut WebApi,
    delegate: &freenet_stdlib::prelude::DelegateContainer,
    delegate_key: &DelegateKey,
) -> anyhow::Result<()> {
    client
        .send(ClientRequest::DelegateOp(
            freenet_stdlib::client_api::DelegateRequest::RegisterDelegate {
                delegate: delegate.clone(),
                cipher: TEST_DELEGATE_CIPHER,
                nonce: TEST_DELEGATE_NONCE,
            },
        ))
        .await?;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while std::time::Instant::now() < deadline {
        match timeout(Duration::from_secs(5), client.recv()).await {
            Ok(Ok(HostResponse::DelegateResponse { key, .. })) => {
                ensure!(&key == delegate_key, "delegate key mismatch on register");
                return Ok(());
            }
            Ok(Ok(other)) => tracing::debug!(?other, "ignoring while awaiting registration"),
            Ok(Err(e)) => bail!("websocket error awaiting registration: {e}"),
            Err(_) => {}
        }
    }
    bail!("delegate registration was not acknowledged within 60s")
}

/// PUT `contract` from `client` and wait for the `PutResponse`.
async fn put_and_await(
    client: &mut WebApi,
    contract: &ContractContainer,
    state: WrappedState,
) -> anyhow::Result<()> {
    let contract_key = contract.key();
    // `subscribe: false`. Subscribing the publisher pulls the contract onto more
    // peers, and every extra peer holding it is one fewer candidate for
    // `a_node_without_the_contract` — which is the resource this test is short
    // of. Nothing here needs the publisher to be subscribed.
    make_put(client, state, contract.clone(), false).await?;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while std::time::Instant::now() < deadline {
        match timeout(Duration::from_secs(5), client.recv()).await {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
                ensure!(key == contract_key, "PUT response for the wrong contract");
                return Ok(());
            }
            Ok(Ok(other)) => tracing::debug!(?other, "ignoring while awaiting PUT"),
            Ok(Err(e)) => bail!("websocket error awaiting PUT: {e}"),
            Err(_) => {}
        }
    }
    bail!("no PutResponse within 60s")
}

/// Set up the shared world both #5542 tests need, and return a client on a node
/// that PROVABLY does not hold the contract.
///
/// **Why the probe node is chosen from the ring, and why the helper can fail.**
/// The point of #5542 is a node that has never seen the contract. On a small test
/// network a PUT can legitimately place the contract on every peer, in which case
/// the delegate operation is answered from the local store and the test would
/// pass without exercising the network path at all.
///
/// That has happened: the first version of these tests picked `node-b`
/// unconditionally and PASSED against `main` WITHOUT the fix. So the helper picks
/// the contract key so that routing keeps the PUT away from one candidate (see the
/// comment in the body), and still checks local presence on that candidate
/// afterwards. If the routing premise ever fails, the run FAILS LOUDLY instead of
/// passing quietly; a vacuous pass reports success while checking less.
///
/// **`tag`: a required, non-empty name that gives each caller its own contract
/// instance.** It is the contract parameters, with a salt byte in `1..=255`
/// appended when the helper needs a different key (salt 0 appends nothing), so no
/// two callers can share an instance. A tag must not equal another tag plus one
/// byte, because salts now span `1..=255`. That matters because delegate
/// subscriptions are a process-global registry keyed by contract instance id and
/// shared by every node in the test binary: a subscription on an instance another
/// test also uses would push `ContractNotificationReceived` onto that test's
/// delegate socket under plain `cargo test` (nextest's process-per-test hides it).
/// Pass a tag unique to the calling test. A test that subscribes leaves the
/// subscription on its instance for the life of the process, so nothing in this
/// binary may update that instance.
async fn a_node_without_the_contract(
    ctx: &mut TestContext,
    contract_name: &str,
    state: WrappedState,
    candidates: &[&str],
    tag: &'static str,
) -> anyhow::Result<(WebApi, ContractContainer)> {
    // CHOOSE THE KEY FROM THE RING (#5627). Which nodes end up holding the
    // contract is decided by PUT routing, which depends on the nodes' ring
    // positions. Those are derived from each node's address, including the port,
    // so they are random per run, and every attempt within one run sees the same
    // layout. Retrying with a different key therefore does not sample independent
    // layouts.
    //
    // Mechanism. PUT routing leaves the originator unguarded by design (#4363),
    // and a relay forwards only to peers strictly closer to the key once a hop has
    // descended. When the publisher (node-a) is already the node closest to the
    // key, the walk can visit every node, so the guard never fires and the PUT
    // reaches every node of this 5-node network. The replication forward past the
    // final hop is skipped for streaming-size payloads, which this contract is, so
    // it does not add holders either.
    //
    // So the key should make the publisher's first hop descend: node-a's closest
    // connected peer must be strictly closer to the key than node-a, and the probe
    // must be the farthest of all listed nodes. A descending chain only visits
    // strictly closer nodes, so it never reaches the probe.
    //
    // The guard has a precondition the argument above depends on: a relay can
    // only tell that the chain descended to reach it if its UPSTREAM is one of
    // its own ring connections (`put_routing_should_terminate` resolves the
    // upstream's location through the relay's connection table, and treats an
    // unresolvable upstream as "keep forwarding"). Ring membership is not always
    // symmetric: while a CONNECT completes, the acceptor can hold the joiner in
    // its ring before the joiner holds the acceptor. A relay reached from such
    // an upstream is unguarded and forwards to any peer it has, farther or not.
    // That is how this helper failed on 2026-10-27: the gateway had node-d in its
    // ring, node-d did not yet have the gateway, so the descending chain
    // node-a -> gateway -> node-d did not stop at node-d (the closest node to the
    // key) but went on to node-c and then to the probe, node-b.
    //
    // So the key is chosen against a model of every route the PUT could take on
    // the ring as each node reports it (`put_may_reach`), and that report is read
    // until node-a is connected to every other node and two consecutive readings
    // agree, so the model is not built from a topology that is changing under it.
    //
    // This is still a model, not a guarantee. It assumes node-a's first hop is
    // its closest connected peer, while the router also tries peers with no
    // routing history first when it has few routing events (earlier, before
    // node-a's connections were read at all, its first hop was a farther node in
    // 1 of 116 PUTs). And connections can still change between the reading and
    // the PUT. If the premise fails, the local-presence probe after the PUT fails
    // the test loudly instead of letting it pass vacuously. There are no retries.
    //
    assert!(
        !tag.is_empty(),
        "tag must be non-empty and unique per calling test"
    );
    // Read the real ring positions and every node's ring connections, search
    // salts (pure computation, no network) for a key that satisfies the above,
    // PUT it once, and probe that the chosen node does not hold it.
    let publisher_name = "node-a";
    let names: Vec<&str> = ["gateway", publisher_name]
        .into_iter()
        .chain(candidates.iter().copied())
        .collect();
    let views = settled_ring_views(ctx, &names, publisher_name).await?;
    let ring_positions: Vec<(String, f64)> = views
        .iter()
        .map(|view| (view.name.clone(), view.position))
        .collect();
    let position_of = |name: &str| {
        views
            .iter()
            .find(|view| view.name == name)
            .map(|view| freenet::dev_tool::Location::new(view.position))
            .expect("position recorded for every node")
    };

    let mut chosen = None;
    'keys: for i in 0..=u8::MAX {
        let mut raw = tag.as_bytes().to_vec();
        if i != 0 {
            raw.push(i);
        }
        let contract = load_contract(contract_name, Parameters::from(raw))?;
        let key_location = freenet::dev_tool::Location::from(&contract.key());
        let distance = |name: &str| position_of(name).distance(key_location).as_f64();
        for probe in candidates {
            let probe_distance = distance(probe);
            // Strictly farther than every other node, with a margin so a
            // rounding difference cannot flip the order. This is what keeps a
            // guarded, descending chain away from the probe even if symmetric
            // connections are added after the reading.
            let farthest = ring_positions
                .iter()
                .map(|(n, _)| n.as_str())
                .filter(|n| n != probe)
                .all(|n| distance(n) + RING_DISTANCE_MARGIN < probe_distance);
            if farthest && !put_may_reach(&views, publisher_name, probe, key_location) {
                chosen = Some((contract, probe));
                break 'keys;
            }
        }
    }
    let Some((contract, probe)) = chosen else {
        bail!(
            "no key among 256 salts of one tag puts a candidate farthest of all from the key \
             AND out of reach of every route a PUT from {publisher_name} could take; ring as \
             reported: {views:?}. Failing rather than passing vacuously."
        );
    };
    let contract_key = contract.key();
    // The argument above relies on the replication forward being skipped, which
    // happens only for streaming-size payloads. This is a lower bound of the routed
    // payload (the originator compares value + code + params; a relay compares the
    // bincode-serialized `PutStreamingPayload`). 64 KiB mirrors
    // `default_streaming_threshold()` in crates/core/src/config.rs.
    const DEFAULT_STREAMING_THRESHOLD: usize = 64 * 1024;
    let payload_size = contract.data().len() + state.size();
    ensure!(
        payload_size > DEFAULT_STREAMING_THRESHOLD,
        "contract payload is {payload_size} bytes, not above the {DEFAULT_STREAMING_THRESHOLD}-byte \
         streaming threshold; the routing argument in this helper assumes the replication forward \
         is skipped, so it no longer applies"
    );
    tracing::info!(
        ?ring_positions,
        ?views,
        probe,
        "#5627: ring layout and chosen probe node"
    );

    let publisher = ctx.node(publisher_name)?;
    let (stream_a, _) = connect_async(&publisher.ws_url()).await?;
    let mut client_a = WebApi::start(stream_a);
    put_and_await(&mut client_a, &contract, state).await?;

    let node = ctx.node(probe)?;
    let (stream, _) = connect_async(&node.ws_url()).await?;
    let mut client = WebApi::start(stream);
    let holds = node_has_contract_locally(&mut client, contract_key).await?;
    tracing::info!(node = %probe, holds, "#5542: local-presence probe");
    ensure!(
        !holds,
        "{probe} holds the contract although the ring layout {ring_positions:?} should have kept \
         the PUT away from it (ring connections as read before the PUT: {views:?}). Failing \
         rather than passing vacuously: a delegate operation on {probe} would be answered from \
         the local store and this run could not observe #5542 at all. The routing model described \
         in this helper (#5627) no longer holds; re-derive it."
    );
    Ok((client, contract))
}

/// Margin for comparing ring distances, so a rounding difference cannot flip an
/// order the helper relies on.
const RING_DISTANCE_MARGIN: f64 = 1e-6;

/// One node's part of the ring as PUT routing sees it.
#[derive(Debug, Clone, PartialEq)]
struct RingView {
    name: String,
    /// The node's own address, as its peers know it.
    addr: String,
    /// Address-derived ring position (what PUT routing compares).
    position: f64,
    /// Addresses of the node's RING connections, sorted. These are the only
    /// peers it routes to, and the only upstreams whose location the PUT
    /// terminus guard can resolve.
    peers: Vec<String>,
}

/// Read every node's [`RingView`], repeating until two consecutive readings
/// agree AND `full_mesh_node` is connected to every other node, so the routing
/// model is not built from a topology that is changing while it is read
/// (connection maintenance can be mid-CONNECT when a test starts).
///
/// The full-mesh wait is #6148's: `health_check_readiness` only means each node
/// answers, and under CPU load node-a was read with a single peer ("node-a
/// peers: [only node-d]"), which leaves the key search no feasible key. Two
/// equal readings of a partial mesh would otherwise settle the loop. The harness
/// targets a full mesh (`min_connections = node_count - 1`), so the wait is
/// legitimate; one loaded local run needed 111 s, hence the 300 s deadline.
///
/// Fails if the ring does not settle within that deadline, or if a node reports
/// a ring peer that is not one of `names`.
async fn settled_ring_views(
    ctx: &mut TestContext,
    names: &[&str],
    full_mesh_node: &str,
) -> anyhow::Result<Vec<RingView>> {
    let deadline = std::time::Instant::now() + Duration::from_secs(300);
    let mut previous: Option<Vec<RingView>> = None;
    loop {
        let mut views = Vec::with_capacity(names.len());
        for name in names {
            let node = ctx.node(name)?;
            let (stream, _) = connect_async(&node.ws_url()).await?;
            let mut client = WebApi::start(stream);
            let (addr, position, mut peers) = node_ring_view(&mut client).await?;
            peers.sort();
            views.push(RingView {
                name: name.to_string(),
                addr,
                position,
                peers,
            });
        }
        for view in &views {
            for peer in &view.peers {
                ensure!(
                    views.iter().any(|other| &other.addr == peer),
                    "{} reports a ring peer {peer} that is not one of {names:?}: {views:?}",
                    view.name
                );
            }
        }
        // `peers` is sorted; count distinct addresses so a duplicate
        // connection entry cannot complete the mesh early.
        let meshed = views
            .iter()
            .find(|view| view.name == full_mesh_node)
            .map(|view| {
                let mut distinct = view.peers.clone();
                distinct.dedup();
                distinct.len() + 1 == names.len()
            })
            .unwrap_or(false);
        if meshed && previous.as_ref() == Some(&views) {
            return Ok(views);
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "the ring did not settle with {full_mesh_node} fully meshed within 300s; last two \
             readings: {previous:?} and {views:?}"
        );
        previous = Some(views);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Whether a PUT published by `publisher` for a key at `key` could reach
/// `probe`, over every route PUT RELAY routing allows on the ring in `views`,
/// given the publisher's first hop below. The first hop is an ASSUMPTION, not
/// an over-approximation: with few routing events the router may try an
/// untried farther peer first, and modelling every first hop would reject every
/// key (a fully meshed publisher can send straight to the probe). The caller's
/// post-PUT presence check is what catches a violated assumption.
///
/// It also relies on the replication forward being skipped, which happens only
/// for streaming-size payloads; the caller `ensure!`s the payload is above the
/// streaming threshold.
///
/// The model, per hop, mirrors `put_routing_should_terminate` in
/// `crates/core/src/operations/put/op_ctx_task.rs`:
/// - The publisher forwards to its closest ring peer. If that peer is not
///   strictly closer to the key than the publisher, the descending argument
///   does not apply and this returns `true` (reject the key).
/// - A relay is GUARDED when its upstream is one of its own ring connections
///   AND it is strictly closer to the key than that upstream. A guarded relay
///   forwards only to a peer strictly closer than itself; otherwise it stops.
/// - An unguarded relay may forward to ANY ring peer the PUT has not visited.
///   The upstream-not-in-my-ring case is the one that defeated the old model.
/// - A relay with an empty ring forwards to the gateway (bootstrap fallback).
///
/// Distances use [`RING_DISTANCE_MARGIN`] in the direction that admits more
/// routes, so a rounding difference can only make the model more pessimistic.
fn put_may_reach(
    views: &[RingView],
    publisher: &str,
    probe: &str,
    key: freenet::dev_tool::Location,
) -> bool {
    let index_of_name = |name: &str| {
        views
            .iter()
            .position(|view| view.name == name)
            .expect("every named node has a view")
    };
    let dist: Vec<f64> = views
        .iter()
        .map(|view| {
            freenet::dev_tool::Location::new(view.position)
                .distance(key)
                .as_f64()
        })
        .collect();
    let peers: Vec<Vec<usize>> = views
        .iter()
        .map(|view| {
            view.peers
                .iter()
                .filter_map(|addr| views.iter().position(|other| &other.addr == addr))
                .collect()
        })
        .collect();
    // The visited set below is a u64 bitmask indexed by node position.
    assert!(views.len() <= 64, "put_may_reach supports at most 64 nodes");
    let publisher = index_of_name(publisher);
    let probe = index_of_name(probe);
    let gateway = index_of_name("gateway");

    let Some(first) = peers[publisher].iter().copied().min_by(|a, b| {
        dist[*a]
            .partial_cmp(&dist[*b])
            .expect("ring distances are not NaN")
    }) else {
        return true;
    };
    if dist[first] + RING_DISTANCE_MARGIN >= dist[publisher] {
        return true;
    }

    // Depth-first over simple paths: (node holding the PUT, its upstream,
    // nodes already on the path). The real skip list contains at least the
    // path, so treating only the path as visited admits more routes, never fewer.
    let mut stack = vec![(first, publisher, (1u64 << publisher) | (1u64 << first))];
    while let Some((here, upstream, visited)) = stack.pop() {
        if here == probe {
            return true;
        }
        let guarded =
            peers[here].contains(&upstream) && dist[here] + RING_DISTANCE_MARGIN < dist[upstream];
        // A relay with an empty ring forwards to its configured gateway instead
        // (the bootstrap fallback in the PUT drivers), unguarded.
        let successors: &[usize] = if peers[here].is_empty() {
            std::slice::from_ref(&gateway)
        } else {
            &peers[here]
        };
        for &next in successors {
            if visited & (1u64 << next) != 0 {
                continue;
            }
            if guarded && dist[next] >= dist[here] + RING_DISTANCE_MARGIN {
                continue;
            }
            stack.push((next, here, visited | (1u64 << next)));
        }
    }
    false
}

/// The ring connections from the failing run of 2026-10-27, read from its log:
/// `(name, address, ring position, ring peers by name)`.
fn ring_of_2026_10_27(node_d_has_gateway: bool) -> Vec<RingView> {
    let nodes: [(&str, &str, f64, &[&str]); 5] = [
        (
            "gateway",
            "127.162.75.1:49402",
            0.21972066104683402,
            &["node-a", "node-b", "node-c", "node-d"],
        ),
        (
            "node-a",
            "127.162.76.1:46034",
            0.6999106339873574,
            &["gateway", "node-b"],
        ),
        (
            "node-b",
            "127.162.77.1:43812",
            0.12925405100227003,
            &["gateway", "node-c", "node-a"],
        ),
        (
            "node-c",
            "127.162.78.1:53776",
            0.21855092344577773,
            &["gateway", "node-d", "node-b"],
        ),
        (
            "node-d",
            "127.162.79.1:40821",
            0.25703084314563757,
            if node_d_has_gateway {
                &["node-c", "gateway"]
            } else {
                &["node-c"]
            },
        ),
    ];
    let addr_of = |name: &str| {
        nodes
            .iter()
            .find(|(n, ..)| *n == name)
            .map(|(_, addr, ..)| addr.to_string())
            .expect("known node")
    };
    nodes
        .iter()
        .map(|(name, addr, position, peers)| {
            let mut peers: Vec<String> = peers.iter().map(|p| addr_of(p)).collect();
            peers.sort();
            RingView {
                name: name.to_string(),
                addr: addr.to_string(),
                position: *position,
                peers,
            }
        })
        .collect()
}

/// The 2026-10-27 failure, replayed through the model. The key's location is
/// that of the contract the run chose (`8XMe18ntoY3gEmbKxXdi1B5T2MkNaCUViN1iSnXix7HZ`).
/// Its PUT went node-a -> gateway -> node-d -> node-c -> node-b: node-d had not
/// yet added the gateway to its ring, so it could not tell it had descended and
/// forwarded past the local minimum. The model must reject that key, and must
/// A ring for the pure model tests: `(name, position, ring peers by name)`,
/// with each node's address derived from its name.
fn model_ring(nodes: &[(&str, f64, &[&str])]) -> Vec<RingView> {
    nodes
        .iter()
        .map(|(name, position, peers)| {
            let mut peers: Vec<String> = peers.iter().map(|p| format!("addr-{p}")).collect();
            peers.sort();
            RingView {
                name: name.to_string(),
                addr: format!("addr-{name}"),
                position: *position,
                peers,
            }
        })
        .collect()
}

/// The publisher-side rejections: no ring peers, or a closest peer that is not
/// strictly closer to the key (within the margin counts as not closer).
#[test]
fn put_route_model_rejects_when_the_first_hop_does_not_descend() {
    let key = freenet::dev_tool::Location::new(0.5);
    let alone = model_ring(&[
        ("gateway", 0.45, &[]),
        ("node-a", 0.4, &[]),
        ("node-b", 0.1, &[]),
    ]);
    assert!(put_may_reach(&alone, "node-a", "node-b", key));
    // The gateway is farther from the key than node-a.
    let farther = model_ring(&[
        ("gateway", 0.3, &["node-a"]),
        ("node-a", 0.4, &["gateway"]),
        ("node-b", 0.1, &[]),
    ]);
    assert!(put_may_reach(&farther, "node-a", "node-b", key));
    // Equal distance (0.4 and 0.6 are both 0.1 from 0.5): not strictly closer.
    let equal = model_ring(&[
        ("gateway", 0.6, &["node-a"]),
        ("node-a", 0.4, &["gateway"]),
        ("node-b", 0.1, &[]),
    ]);
    assert!(put_may_reach(&equal, "node-a", "node-b", key));
}

/// A guarded relay keeps descending through a strictly closer peer and never
/// forwards to a farther one: with symmetric rings node-a -> gateway -> node-c
/// (the closest node) stops at node-c, so node-b is out of reach. When node-c
/// does not hold its upstream in its ring it is unguarded and node-b is
/// reachable.
#[test]
fn put_route_model_lets_a_guarded_relay_descend_but_not_climb() {
    let key = freenet::dev_tool::Location::new(0.5);
    let views = model_ring(&[
        ("gateway", 0.45, &["node-a", "node-c", "node-b"]),
        ("node-a", 0.4, &["gateway"]),
        ("node-c", 0.49, &["gateway", "node-b"]),
        ("node-b", 0.1, &["gateway", "node-c"]),
    ]);
    assert!(!put_may_reach(&views, "node-a", "node-b", key));
    // Same layout, but node-c does not hold the gateway in its ring: node-c is
    // unguarded and may forward to node-b.
    let asymmetric = model_ring(&[
        ("gateway", 0.45, &["node-a", "node-c", "node-b"]),
        ("node-a", 0.4, &["gateway"]),
        ("node-c", 0.49, &["node-b"]),
        ("node-b", 0.1, &["gateway", "node-c"]),
    ]);
    assert!(put_may_reach(&asymmetric, "node-a", "node-b", key));
}

/// A relay with an empty ring falls back to the gateway, unguarded, and the
/// gateway may forward on from there.
#[test]
fn put_route_model_follows_the_empty_ring_gateway_fallback() {
    let key = freenet::dev_tool::Location::new(0.5);
    // node-a -> node-c (closest); node-c has no ring peers, so it forwards to
    // the gateway, which is unguarded (node-c is not in its ring) and forwards
    // to node-b.
    let views = model_ring(&[
        ("gateway", 0.3, &["node-b"]),
        ("node-a", 0.4, &["node-c"]),
        ("node-c", 0.49, &[]),
        ("node-b", 0.1, &["gateway"]),
    ]);
    assert!(put_may_reach(&views, "node-a", "node-b", key));
}

/// accept it once node-d's ring holds the gateway (the guard then stops the
/// PUT at node-d, as the old model assumed).
#[test]
fn put_route_model_rejects_the_2026_10_27_layout() {
    let key = freenet::dev_tool::Location::new(0.43665417762580117);
    // The old premise held: node-b is farthest of all from the key, and
    // node-a's closest peer (the gateway) is closer to the key than node-a.
    let views = ring_of_2026_10_27(false);
    assert!(
        put_may_reach(&views, "node-a", "node-b", key),
        "node-d is unguarded (its upstream, the gateway, is not in its ring), so the PUT \
         can continue past it to node-c and node-b"
    );
    let views = ring_of_2026_10_27(true);
    assert!(
        !put_may_reach(&views, "node-a", "node-b", key),
        "with symmetric rings the PUT stops at node-d, the closest node to the key"
    );
}

/// The ring position PUT routing uses for `client`'s node (derived from its
/// address), its address, and the addresses of its ring connections right now.
async fn node_ring_view(client: &mut WebApi) -> anyhow::Result<(String, f64, Vec<String>)> {
    let config = freenet_stdlib::client_api::NodeDiagnosticsConfig {
        include_node_info: true,
        include_network_info: false,
        include_subscriptions: false,
        contract_keys: vec![],
        include_system_metrics: false,
        include_detailed_peer_info: true,
        include_subscriber_peer_ids: false,
    };
    client
        .send(ClientRequest::NodeQueries(
            freenet_stdlib::client_api::NodeQuery::NodeDiagnostics { config },
        ))
        .await?;
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        match timeout(Duration::from_secs(5), client.recv()).await {
            Ok(Ok(HostResponse::QueryResponse(QueryResponse::NodeDiagnostics(response)))) => {
                let addr = response
                    .node_info
                    .and_then(|info| info.listening_address)
                    .ok_or_else(|| anyhow::anyhow!("node reported no address"))?;
                // PUT routing compares address-derived positions
                // (`ConnectionManager::own_location`), NOT the position in
                // `NodeInfo::location`, which the harness assigns at random.
                let addr: std::net::SocketAddr = addr
                    .parse()
                    .with_context(|| format!("bad node address {addr}"))?;
                let own = freenet::dev_tool::Location::from_address(&addr).as_f64();
                // `connected_peers_detailed` lists ring connections only
                // (`connections_by_location`), not transient transports.
                // Addresses are normalised through `SocketAddr` so they compare
                // equal to the peers' own `listening_address`.
                let mut peers = Vec::new();
                for peer in &response.connected_peers_detailed {
                    let peer_addr: std::net::SocketAddr = peer
                        .address
                        .parse()
                        .with_context(|| format!("bad peer address {}", peer.address))?;
                    peers.push(peer_addr.to_string());
                }
                return Ok((addr.to_string(), own, peers));
            }
            Ok(Ok(other)) => tracing::debug!(?other, "ignoring while awaiting diagnostics"),
            Ok(Err(e)) => bail!("websocket error awaiting diagnostics: {e}"),
            Err(_) => {}
        }
    }
    bail!("no NodeDiagnostics response within 30s")
}

/// Regression test for #5542: a delegate GET reaches the NETWORK for a contract
/// this node has never seen.
///
/// **This test cannot be single-node.** Both pre-existing delegate E2E tests
/// (`test_delegate_contract_get`, `test_delegate_contract_put_and_update`) run
/// `nodes = ["gateway"]`, and on one node every contract a delegate can name is
/// necessarily already in the local store — the case the bug handled correctly.
/// The gap exists only on a node that has NOT seen the contract.
///
/// node-a publishes; a peer with no local presence of the contract registers
/// the delegate and issues no contract operation of its own, which is the
/// situation of a delegate running with the browser tab shut. Before this fix
/// its GET returned `state: None`, silently, indistinguishable from an empty
/// contract.
#[freenet_test(
    precompile_delegates = ["test-delegate-capabilities"],
    health_check_readiness = true,
    nodes = ["gateway", "node-a", "node-b", "node-c", "node-d"],
    timeout_secs = 600,
    startup_wait_secs = 40,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_delegate_get_reaches_the_network_for_an_unseen_contract(
    ctx: &mut TestContext,
) -> TestResult {
    const TEST_DELEGATE: &str = "test-delegate-capabilities";
    const TEST_CONTRACT: &str = "test-contract-integration";

    // Non-empty params: this GET parks off the loop and resumes when the
    // network answers, and every run of the round-trip, the resume included,
    // must use the params the key commits to.
    let params = Parameters::from(b"parked-get".to_vec());
    let delegate = load_delegate(TEST_DELEGATE, params.clone())?;
    let delegate_key = delegate.key().clone();

    let state = WrappedState::from(test_utils::create_todo_list_with_item(
        "Published by node-a",
    ));
    // The helper chooses the instance (a salted key picked from the ring layout)
    // so that the probe node is not on the PUT path (#5627).
    let (mut client, contract) = a_node_without_the_contract(
        ctx,
        TEST_CONTRACT,
        state,
        &["node-b", "node-c", "node-d"],
        "delegate-get-unseen-contract",
    )
    .await?;
    let contract_id = *contract.key().id();

    register_delegate(&mut client, &delegate, &delegate_key).await?;

    let response = run_delegate_command(
        &mut client,
        &delegate_key,
        &params,
        &DelegateCommand::GetContractState { contract_id },
        Duration::from_secs(120),
    )
    .await?;

    #[allow(clippy::wildcard_enum_match_arm)]
    match response {
        DelegateCommandResponse::ContractState { state, .. } => {
            let bytes = state.ok_or_else(|| {
                anyhow::anyhow!(
                    "delegate GET returned `None` for a contract that exists on the \
                     network. This is the #5542 bug: the delegate never reached the \
                     network, and cannot tell this answer from an empty contract"
                )
            })?;
            let todo: test_utils::TodoList = serde_json::from_slice(&bytes)?;
            ensure!(
                todo.tasks.len() == 1 && todo.tasks[0].title == "Published by node-a",
                "delegate GET returned the wrong state: {todo:?}"
            );
        }
        other => bail!("expected ContractState from the delegate, got {other:?}"),
    }

    Ok(())
}

/// GET `key` through `client`, returning the state, or `None` if the node
/// answered that it could not find the contract.
async fn get_state(client: &mut WebApi, key: ContractKey) -> anyhow::Result<Option<WrappedState>> {
    make_get(client, key, true, false).await?;
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while std::time::Instant::now() < deadline {
        match timeout(Duration::from_secs(5), client.recv()).await {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                key: got,
                state,
                ..
            }))) => {
                ensure!(got == key, "GET response for the wrong contract");
                return Ok(Some(state));
            }
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::NotFound { .. }))) => {
                return Ok(None);
            }
            Ok(Ok(other)) => tracing::debug!(?other, "ignoring while awaiting GET"),
            Ok(Err(e)) => {
                tracing::warn!("GET failed: {e}");
                return Ok(None);
            }
            Err(_) => {}
        }
    }
    bail!("no answer to a GET within 120s")
}

/// Regression test for #6409: a contract a delegate creates is published to the
/// network, and the delegate's own node serves it to its clients at once.
///
/// Before the fix the node only stored the contract. No other node received
/// it, and because the node did not host it, a GET from the node's own client
/// went to the network and came back NotFound.
///
/// The key is chosen so that every other node is closer to it than node-a: a
/// routed PUT has to leave node-a. Another node HOLDING the contract is the
/// evidence, checked before any other node asks for it, because a GET that
/// reaches node-a is answered from its store with or without the fix.
#[freenet_test(
    precompile_delegates = ["test-delegate-capabilities"],
    health_check_readiness = true,
    nodes = ["gateway", "node-a", "node-b", "node-c", "node-d"],
    timeout_secs = 600,
    startup_wait_secs = 40,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_delegate_put_of_a_new_contract_reaches_the_network(
    ctx: &mut TestContext,
) -> TestResult {
    const TEST_DELEGATE: &str = "test-delegate-capabilities";
    const TEST_CONTRACT: &str = "test-contract-integration";
    const ALL: [&str; 5] = ["gateway", "node-a", "node-b", "node-c", "node-d"];
    const OTHERS: [&str; 4] = ["gateway", "node-b", "node-c", "node-d"];

    let views = settled_ring_views(ctx, &ALL, "node-a").await?;
    let mut chosen = None;
    for salt in 0..=u8::MAX {
        let mut raw = b"delegate-put-new-contract".to_vec();
        raw.push(salt);
        let contract = load_contract(TEST_CONTRACT, Parameters::from(raw))?;
        let key_location = freenet::dev_tool::Location::from(&contract.key());
        let distance = |view: &RingView| {
            freenet::dev_tool::Location::new(view.position)
                .distance(key_location)
                .as_f64()
        };
        let own = views
            .iter()
            .find(|view| view.name == "node-a")
            .map(&distance)
            .expect("node-a was read");
        if views
            .iter()
            .filter(|view| view.name != "node-a")
            .all(|view| distance(view) + RING_DISTANCE_MARGIN < own)
        {
            chosen = Some(contract);
            break;
        }
    }
    let Some(contract) = chosen else {
        bail!("no key among 256 salts puts node-a farthest from it; ring: {views:?}");
    };
    let contract_key = contract.key();

    let params = Parameters::from(b"delegate-put-new-contract".to_vec());
    let delegate = load_delegate(TEST_DELEGATE, params.clone())?;
    let delegate_key = delegate.key().clone();
    let (stream, _) = connect_async(&ctx.node("node-a")?.ws_url()).await?;
    let mut client_a = WebApi::start(stream);
    register_delegate(&mut client_a, &delegate, &delegate_key).await?;

    let state = test_utils::create_todo_list_with_item("Created by a delegate");
    let response = run_delegate_command(
        &mut client_a,
        &delegate_key,
        &params,
        &DelegateCommand::PutContractState {
            contract,
            state: state.clone(),
        },
        Duration::from_secs(120),
    )
    .await?;
    ensure!(
        matches!(
            response,
            DelegateCommandResponse::ContractPutResult { success: true, .. }
        ),
        "the delegate's PUT failed: {response:?}"
    );

    // The delegate has been told the PUT succeeded, so its app may read the
    // contract straight away.
    let own_read = get_state(&mut client_a, contract_key).await?;

    let mut holder = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while holder.is_none() && std::time::Instant::now() < deadline {
        for name in OTHERS {
            let (stream, _) = connect_async(&ctx.node(name)?.ws_url()).await?;
            let mut client = WebApi::start(stream);
            if node_has_contract_locally(&mut client, contract_key).await? {
                holder = Some(name);
                break;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    ensure!(
        holder.is_some() && own_read.is_some(),
        "#6409: contract created by a delegate on node-a: held by another node = {holder:?}, readable by node-a's own client = {}",
        own_read.is_some()
    );
    ensure!(
        own_read.is_some_and(|read| read.as_ref() == state.as_slice()),
        "node-a's own client read a different state from the one its delegate PUT"
    );

    // And every other node can read it.
    for name in OTHERS {
        let (stream, _) = connect_async(&ctx.node(name)?.ws_url()).await?;
        let mut client = WebApi::start(stream);
        ensure!(
            get_state(&mut client, contract_key).await?.is_some(),
            "{name} could not GET the contract a delegate on node-a created (#6409)"
        );
    }
    Ok(())
}

/// Regression test for #5542: a delegate SUBSCRIBE succeeds for a contract this
/// node has never seen.
///
/// Before this fix the SUBSCRIBE arm gated on a local-store lookup and answered
/// `Err("Contract not found")`, so a delegate could only ever subscribe to
/// contracts something else had already fetched for it. Subscribing to a
/// contract the node has never seen is the PRIMARY use case — a delegate
/// waiting on a per-address contract to learn that a payment landed has no
/// other way to name it.
///
/// **What this establishes, and what it does not.** It establishes that the
/// gate is open and the subscribe is reported successful. It does NOT establish
/// that notifications subsequently flow: that needs an update on another peer
/// observed arriving at this delegate, which this test does not make. That
/// cross-peer half is exactly why `run_executor_subscribe` is the right entry
/// point — it bootstraps the body, registers demand AND establishes the network
/// subscription, where the old arm did none of the three — and it deserves its
/// own test rather than an assertion this one cannot make. (The delegate's
/// output would reach this socket: a notification-driven run is delivered
/// through the app registry, which this client joined by sending
/// `ApplicationMessages`. The single-node case is covered by
/// `test_delegate_is_notified_when_a_subscribed_contract_updates`.) Said
/// plainly, because "subscribe returned
/// Ok" reading as "the delegate will now hear about changes" is precisely the
/// silent failure #5467 describes.
#[freenet_test(
    precompile_delegates = ["test-delegate-capabilities"],
    health_check_readiness = true,
    nodes = ["gateway", "node-a", "node-b", "node-c", "node-d"],
    timeout_secs = 600,
    startup_wait_secs = 40,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_delegate_subscribe_reaches_the_network_for_an_unseen_contract(
    ctx: &mut TestContext,
) -> TestResult {
    const TEST_DELEGATE: &str = "test-delegate-capabilities";
    const TEST_CONTRACT: &str = "test-contract-integration";

    let delegate = load_delegate(TEST_DELEGATE, Parameters::from(vec![]))?;
    let delegate_key = delegate.key().clone();

    let state = WrappedState::from(test_utils::create_todo_list_with_item(
        "Published by node-a",
    ));
    // The helper chooses the instance (a salted key picked from the ring layout)
    // so that the probe node is not on the PUT path (#5627).
    //
    // This test leaves a delegate subscription on its OWN instance for the
    // life of the process (the registry is never cleared), so nothing in this
    // binary may update that instance.
    let (mut client, contract) = a_node_without_the_contract(
        ctx,
        TEST_CONTRACT,
        state,
        &["node-b", "node-c", "node-d"],
        "delegate-subscribe-unseen-contract",
    )
    .await?;
    let contract_id = *contract.key().id();

    register_delegate(&mut client, &delegate, &delegate_key).await?;

    let response = run_delegate_command(
        &mut client,
        &delegate_key,
        &Parameters::from(vec![]),
        &DelegateCommand::SubscribeContract { contract_id },
        Duration::from_secs(180),
    )
    .await?;

    #[allow(clippy::wildcard_enum_match_arm)]
    match response {
        DelegateCommandResponse::ContractSubscribeResult { success, error, .. } => {
            ensure!(
                success,
                "delegate SUBSCRIBE to a contract this node has never seen was \
                 refused ({error:?}). This is the #5542 bug: the arm gated on a \
                 local-store lookup, so a delegate could only subscribe to what \
                 something else had already fetched for it"
            );
        }
        other => bail!("expected ContractSubscribeResult from the delegate, got {other:?}"),
    }

    Ok(())
}

/// Test that disconnecting a subscribed client does NOT trigger an *immediate*
/// upstream Unsubscribe when the contract was recently read (demand-gated collapse).
///
/// Scenario: node-b GETs then subscribes to a contract hosted on node-a. After
/// verifying the subscription works (update propagates), client B disconnects.
///
/// Post-flip (#4642) behavior — why the old immediate-unsubscribe assertion is
/// stale: the reconcile controller now gates the destructive collapse on
/// `reconcile_wants_collapse == !contract_in_use`, the exact INVERSE of the
/// renewal gate (`wants_renewal == contract_in_use`), so a peer "keeps hosting
/// exactly as long as it keeps renewing, and stops both together" (design §6).
/// A recent local GET/PUT is a permanent demand signal
/// (`has_recent_local_client_access`, recency window = `SUBSCRIPTION_LEASE_DURATION`
/// = 8 min; `hosting-invariants.md` invariant 3). node-b's GET in setup is only
/// seconds old, so `contract_in_use` stays true after the client disconnects: the
/// peer keeps renewing and does NOT send an upstream Unsubscribe. Cleanup instead
/// happens via lease-lapse once the read falls out of the recency window and
/// renewal stops.
///
/// This test therefore asserts the demand-gated behavior — no upstream Unsubscribe
/// fires while the read is recent. Driving recency past the 8-min window to prove
/// the deferred collapse THEN fires needs an injected clock the node process does
/// not expose to a `#[freenet_test]` (real nodes, real time), so it is out of
/// scope here. Restoring evidence-gated instant cleanup on last-client-disconnect
/// is tracked in #4738.
#[freenet_test(
    nodes = ["gateway", "node-a", "node-b"],
    timeout_secs = 600,
    startup_wait_secs = 40,
    health_check_readiness = true,
    aggregate_events = "always",
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_client_disconnect_does_not_immediately_unsubscribe_with_recent_read(
    ctx: &mut TestContext,
) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let node_a = ctx.node("node-a")?;
    let node_b = ctx.node("node-b")?;

    tokio::time::sleep(Duration::from_secs(5)).await;

    // Connect clients
    let uri_a = node_a.ws_url();
    let (stream_a, _) = connect_async(&uri_a).await?;
    let mut client_a = WebApi::start(stream_a);

    let uri_b = node_b.ws_url();
    let (stream_b, _) = connect_async(&uri_b).await?;
    let mut client_b = WebApi::start(stream_b);

    // Client A puts the contract
    tracing::info!("Client A: PUT contract");
    make_put(
        &mut client_a,
        wrapped_state.clone(),
        contract.clone(),
        false,
    )
    .await?;
    loop {
        match timeout(Duration::from_secs(120), client_a.recv()).await {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
                assert_eq!(key, contract_key);
                tracing::info!("Client A: PUT complete");
                break;
            }
            Ok(Ok(_)) => continue,
            Ok(Err(e)) => bail!("Error waiting for PUT response: {}", e),
            Err(_) => bail!("Timeout waiting for PUT response"),
        }
    }

    // Client B gets the contract (so node-b caches it)
    // 120s to match PUT timeout — on slow CI runners, routing may not be ready
    tracing::info!("Client B: GET contract");
    make_get(&mut client_b, contract_key, true, false).await?;
    loop {
        match timeout(Duration::from_secs(120), client_b.recv()).await {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
                key, ..
            }))) => {
                assert_eq!(key, contract_key);
                tracing::info!("Client B: GET complete");
                break;
            }
            Ok(Ok(_)) => continue,
            Ok(Err(e)) => bail!("Error waiting for GET response: {}", e),
            Err(_) => bail!("Timeout waiting for GET response"),
        }
    }

    // Client B subscribes
    tracing::info!("Client B: SUBSCRIBE");
    make_subscribe(&mut client_b, contract_key).await?;
    loop {
        match timeout(Duration::from_secs(30), client_b.recv()).await {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed,
            }))) => {
                assert_eq!(key, contract_key);
                assert!(subscribed);
                tracing::info!("Client B: subscribed");
                break;
            }
            Ok(Ok(_)) => continue,
            Ok(Err(e)) => bail!("Error waiting for SUBSCRIBE response: {}", e),
            Err(_) => bail!("Timeout waiting for SUBSCRIBE response"),
        }
    }

    // client_a must NOT subscribe — downstream subscribers would prevent the upstream Unsubscribe
    tracing::info!("Phase 1: Verify subscription works");
    let todo = test_utils::TodoList {
        tasks: vec![test_utils::Task {
            id: 1,
            title: "first update".into(),
            description: "verify subscription".into(),
            completed: false,
            priority: 1,
        }],
        version: 1,
    };
    let state1 = WrappedState::from(serde_json::to_vec(&todo)?);
    make_update(&mut client_a, contract_key, state1).await?;

    let mut client_b_received = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while tokio::time::Instant::now() < deadline {
        match timeout(Duration::from_secs(10), client_b.recv()).await {
            Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                key,
                ..
            }))) => {
                assert_eq!(key, contract_key);
                tracing::info!("Client B: received update notification");
                client_b_received = true;
                break;
            }
            Ok(Ok(_)) => continue,
            _ => break,
        }
    }
    assert!(
        client_b_received,
        "Client B should receive update notification while subscribed"
    );

    // Phase 2: Disconnect client B — demand-gated: because node-b did a recent
    // GET (setup above), the contract is still `contract_in_use`, so the collapse
    // gate (`reconcile_wants_collapse == !contract_in_use`) stays false and NO
    // immediate upstream Unsubscribe should fire. See the doc comment / #4738.
    tracing::info!("Phase 2: Disconnect client B");
    // Drain buffered responses so the client's background request_handler is not
    // blocked on response_tx.send() — otherwise it can't process the Disconnect.
    while timeout(Duration::from_millis(500), client_b.recv())
        .await
        .is_ok()
    {}
    drop(
        client_b
            .send(ClientRequest::Disconnect { cause: None })
            .await,
    );
    drop(client_b);

    // Dwell and confirm NO upstream Unsubscribe fires while the GET is recent.
    // The collapse decision (`reconcile_wants_collapse == !contract_in_use`) is
    // the exact inverse of the renewal gate, and a recent GET/PUT keeps
    // `contract_in_use` true (recency window = SUBSCRIPTION_LEASE_DURATION, 8 min),
    // so the peer keeps renewing rather than tearing down. Cleanup happens later
    // via lease-lapse (deferred instant cleanup tracked in #4738).
    //
    // We poll for 30s and fail fast if any Unsubscribe appears: the pre-flip
    // immediate-collapse behavior delivered the Unsubscribe well within 30s
    // (that was the window the old positive assertion relied on), so a regression
    // to that behavior would surface here quickly. The disconnect → collapse
    // chain traverses multiple async hops (websocket → event loop → spawn →
    // interest lookup → notification channel → transport → network → receive),
    // which is exactly the path we assert stays silent.
    //
    // Note: tokio::time::Instant is fine here — this is a #[freenet_test]
    // integration test with real nodes, not a DST simulation test. The
    // TimeSource abstraction is only required within crates/core/src/.
    let instance_id = *contract_key.id();
    let dwell_deadline = tokio::time::Instant::now() + Duration::from_secs(30);

    while tokio::time::Instant::now() < dwell_deadline {
        tokio::time::sleep(Duration::from_secs(5)).await;

        let aggregator = ctx.aggregate_events().await?;
        let events = aggregator.get_all_events().await?;

        // Non-vacuity guard (#4972). The two assertions below assert the
        // ABSENCE of an event, so they pass unconditionally whenever the event
        // source is empty — which is exactly what happened when #4969 turned
        // the event log off for network-mode nodes and this test kept passing
        // while proving nothing. An empty aggregation here means the evidence
        // is missing, not that the behavior is correct.
        //
        // `!events.is_empty()` alone is satisfiable by node-startup records
        // (`Lifecycle(Startup)` is written unconditionally per node), so it
        // would hold with 3 events and nothing subscription-related present.
        // Also require a Subscribe event, and note this is a structural
        // requirement rather than a thematic one: `UnsubscribeSent` and
        // `UnsubscribeReceived` are variants of `SubscribeEvent`, wrapped as
        // `EventKind::Subscribe(..)` (see `tracing/event_kind.rs`). So this
        // demands an event from the EXACT enum arm the two counts below look
        // inside — if the pipeline that would carry an `UnsubscribeSent` is
        // dead, `EventKind::Subscribe` is absent too.
        //
        // The margin is structural as well: the test asserts `subscribed ==
        // true` above before reaching this loop, so a successful SUBSCRIBE
        // (which emits `SubscribeEvent::SubscribeSuccess`) has definitely
        // completed. Measured on healthy runs: ~140-190 events with Subscribe:
        // 5, against the 1 required here.
        //
        // Not flaky: by this point the node has been up ~45-60s
        // (`startup_wait_secs = 40` plus PUT/GET/subscribe/disconnect), well
        // past `record_logs`' 200ms delay before creating segment 0, and
        // `aggregate_events` flushes every register (blocking send + 2s reply
        // wait) before reading, so sub-batch events are on disk.
        //
        // `ensure!` rather than `assert!` on purpose: it returns Err, which
        // routes through `generate_failure_report` and so prints the NO-EVENTS
        // warning alongside this message. A panic would bypass that report
        // entirely, since the macro does not catch panics.
        let subscribe_events = events
            .iter()
            .filter(|e| matches!(e.kind, freenet::tracing::EventKind::Subscribe(..)))
            .count();
        ensure!(
            !events.is_empty() && subscribe_events > 0,
            "event aggregation returned {} event(s) with {} Subscribe event(s), so the \
             unsubscribe assertions below would pass vacuously. Either the event log is \
             disabled for harness nodes (see #4972 — `#[freenet_test]` must set \
             `enable_event_log: Some(true)`) or `record_logs` failed to open it. This is \
             a broken fixture, not a passing test.",
            events.len(),
            subscribe_events
        );

        let unsubscribe_sent_count = events
            .iter()
            .filter(|e| {
                e.kind
                    .unsubscribe_sent_instance_id()
                    .is_some_and(|id| *id == instance_id)
            })
            .count();
        let unsubscribe_received_count = events
            .iter()
            .filter(|e| {
                e.kind
                    .unsubscribe_received_instance_id()
                    .is_some_and(|id| *id == instance_id)
            })
            .count();

        tracing::info!(
            "Unsubscribe events for {} (expected 0 while read is recent): sent={}, received={}",
            instance_id,
            unsubscribe_sent_count,
            unsubscribe_received_count
        );

        // Demand-gated collapse (#4642): a recently-read contract stays
        // `contract_in_use`, so neither an upstream Unsubscribe send nor receive
        // may occur on the client disconnect. If either fires, the collapse gate
        // has regressed to the pre-flip immediate-unsubscribe behavior.
        assert!(
            unsubscribe_sent_count == 0 && unsubscribe_received_count == 0,
            "A recently-read contract must NOT trigger an immediate upstream Unsubscribe \
             on client disconnect — collapse is demand-gated (inverse of renewal), and the \
             GET keeps contract_in_use true (see #4642/#4738) \
             (sent={unsubscribe_sent_count}, received={unsubscribe_received_count})"
        );
    }

    // Cleanup
    client_a
        .send(ClientRequest::Disconnect { cause: None })
        .await?;
    tokio::time::sleep(Duration::from_millis(200)).await;

    Ok(())
}

/// Verifies that a repeated GET succeeds when the peer already has the contract
/// cached with identical state. Uses a contract with strict update_state() that
/// rejects no-op updates, which would cause the GET to fail if the caching path
/// attempted a redundant PutQuery instead of skipping it.
#[freenet_test(
    precompile_contracts = ["test-contract-update-nochange"],
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_repeated_get_with_unchanged_state_succeeds(ctx: &mut TestContext) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-update-nochange";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    #[derive(Serialize, Deserialize)]
    struct SimpleState {
        value: String,
        counter: u64,
    }

    let initial_state = SimpleState {
        value: "hello".to_string(),
        counter: 1,
    };
    let initial_state_bytes = serde_json::to_vec(&initial_state)?;
    let wrapped_state = WrappedState::from(initial_state_bytes);

    let gateway = ctx.node("gateway")?;
    let peer_a = ctx.node("peer-a")?;

    let (stream_gw, _) = connect_async(&gateway.ws_url()).await?;
    let mut client_gw = WebApi::start(stream_gw);

    let (stream_a, _) = connect_async(&peer_a.ws_url()).await?;
    let mut client_a = WebApi::start(stream_a);

    // PUT contract on gateway
    tracing::info!("Step 1: PUT contract on gateway");
    send_put_with_retry(
        &mut client_gw,
        wrapped_state.clone(),
        contract.clone(),
        "PUT on gateway",
        Some(contract_key),
    )
    .await?;

    // First GET from peer-a: fetches from network and caches locally
    tracing::info!("Step 2: First GET from peer-a");
    let (_contract_returned, first_get_state) =
        get_contract(&mut client_a, contract_key, &peer_a.temp_dir_path).await?;

    let first_state: SimpleState = serde_json::from_slice(first_get_state.as_ref())?;
    assert_eq!(first_state.value, "hello");
    assert_eq!(first_state.counter, 1);

    // Second GET from peer-a: local cache already has identical state
    tracing::info!("Step 3: Second GET from peer-a (already cached)");
    make_get(&mut client_a, contract_key, false, false).await?;

    let resp = tokio::time::timeout(Duration::from_secs(60), client_a.recv()).await;
    match resp {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key,
            state,
            ..
        }))) => {
            assert_eq!(key, contract_key);
            let second_state: SimpleState = serde_json::from_slice(state.as_ref())?;
            assert_eq!(second_state.value, "hello");
            assert_eq!(second_state.counter, 1);
        }
        Ok(Ok(other)) => {
            bail!("Unexpected response on second GET: {:?}", other);
        }
        Ok(Err(e)) => {
            bail!("Error on second GET: {}", e);
        }
        Err(_) => {
            bail!("Timeout on second GET — caching path likely rejected the redundant state");
        }
    }

    Ok(())
}

/// Regression test for issue #3357: a GET issued immediately after a
/// successful UpdateResponse on the SAME client connection must observe
/// the just-committed state, not the pre-update state.
///
/// The reported symptom was that a client which sent UPDATE, received
/// UpdateResponse OK, then immediately GET on the same connection saw the
/// PRE-update state for ~4-5s before it self-corrected. UPDATE commits
/// state synchronously via the executor's state store before the
/// UpdateResponse is returned, and a local GET reads that same store, so
/// a single-node local round-trip must never see stale state.
///
/// This deliberately does NOT poll/retry the GET (unlike
/// `test_update_contract`): the whole point is that the FIRST GET after
/// UpdateResponse is already fresh. Retrying would mask the very lag this
/// guards against.
///
/// Path note: this exercises the FULL-STATE `UpdateData::State` branch of
/// the contract's `update_state` (the client sends a whole new todo-list,
/// not a `UpdateData::Delta` op-list). The original #3357 report hit the
/// delta path; the full-state path is the simpler oracle for the same
/// stale-read ordering, so this test documents/covers it rather than
/// adding a separate delta variant.
///
/// Version coupling: the post-update version is 1, but that +1 is NOT in
/// the client payload (which keeps version 0). It is produced by the
/// test-contract's `update_state` full-state-replacement branch: when
/// `incoming.version == current.version` and the content changed it sets
/// `received_delta = true` and bumps the version to 1
/// (see tests/test-contract-integration/src/lib.rs, the
/// `UpdateData::State` arm + the `received_delta` increment, ~lines
/// 173-198). This coupling is real and invisible to a future reader, so
/// the assertion below pins the literal expected version as an
/// independent oracle.
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway"],
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_get_after_update_observes_fresh_state_3357(ctx: &mut TestContext) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    // Initial state: empty todo list at version 0.
    let initial_state = WrappedState::from(test_utils::create_empty_todo_list());

    let gateway = ctx.gateway()?;
    let uri = gateway.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client = WebApi::start(stream);

    // PUT the contract with its initial (empty) state.
    make_put(&mut client, initial_state.clone(), contract.clone(), false).await?;
    match tokio::time::timeout(Duration::from_secs(120), client.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
        }
        Ok(Ok(other)) => bail!("unexpected response while waiting for put: {:?}", other),
        Ok(Err(e)) => bail!("Error receiving put response: {}", e),
        Err(_) => bail!("Timeout waiting for put response"),
    }

    // Build an updated state that visibly differs from the initial one:
    // one task added, version bumped to 1. Stale vs fresh is unambiguous.
    let mut todo_list: test_utils::TodoList =
        serde_json::from_slice(initial_state.as_ref()).expect("initial state deserializes");
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "Added by UPDATE".to_string(),
        description: "issue #3357 regression".to_string(),
        completed: false,
        priority: 3,
    });
    let updated_state = WrappedState::from(serde_json::to_vec(&todo_list).unwrap());
    // Independent oracle: the client payload above keeps version 0; the
    // contract's full-state-replacement branch bumps it to 1 (see doc
    // comment). Pin the literal rather than `todo_list.version + 1` so the
    // assertion can't silently track a changed payload.
    const EXPECTED_VERSION: u64 = 1;

    // UPDATE and await the UpdateResponse on this connection.
    make_update(&mut client, contract_key, updated_state.clone()).await?;
    match tokio::time::timeout(Duration::from_secs(30), client.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key,
            summary: _,
        }))) => {
            assert_eq!(
                key, contract_key,
                "Contract key mismatch in UPDATE response"
            );
        }
        Ok(Ok(other)) => bail!("unexpected response while waiting for update: {:?}", other),
        Ok(Err(e)) => bail!("Error receiving update response: {}", e),
        Err(_) => bail!("Timeout waiting for update response"),
    }

    // IMMEDIATELY GET on the SAME connection — no retry, no polling. The
    // single response we accept must already carry the post-update state.
    make_get(&mut client, contract_key, false, false).await?;
    let response_state = match tokio::time::timeout(Duration::from_secs(60), client.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key,
            state,
            ..
        }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in GET response");
            state
        }
        Ok(Ok(other)) => bail!("unexpected response while waiting for get: {:?}", other),
        Ok(Err(e)) => bail!("Error receiving get response (GET never served): {}", e),
        // A timeout here is GET-never-served (routing/caching), NOT the
        // staleness bug; the staleness regression surfaces as a version
        // assertion failure below, not as this branch.
        Err(_) => bail!("Timeout waiting for get response (GET never served)"),
    };

    let observed: test_utils::TodoList =
        serde_json::from_slice(response_state.as_ref()).expect("GET state deserializes");

    // The crux of #3357: the GET must NOT return the pre-update state.
    // NOTE on triage: a *timeout* on the GET above means the GET was never
    // served (a different failure, e.g. routing/caching), not the staleness
    // bug. An assertion failure HERE means the GET was served but returned
    // stale state — that is the #3357 regression.
    assert_eq!(
        observed.version, EXPECTED_VERSION,
        "stale GET after UpdateResponse: expected version {} (post-update), \
         got {} — local GET lagged the synchronous UPDATE commit (#3357)",
        EXPECTED_VERSION, observed.version
    );
    assert_eq!(
        observed.tasks.len(),
        1,
        "stale GET after UpdateResponse: expected the task added by UPDATE \
         to be present, got {} tasks (#3357)",
        observed.tasks.len()
    );
    assert_eq!(
        observed.tasks[0].title, "Added by UPDATE",
        "GET returned a task, but not the one written by UPDATE (#3357)"
    );

    Ok(())
}

/// Regression test for freenet/freenet-core#4978: an UPDATE addressed by
/// instance id alone must work, exactly as GET and SUBSCRIBE already do.
///
/// GET and SUBSCRIBE carry only a `ContractInstanceId` on the wire, so the node
/// resolves the code hash itself. `ContractRequest::Update` carries a full
/// `ContractKey`, and its code hash used to be taken at face value and fed to
/// the executor's `code_blob_stored(key.code_hash())` gate — so every client
/// that can only supply an instance id got `MissingContract` from a node that
/// was holding the contract. That is freenet-core's own `fdev update` (which
/// fills in an all-zero `CodeHash`), reproduced here with the same placeholder.
///
/// Not covered, and not coverable here: the TypeScript SDK's `fromInstanceId()`
/// emits a present-but-EMPTY code vector, which stdlib 0.8.5's
/// `ContractKey::try_decode_fbs` refuses at the wire boundary — and this test
/// speaks bincode anyway (`ws_url()` appends `?encodingProtocol=native`), so no
/// test here touches the FlatBuffers decode. Relaxing that decode is the stdlib
/// half of freenet/freenet-core#4978.
///
/// This runs in NETWORK mode deliberately. The bug was mode-dependent: local
/// mode dispatches through `perform_contract_update`, which never reaches that
/// gate, so the placeholder key worked against `freenet local` and failed the
/// moment the same client pointed at the network.
#[freenet_test(
    health_check_readiness = true,
    nodes = ["gateway", "peer-a"],
    timeout_secs = 300,
    startup_wait_secs = 30,
    tokio_flavor = "multi_thread",
    tokio_worker_threads = 4
)]
async fn test_update_contract_by_instance_id_4978(ctx: &mut TestContext) -> TestResult {
    const TEST_CONTRACT: &str = "test-contract-integration";
    let contract = test_utils::load_contract(TEST_CONTRACT, vec![].into())?;
    let contract_key = contract.key();

    let initial_state = test_utils::create_empty_todo_list();
    let wrapped_state = WrappedState::from(initial_state);

    let peer_a = ctx.node("peer-a")?;
    let gateway = ctx.node("gateway")?;

    let uri = peer_a.ws_url();
    let (stream, _) = connect_async(&uri).await?;
    let mut client_api_a = WebApi::start(stream);

    make_put(
        &mut client_api_a,
        wrapped_state.clone(),
        contract.clone(),
        false,
    )
    .await?;

    match tokio::time::timeout(Duration::from_secs(120), client_api_a.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse { key }))) => {
            assert_eq!(key, contract_key, "Contract key mismatch in PUT response");
        }
        Ok(Ok(other)) => bail!("unexpected response while waiting for put: {other:?}"),
        Ok(Err(e)) => bail!("Error receiving put response: {e}"),
        Err(_) => bail!("Timeout waiting for put response after 120 seconds"),
    }

    let mut todo_list: test_utils::TodoList = serde_json::from_slice(wrapped_state.as_ref())
        .unwrap_or_else(|_| test_utils::TodoList {
            tasks: Vec::new(),
            version: 0,
        });
    todo_list.tasks.push(test_utils::Task {
        id: 1,
        title: "Update addressed by instance id".to_string(),
        description: "Regression coverage for #4978".to_string(),
        completed: false,
        priority: 3,
    });
    let updated_state = WrappedState::from(serde_json::to_vec(&todo_list).unwrap());
    let expected_version_after_update = todo_list.version + 1;

    // The whole point of the test: everything about this key is right except the
    // code hash, which is the all-zero placeholder an instance-id-only client
    // has to supply.
    let instance_id_only_key =
        ContractKey::from_id_and_code(*contract_key.id(), CodeHash::new([0u8; 32]));
    assert_ne!(
        instance_id_only_key.code_hash(),
        contract_key.code_hash(),
        "the fixture must actually carry a placeholder code hash"
    );

    make_update(
        &mut client_api_a,
        instance_id_only_key,
        updated_state.clone(),
    )
    .await?;

    match tokio::time::timeout(Duration::from_secs(60), client_api_a.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key,
            summary: _,
        }))) => {
            // Compare INSTANCE IDs explicitly. `ContractKey`'s `PartialEq` is
            // instance-only, so `assert_eq!(key, contract_key)` would pass on a
            // zeroed code hash and read as a stronger check than it is.
            assert_eq!(
                key.id(),
                contract_key.id(),
                "Contract instance mismatch in UPDATE response"
            );
            // The response echoes the key the client sent: the driver never
            // rewrites it (only the executor resolves, and it does so on its own
            // copy), so the placeholder comes back. Asserted so the day someone
            // normalises the response key, this test says so out loud rather
            // than quietly continuing to pass.
            assert_eq!(
                key.code_hash(),
                instance_id_only_key.code_hash(),
                "UPDATE response is expected to echo the client's key unchanged"
            );
        }
        Ok(Ok(other)) => bail!("unexpected response while waiting for update: {other:?}"),
        // Pre-fix this is where the bug lands: `MissingContract` for a contract
        // the node just stored and can serve over GET.
        Ok(Err(e)) => bail!("Error receiving update response: {e}"),
        Err(_) => bail!("Timeout waiting for update response"),
    }

    // The response only says the operation was accepted; poll the state until the
    // merge is observable, as `test_update_contract` does.
    const MAX_VERSION_POLL_ATTEMPTS: usize = 30;
    const VERSION_POLL_INTERVAL: Duration = Duration::from_secs(2);

    let mut observed: Option<test_utils::TodoList> = None;
    for attempt in 1..=MAX_VERSION_POLL_ATTEMPTS {
        let (response_contract, response_state) =
            get_contract(&mut client_api_a, contract_key, &gateway.temp_dir_path).await?;
        // Instance ids compared explicitly, for the same reason as the UPDATE
        // response above: `ContractKey`'s `PartialEq` is instance-only.
        assert_eq!(
            response_contract.key().id(),
            contract_key.id(),
            "Contract instance mismatch in GET response"
        );
        assert_eq!(
            response_contract, contract,
            "Contract content mismatch in GET response"
        );

        let list: test_utils::TodoList = serde_json::from_slice(response_state.as_ref())
            .expect("Failed to deserialize response state");
        tracing::info!(
            "Version poll attempt {attempt}/{MAX_VERSION_POLL_ATTEMPTS}: got version {}, expected {}",
            list.version,
            expected_version_after_update
        );
        if list.version == expected_version_after_update {
            observed = Some(list);
            break;
        }
        if attempt < MAX_VERSION_POLL_ATTEMPTS {
            tokio::time::sleep(VERSION_POLL_INTERVAL).await;
        }
    }

    let observed = observed.ok_or_else(|| {
        anyhow::anyhow!(
            "an UPDATE addressed by instance id was accepted but never applied: \
             expected version {expected_version_after_update}, never observed"
        )
    })?;
    assert_eq!(observed.tasks.len(), 1, "Should have one task");
    assert_eq!(
        observed.tasks[0].title, "Update addressed by instance id",
        "Task title should match"
    );

    Ok(())
}
