#![allow(unused)]
use anyhow::{Context, Result, anyhow};
use clap::ValueEnum;
use freenet::{
    config::{ConfigArgs, InlineGwConfig, NetworkArgs, SecretArgs, WebsocketApiArgs},
    dev_tool::TransportKeypair,
    local_node::NodeConfig,
    server::serve_client_api,
};
use freenet_ping_app::ping_client::{
    wait_for_get_response, wait_for_put_response, wait_for_subscribe_response,
};
use freenet_ping_types::{Ping, PingContractOptions};
use freenet_stdlib::{
    client_api::{ClientRequest, ContractRequest, ContractResponse, HostResponse, WebApi},
    prelude::*,
};
use futures::{FutureExt, future::BoxFuture};
use rand::{Rng, SeedableRng, random};
use std::io::{Read, Write};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, LazyLock, Mutex};
use std::{
    collections::HashSet,
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    path::{Path, PathBuf},
    time::Duration,
};

// Re-export test utilities for use in tests
pub use freenet::test_utils::{
    allocate_test_node_block, reserve_local_port_on_ip, test_ip_for_node,
};

/// Global lock to prevent concurrent contract compilation which causes race conditions
static COMPILE_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
use tokio::{select, time::sleep};
pub use tokio_tungstenite::{connect_async_with_config, tungstenite::protocol::WebSocketConfig};
use tracing::{Instrument, Level, info, span};

use serde::{Deserialize, Serialize};

const TARGET_DIR_VAR: &str = "CARGO_TARGET_DIR";

#[derive(Debug)]
pub struct PresetConfig {
    pub temp_dir: tempfile::TempDir,
}

pub fn get_free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

pub fn get_free_socket_addr() -> Result<SocketAddr> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?)
}

#[allow(clippy::too_many_arguments)]
pub async fn base_node_test_config(
    is_gateway: bool,
    gateways: Vec<String>,
    public_port: Option<u16>,
    ws_api_port: u16,
    data_dir_suffix: &str,
    base_tmp_dir: Option<&Path>,
    blocked_addresses: Option<Vec<SocketAddr>>,
) -> Result<(ConfigArgs, PresetConfig)> {
    base_node_test_config_with_ip(
        is_gateway,
        gateways,
        public_port,
        ws_api_port,
        data_dir_suffix,
        base_tmp_dir,
        blocked_addresses,
        None, // Use default LOCALHOST
    )
    .await
}

/// Same as `base_node_test_config` but allows specifying a custom bind IP address.
/// Use varied loopback IPs (e.g., 127.1.x.1) to ensure unique ring locations
/// when ObservedAddress derives location from IP.
#[allow(clippy::too_many_arguments)]
pub async fn base_node_test_config_with_ip(
    is_gateway: bool,
    gateways: Vec<String>,
    public_port: Option<u16>,
    ws_api_port: u16,
    data_dir_suffix: &str,
    base_tmp_dir: Option<&Path>,
    blocked_addresses: Option<Vec<SocketAddr>>,
    bind_ip: Option<Ipv4Addr>,
) -> Result<(ConfigArgs, PresetConfig)> {
    // Create RNG seeded from test name for reproducibility while maintaining isolation
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    data_dir_suffix.hash(&mut hasher);
    let seed = hasher.finish();
    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);

    base_node_test_config_with_rng(
        is_gateway,
        gateways,
        public_port,
        ws_api_port,
        data_dir_suffix,
        base_tmp_dir,
        blocked_addresses,
        bind_ip,
        &mut rng,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn base_node_test_config_with_rng<R: Rng>(
    is_gateway: bool,
    gateways: Vec<String>,
    public_port: Option<u16>,
    ws_api_port: u16,
    data_dir_suffix: &str,
    base_tmp_dir: Option<&Path>,
    blocked_addresses: Option<Vec<SocketAddr>>,
    bind_ip: Option<Ipv4Addr>,
    rng: &mut R,
) -> Result<(ConfigArgs, PresetConfig)> {
    if is_gateway {
        assert!(public_port.is_some());
    }

    let temp_dir = if let Some(base) = base_tmp_dir {
        tempfile::tempdir_in(base)?
    } else {
        tempfile::Builder::new().prefix(data_dir_suffix).tempdir()?
    };

    let key = TransportKeypair::new();
    let transport_keypair = temp_dir.path().join("private.pem");
    key.save(&transport_keypair)?;
    key.public().save(temp_dir.path().join("public.pem"))?;

    // Use provided bind_ip or default to LOCALHOST
    let network_bind_ip = bind_ip.unwrap_or(Ipv4Addr::LOCALHOST);

    let config = ConfigArgs {
        ws_api: WebsocketApiArgs {
            // WebSocket binds to same IP as network for test isolation (prevents port conflicts)
            address: Some(network_bind_ip.into()),
            ws_api_port: Some(ws_api_port),
            // All other ws_api args default (None). `..Default::default()` so a
            // new ws_api field (e.g. the per-user rate-limit fields, #4561) can't
            // break this test helper's compile.
            ..Default::default()
        },
        network_api: NetworkArgs {
            // Use varied IP for network socket to get unique ring locations
            public_address: Some(network_bind_ip.into()),
            public_port,
            is_gateway,
            skip_load_from_network: true,
            gateways: Some(gateways),
            gateway: None,
            location: Some(rng.random()),
            ignore_protocol_checking: true,
            address: Some(network_bind_ip.into()),
            network_port: public_port,
            min_connections: Some(1),
            max_connections: None,
            bandwidth_limit: None,
            blocked_addresses,
            event_loop_channel_capacity: None,
            transient_budget: None,
            // Use a longer TTL for tests (120s) to prevent connections from expiring
            // during test operations. The default 30s can cause flaky failures when
            // transient connections expire before being promoted or before operations complete.
            transient_ttl_secs: Some(120),
            total_bandwidth_limit: None,
            min_bandwidth_per_connection: None,
            streaming_threshold: None,
            ledbat_min_ssthresh: None,
            congestion_control: None,
            bbr_startup_rate: None,
            // Off whatever the node default is: these tests are not about QUIC.
            transport_quic: Some("off".to_string()),
            quic_max_paths: None,
            quic_data_percent: None,
            quic_ignore_crash_breaker: None,
            quic_floor_gate_percent: None,
        },
        config_paths: freenet::config::ConfigPathsArgs {
            config_dir: Some(temp_dir.path().to_path_buf()),
            data_dir: Some(temp_dir.path().to_path_buf()),
            log_dir: Some(temp_dir.path().to_path_buf()),
        },
        secrets: SecretArgs {
            transport_keypair: Some(transport_keypair),
            ..Default::default()
        },
        ..Default::default()
    };
    Ok((config, PresetConfig { temp_dir }))
}

pub fn gw_config_from_path(port: u16, path: &Path) -> Result<InlineGwConfig> {
    gw_config_from_path_with_ip(port, path, Ipv4Addr::LOCALHOST)
}

/// Same as `gw_config_from_path` but allows specifying a custom IP address.
/// Use this when the gateway binds to a varied loopback IP (e.g., 127.1.1.1)
/// to ensure peers can connect to the correct address.
pub fn gw_config_from_path_with_ip(port: u16, path: &Path, ip: Ipv4Addr) -> Result<InlineGwConfig> {
    // Create RNG seeded from path for reproducibility while maintaining isolation
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut hasher);
    let seed = hasher.finish();
    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    gw_config_from_path_with_rng(port, path, &mut rng, ip)
}

pub fn gw_config_from_path_with_rng<R: Rng>(
    port: u16,
    path: &Path,
    rng: &mut R,
    ip: Ipv4Addr,
) -> Result<InlineGwConfig> {
    Ok(InlineGwConfig {
        address: (ip, port).into(),
        location: Some(rng.random()),
        public_key_path: path.join("public.pem"),
    })
}

/// Wait for a node to have at least min_peers ring connections.
/// Uses NodeDiagnostics to check ring connections (not transport-level connections),
/// ensuring the CONNECT handshake has completed and peers are promoted to the ring.
/// Returns the number of ring-connected peers on success.
pub async fn wait_for_node_connected(
    client: &mut WebApi,
    node_name: &str,
    min_peers: usize,
    timeout_secs: u64,
) -> Result<usize> {
    use freenet_stdlib::client_api::{NodeDiagnosticsConfig, NodeQuery, QueryResponse};

    let start = std::time::Instant::now();
    let timeout_duration = Duration::from_secs(timeout_secs);
    let config = NodeDiagnosticsConfig {
        include_node_info: false,
        include_network_info: false,
        include_subscriptions: false,
        contract_keys: vec![],
        include_system_metrics: true,
        include_detailed_peer_info: false,
        include_subscriber_peer_ids: false,
    };

    loop {
        if start.elapsed() > timeout_duration {
            return Err(anyhow!(
                "{} failed to get {} ring connection(s) within {}s",
                node_name,
                min_peers,
                timeout_secs
            ));
        }

        // Query diagnostics for ring connection count
        if let Err(e) = client
            .send(ClientRequest::NodeQueries(NodeQuery::NodeDiagnostics {
                config: config.clone(),
            }))
            .await
        {
            tracing::warn!("{}: Failed to send diagnostics query: {}", node_name, e);
            sleep(Duration::from_millis(500)).await;
            continue;
        }

        // Wait for response with short timeout
        match tokio::time::timeout(Duration::from_secs(5), client.recv()).await {
            Ok(Ok(HostResponse::QueryResponse(QueryResponse::NodeDiagnostics(response)))) => {
                if let Some(metrics) = &response.system_metrics {
                    let ring_count = metrics.active_connections as usize;
                    if ring_count >= min_peers {
                        tracing::info!(
                            "{}: {} ring connection(s) after {:?}",
                            node_name,
                            ring_count,
                            start.elapsed()
                        );
                        return Ok(ring_count);
                    }
                    tracing::debug!(
                        "{}: Only {} ring connection(s), waiting for {}...",
                        node_name,
                        ring_count,
                        min_peers
                    );
                }
            }
            Ok(Ok(_other)) => {
                // Ignore other messages (e.g. UpdateNotification)
            }
            Ok(Err(e)) => {
                tracing::warn!("{}: Error receiving response: {}", node_name, e);
            }
            Err(_) => {
                // Timeout on recv - retry
            }
        }

        sleep(Duration::from_millis(500)).await;
    }
}

pub fn ping_states_equal(a: &Ping, b: &Ping) -> bool {
    if a.len() != b.len() {
        return false;
    }
    for key in a.keys() {
        if !b.contains_key(key) {
            return false;
        }
    }
    true
}

pub const PACKAGE_DIR: &str = env!("CARGO_MANIFEST_DIR");
pub const PATH_TO_CONTRACT: &str = "../contracts/ping";
const WASM_FILE_NAME: &str = "freenet-ping-contract";
pub const APP_TAG: &str = "ping-app";

/// WebSocket configuration with increased message size limit to match server (100MB)
pub fn ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(100 * 1024 * 1024)) // 100MB to match server
        .max_frame_size(Some(16 * 1024 * 1024)) // 16MB frames
}

/// Creates a NodeConfig with test-appropriate defaults.
/// Disables relay readiness gating (which requires a minimum number of ring connections
/// before a node will route non-CONNECT operations). Small test topologies can never
/// reach the production threshold, so this must be disabled.
pub async fn test_node_config(config: freenet::config::Config) -> Result<NodeConfig> {
    let mut nc = NodeConfig::new(config).await?;
    nc.relay_ready_connections(Some(0));
    Ok(nc)
}

pub async fn connect_ws_client(ws_port: u16) -> Result<WebApi> {
    let uri = format!("ws://127.0.0.1:{ws_port}/v1/contract/command?encodingProtocol=native");
    let (stream, _) = connect_async_with_config(&uri, Some(ws_config()), false).await?;
    Ok(WebApi::start(stream))
}

/// Connect to a WebSocket endpoint with streaming enabled and retry logic.
pub async fn connect_ws_with_retry_streaming(
    ip: std::net::Ipv4Addr,
    ws_port: u16,
    node_name: &str,
    timeout_secs: u64,
) -> Result<WebApi> {
    let uri =
        format!("ws://{ip}:{ws_port}/v1/contract/command?encodingProtocol=native&streaming=true");
    connect_ws_with_retry(&uri, node_name, timeout_secs).await
}

/// Connect to a WebSocket endpoint with retry logic.
/// Retries connection attempts until successful or timeout is reached.
pub async fn connect_ws_with_retry(
    uri: &str,
    node_name: &str,
    timeout_secs: u64,
) -> Result<WebApi> {
    let start = std::time::Instant::now();
    let timeout_duration = Duration::from_secs(timeout_secs);
    let mut attempt = 0;

    loop {
        attempt += 1;
        match connect_async_with_config(uri, Some(ws_config()), false).await {
            Ok((stream, _)) => {
                tracing::info!(
                    "{}: WebSocket connected after {} attempts ({:?})",
                    node_name,
                    attempt,
                    start.elapsed()
                );
                return Ok(WebApi::start(stream));
            }
            Err(e) => {
                if start.elapsed() > timeout_duration {
                    return Err(anyhow!(
                        "{}: Failed to connect to WebSocket after {}s: {}",
                        node_name,
                        timeout_secs,
                        e
                    ));
                }
                tracing::debug!(
                    "{}: Connection attempt {} failed: {}, retrying...",
                    node_name,
                    attempt,
                    e
                );
                sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// Builds and packages a contract or delegate.
///
/// This tool will build the WASM contract or delegate and publish it to the network.
#[derive(clap::Parser, Clone, Debug)]
pub struct BuildToolConfig {
    /// Compile the contract or delegate with specific features.
    #[arg(long)]
    pub(crate) features: Option<String>,

    // /// Compile the contract or delegate with a specific API version.
    // #[arg(long, value_parser = parse_version, default_value_t=Version::new(0, 0, 1))]
    // pub(crate) version: Version,
    /// Output object type.
    #[arg(long, value_enum, default_value_t=PackageType::default())]
    pub(crate) package_type: PackageType,

    /// Compile in debug mode instead of release.
    #[arg(long)]
    pub(crate) debug: bool,
}

#[derive(Default, Debug, Clone, Copy, ValueEnum)]
pub(crate) enum PackageType {
    #[default]
    Contract,
    Delegate,
}

const CONTRACT_EXTRA_FEATURES: [&str; 1] = ["contract"];
const NO_EXTRA_FEATURES: [&str; 0] = [];

impl PackageType {
    pub fn feature(&self) -> &'static str {
        match self {
            PackageType::Contract => "freenet-main-contract",
            PackageType::Delegate => "freenet-main-delegate",
        }
    }

    pub fn extra_features(&self) -> &'static [&'static str] {
        match self {
            PackageType::Contract => &CONTRACT_EXTRA_FEATURES,
            PackageType::Delegate => &NO_EXTRA_FEATURES,
        }
    }
}

impl std::fmt::Display for PackageType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PackageType::Contract => write!(f, "contract"),
            PackageType::Delegate => write!(f, "delegate"),
        }
    }
}

pub fn load_contract(
    contract_path: &PathBuf,
    params: Parameters<'static>,
) -> anyhow::Result<ContractContainer> {
    let contract_bytes = WrappedContract::new(
        Arc::new(ContractCode::from(compile_contract(contract_path)?)),
        params,
    );
    let contract = ContractContainer::Wasm(ContractWasmAPIVersion::V1(contract_bytes));
    Ok(contract)
}

const WASM_TARGET: &str = "wasm32-unknown-unknown";
fn compile_options(cli_config: &BuildToolConfig) -> impl Iterator<Item = String> {
    let release: &[&str] = if cli_config.debug {
        &[]
    } else {
        &["--release"]
    };
    let feature_list = cli_config
        .features
        .iter()
        .flat_map(|s| {
            s.split(',')
                .filter(|p| *p != cli_config.package_type.feature() && *p != "contract")
        })
        .chain([cli_config.package_type.feature()])
        .chain(cli_config.package_type.extra_features().iter().copied());
    let features = [
        "--features".to_string(),
        feature_list.collect::<Vec<_>>().join(","),
    ];
    features
        .into_iter()
        .chain(release.iter().map(|s| s.to_string()))
}
// TODO: refactor so we share the implementation with fdev (need to extract to )
fn ensure_target_dir_env() {
    if std::env::var(TARGET_DIR_VAR).is_err() {
        let workspace_dir = std::env::var("CARGO_WORKSPACE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| find_workspace_root());
        let target_dir = workspace_dir.join("target");
        // SAFETY: test environment, called before any threads are spawned
        unsafe { std::env::set_var(TARGET_DIR_VAR, &target_dir) };
    }
}

fn find_workspace_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .ancestors()
        .find(|dir| {
            let cargo_toml = dir.join("Cargo.toml");
            cargo_toml.exists()
                && std::fs::read_to_string(&cargo_toml)
                    .map(|contents| contents.contains("[workspace]"))
                    .unwrap_or(false)
        })
        .expect("Could not determine workspace root from manifest directory")
        .to_path_buf()
}

fn compile_contract(contract_path: &PathBuf) -> anyhow::Result<Vec<u8>> {
    // Acquire lock to prevent concurrent compilations which cause race conditions
    let _lock = COMPILE_LOCK.lock().unwrap();

    ensure_target_dir_env();
    println!("module path: {contract_path:?}");
    let target = std::env::var(TARGET_DIR_VAR)
        .map_err(|_| anyhow::anyhow!("CARGO_TARGET_DIR should be set"))?;
    println!("trying to compile the test contract, target: {target}");

    compile_rust_wasm_lib(
        &BuildToolConfig {
            features: None,
            package_type: PackageType::Contract,
            // Use release builds - debug WASM is ~12MB vs ~186KB for release,
            // which exceeds WebSocket message size limits when serialized
            debug: false,
        },
        contract_path,
    )?;

    let output_file = Path::new(&target)
        .join(WASM_TARGET)
        .join("release")
        .join(WASM_FILE_NAME.replace('-', "_"))
        .with_extension("wasm");
    println!("output file: {output_file:?}");
    Ok(std::fs::read(output_file)?)
}

fn compile_rust_wasm_lib(cli_config: &BuildToolConfig, work_dir: &Path) -> anyhow::Result<()> {
    const RUST_TARGET_ARGS: &[&str] = &["build", "--lib", "--target"];
    use std::io::IsTerminal;
    let comp_opts = compile_options(cli_config).collect::<Vec<_>>();
    let cmd_args = if std::io::stdout().is_terminal() && std::io::stderr().is_terminal() {
        RUST_TARGET_ARGS
            .iter()
            .copied()
            .chain([WASM_TARGET, "--color", "always"])
            .chain(comp_opts.iter().map(|s| s.as_str()))
            .collect::<Vec<_>>()
    } else {
        RUST_TARGET_ARGS
            .iter()
            .copied()
            .chain([WASM_TARGET])
            .chain(comp_opts.iter().map(|s| s.as_str()))
            .collect::<Vec<_>>()
    };

    let package_type = cli_config.package_type;
    println!("Compiling {package_type} with rust");
    let child = Command::new("cargo")
        .args(&cmd_args)
        .current_dir(work_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            eprintln!("Error while executing cargo command: {e}");
            anyhow::anyhow!("Error while executing cargo command: {e}")
        })?;
    pipe_std_streams(child)?;
    Ok(())
}

pub(crate) fn pipe_std_streams(mut child: Child) -> anyhow::Result<()> {
    let c_stdout = child.stdout.take().expect("Failed to open command stdout");
    let c_stderr = child.stderr.take().expect("Failed to open command stderr");

    let write_child_stderr = move || -> anyhow::Result<()> {
        use std::io::BufRead;
        let mut stderr = io::stderr();
        let reader = std::io::BufReader::new(c_stderr);
        for line in reader.lines() {
            let line = line?;
            writeln!(stderr, "{line}")?;
        }
        Ok(())
    };

    let write_child_stdout = move || -> anyhow::Result<()> {
        use std::io::BufRead;
        let mut stdout = io::stdout();
        let reader = std::io::BufReader::new(c_stdout);
        for line in reader.lines() {
            let line = line?;
            writeln!(stdout, "{line}")?;
        }
        Ok(())
    };
    std::thread::spawn(write_child_stdout);
    std::thread::spawn(write_child_stderr);

    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    anyhow::bail!("exit with status: {status}");
                }
                break;
            }
            Ok(None) => {
                std::thread::sleep(Duration::from_millis(500));
            }
            Err(err) => {
                return Err(err.into());
            }
        }
    }

    Ok(())
}

pub async fn deploy_contract(
    client: &mut WebApi,
    initial_ping_state: Ping,
    options: &PingContractOptions,
    subscribe: bool,
) -> Result<ContractKey> {
    let path_to_code = PathBuf::from(PACKAGE_DIR).join(PATH_TO_CONTRACT);
    let code = std::fs::read(path_to_code)?;
    let params = Parameters::from(serde_json::to_vec(options)?);
    let container = ContractContainer::try_from((code, &params))?;
    let contract_key = container.key();

    let wrapped_state = WrappedState::new(serde_json::to_vec(&initial_ping_state)?);

    client
        .send(ClientRequest::ContractOp(ContractRequest::Put {
            contract: container,
            state: wrapped_state,
            related_contracts: RelatedContracts::new(),
            subscribe,
            blocking_subscribe: false,
        }))
        .await?;
    wait_for_put_response(client, &contract_key)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to deploy contract: {}", e))
}

pub async fn subscribe_to_contract(client: &mut WebApi, key: ContractKey) -> Result<()> {
    client
        .send(ClientRequest::ContractOp(ContractRequest::Subscribe {
            key: *key.id(),
            summary: None,
        }))
        .await?;
    wait_for_subscribe_response(client, &key)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to subscribe to contract: {}", e))
}

pub async fn get_contract_state(
    client: &mut WebApi,
    key: ContractKey,
    fetch_contract: bool,
) -> Result<Ping> {
    client
        .send(ClientRequest::ContractOp(ContractRequest::Get {
            key: *key.id(),
            return_contract_code: fetch_contract,
            subscribe: false,
            blocking_subscribe: false,
        }))
        .await?;
    wait_for_get_response(client, &key)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to get contract state: {}", e))
}

/// Polls `client`'s view of the contract until its state contains
/// `expected_name`, failing once `timeout` elapses.
///
/// Use this instead of a fixed sleep followed by a one-shot assert when
/// waiting for an update to propagate: under CI load propagation time varies,
/// and a fixed sleep either wastes time or fails a correct run (#4910).
///
/// The deadline is hard: each GET is bounded by the time remaining, and on
/// timeout the error reports the keys last observed. Keep `timeout` short:
/// a generous one gives slower background repair paths time to deliver the
/// update, which can hide a broken live delivery path.
///
/// Success means the update reached `client`'s node only while `client`
/// holds a subscription to the contract: then the node serves these GETs
/// from its local copy (`is_receiving_updates`) instead of the network.
///
/// Do not reuse `client` after an `Err`: a GET abandoned at the deadline may
/// still answer later, and a following GET could accept that stale response.
pub async fn wait_for_ping_entry(
    client: &mut WebApi,
    key: ContractKey,
    expected_name: &str,
    timeout: Duration,
) -> Result<Ping> {
    const POLL_INTERVAL: Duration = Duration::from_secs(1);
    let start = tokio::time::Instant::now();
    let deadline = start + timeout;
    let mut polls = 0u32;
    let mut last_keys: Option<Vec<String>> = None;
    let mut get_in_flight_at_deadline = false;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            anyhow::bail!(
                "ping entry '{expected_name}' not observed within {timeout:?} \
                 ({polls} polls, {:?} elapsed, GET in flight at deadline: \
                 {get_in_flight_at_deadline}); last observed keys: {last_keys:?}",
                start.elapsed()
            );
        }
        match tokio::time::timeout(remaining, get_contract_state(client, key, false)).await {
            Ok(Ok(state)) => {
                polls += 1;
                if state.contains_key(expected_name) {
                    // eprintln, not tracing: these tests install no subscriber.
                    // The elapsed time is the signal for propagation drift; it
                    // shows in --no-capture runs and in a failing test's output.
                    eprintln!(
                        "observed ping entry '{expected_name}' after {:?} ({polls} polls)",
                        start.elapsed()
                    );
                    return Ok(state);
                }
                last_keys = Some(state.keys().cloned().collect());
            }
            Ok(Err(e)) => {
                return Err(e.context(format!(
                    "GET failed after {:?} while waiting for ping entry '{expected_name}'",
                    start.elapsed()
                )));
            }
            // The GET itself ran past the deadline; the next iteration bails.
            Err(_) => {
                get_in_flight_at_deadline = true;
                continue;
            }
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        sleep(POLL_INTERVAL.min(remaining)).await;
    }
}

pub async fn update_contract_state(
    client: &mut WebApi,
    key: ContractKey,
    delta: Ping,
) -> Result<()> {
    let delta_bytes = serde_json::to_vec(&delta)?;
    client
        .send(ClientRequest::ContractOp(ContractRequest::Update {
            key,
            data: UpdateData::Delta(StateDelta::from(delta_bytes)),
        }))
        .await?;
    // Note: Update typically doesn't have a direct response confirming the update itself,
    // propagation is checked by subsequent Gets or via subscription updates.
    Ok(())
}

pub async fn get_all_ping_states(
    client_gw: &mut WebApi,
    client_node1: &mut WebApi,
    client_node2: &mut WebApi,
    key: ContractKey,
) -> Result<(Ping, Ping, Ping)> {
    tracing::debug!("Querying all nodes for current state (key: {})...", key);

    client_gw
        .send(ClientRequest::ContractOp(ContractRequest::Get {
            key: *key.id(),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        }))
        .await?;

    client_node1
        .send(ClientRequest::ContractOp(ContractRequest::Get {
            key: *key.id(),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        }))
        .await?;

    client_node2
        .send(ClientRequest::ContractOp(ContractRequest::Get {
            key: *key.id(),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        }))
        .await?;

    let state_gw = tokio::time::timeout(
        Duration::from_secs(15),
        wait_for_get_response(client_gw, &key),
    )
    .await
    .map_err(|_| anyhow!("Gateway get request timed out"))?;

    let state_node1 = tokio::time::timeout(
        Duration::from_secs(15),
        wait_for_get_response(client_node1, &key),
    )
    .await
    .map_err(|_| anyhow!("Node1 get request timed out"))?;

    let state_node2 = tokio::time::timeout(
        Duration::from_secs(15),
        wait_for_get_response(client_node2, &key),
    )
    .await
    .map_err(|_| anyhow!("Node2 get request timed out"))?;

    let ping_gw = state_gw.map_err(|e| anyhow!("Failed to get gateway state: {}", e))?;
    let ping_node1 = state_node1.map_err(|e| anyhow!("Failed to get node1 state: {}", e))?;
    let ping_node2 = state_node2.map_err(|e| anyhow!("Failed to get node2 state: {}", e))?;

    tracing::debug!(
        "Received states: GW: {:?}, N1: {:?}, N2: {:?}",
        ping_gw.keys(),
        ping_node1.keys(),
        ping_node2.keys()
    );

    Ok((ping_gw, ping_node1, ping_node2))
}

/// 32-byte XChaCha20-Poly1305 cipher used by the freenet-ping integration
/// tests when issuing `RegisterDelegate` calls. Servers running
/// freenet-core >= 0.2.59 generate per-write nonces (PR #4143) and replaced
/// the world-known `DelegateRequest::DEFAULT_CIPHER` constant in
/// freenet-stdlib 0.8.0 with per-node auto-persisted ciphers. Tests no
/// longer have a stdlib constant to seed `RegisterDelegate`, so they
/// supply this arbitrary-but-fixed value instead.
pub const TEST_DELEGATE_CIPHER: [u8; 32] = [
    0x5b, 0x73, 0x12, 0xe8, 0xc4, 0x9a, 0x60, 0x2f, 0x88, 0x14, 0xd7, 0x33, 0x16, 0xaa, 0x4e, 0x91,
    0x07, 0x6b, 0x55, 0xd2, 0x3e, 0xfb, 0x80, 0x29, 0x1c, 0xa5, 0xee, 0x44, 0x6f, 0x32, 0x18, 0xbd,
];

/// 24-byte nonce field. The server ignores it entirely: per-write nonces
/// landed in #4143, and since #4146 `register_delegate` discards the
/// client-supplied cipher/nonce outright, so this value never reaches any
/// encrypt or decrypt path. Any constant works.
pub const TEST_DELEGATE_NONCE: [u8; 24] = [0u8; 24];
