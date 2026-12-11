//! Code generation for `#[freenet_test]` macro

use crate::parser::{AggregateEventsMode, FreenetTestArgs};
use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{ItemFn, LitInt, LitStr, Result};

/// Get the configured location for a node or fall back to randomness.
fn node_location(args: &FreenetTestArgs, idx: usize, label: &str) -> TokenStream {
    if let Some(config) = args.node_configs.get(label)
        && let Some(expr) = &config.location_expr
    {
        let label_lit = LitStr::new(label, proc_macro2::Span::call_site());
        return quote! {{
            let value: f64 = (#expr);
            if !(0.0..=1.0).contains(&value) {
                panic!(
                    "node '{}' location {} is out of range [0.0, 1.0]",
                    #label_lit, value
                );
            }
            value
        }};
    }

    if let Some(ref locations) = args.node_locations {
        let value = locations[idx];
        return quote! { #value };
    }

    if args.node_locations_fn.is_some() {
        let idx_lit = syn::Index::from(idx);
        return quote! {{
            if let Some(ref locs) = __node_locations {
                locs[#idx_lit]
            } else {
                rand::Rng::random(&mut rand::rng())
            }
        }};
    }

    quote! { rand::Rng::random(&mut rand::rng()) }
}

/// Generate node location initialization (literal list or function).
fn generate_node_locations_init(args: &FreenetTestArgs) -> TokenStream {
    let node_count = args.nodes.len();

    if let Some(ref fn_path) = args.node_locations_fn {
        quote! {
            let __node_locations: Option<Vec<f64>> = {
                let locs = #fn_path();
                if locs.len() != #node_count {
                    return Err(anyhow::anyhow!(
                        "node_locations_fn returned {} locations, expected {}",
                        locs.len(),
                        #node_count
                    ));
                }
                for (idx, loc) in locs.iter().enumerate() {
                    if !(0.0..=1.0).contains(loc) {
                        return Err(anyhow::anyhow!(
                            "node_locations_fn value at index {} is out of range: {} (must be in [0.0, 1.0])",
                            idx,
                            loc
                        ));
                    }
                }
                Some(locs)
            };
        }
    } else if let Some(ref locations) = args.node_locations {
        let values: Vec<_> = locations.iter().map(|loc| quote! { #loc }).collect();
        quote! {
            let __node_locations: Option<Vec<f64>> = Some(vec![#(#values),*]);
        }
    } else {
        quote! {
            let __node_locations: Option<Vec<f64>> = None;
        }
    }
}

/// Helper to determine if a node is a gateway
fn is_gateway(args: &FreenetTestArgs, node_label: &str, node_idx: usize) -> bool {
    if let Some(ref gateways) = args.gateways {
        // Explicit gateway list provided - check if this node is in it
        gateways.contains(&node_label.to_string())
    } else {
        // No explicit list - first node is gateway (backward compatibility)
        node_idx == 0
    }
}

/// Generate the expanded test code from the macro attributes and test function
/// The contract every `#[freenet_test]` pre-builds, listed or not.
pub(crate) const ALWAYS_PRECOMPILED_CONTRACT: &str = "test-contract-integration";

pub fn generate_test_code(args: FreenetTestArgs, input_fn: ItemFn) -> Result<TokenStream> {
    let test_fn_name = &input_fn.sig.ident;
    let inner_fn_name = format_ident!("{}_inner", test_fn_name);
    let attrs = &input_fn.attrs;

    // Extract test body
    let test_body = &input_fn.block;

    // Generate node setup code
    let node_setup = generate_node_setup(&args);
    let node_locations_init = generate_node_locations_init(&args);

    // Extract values before configs are moved
    let value_extraction = generate_value_extraction(&args);

    // Build nodes and collect flush handles
    let node_builds = generate_node_builds(&args);

    // Generate TestContext creation with flush handles
    let context_creation = generate_context_creation_with_handles(&args);

    // Generate node startup tasks (runs already-built nodes)
    let node_tasks = generate_node_tasks(&args);

    // Generate test coordination with select!
    let test_coordination = generate_test_coordination(&args, &inner_fn_name);

    // Generate failure reporting
    let failure_reporting = generate_failure_reporting(&args);

    // Build the complete generated code
    let log_level = &args.log_level;
    let precompile_contracts = &args.precompile_contracts;
    let precompile_delegates = &args.precompile_delegates;
    let always_precompiled = ALWAYS_PRECOMPILED_CONTRACT;

    // Generate tokio::test attribute with configuration
    let tokio_attr = generate_tokio_attr(&args);

    let generated = quote! {
        #tokio_attr
        #(#attrs)*
        async fn #test_fn_name() -> freenet::test_utils::TestResult {
            use freenet::test_utils::{TestContext, TestLogger, NodeInfo};
            use std::time::{Duration, Instant};
            use tokio::select;
            use anyhow::anyhow;

            // 0. Pre-compile test contract WASM before any timeout starts.
            // On CI, `cargo build --target wasm32-unknown-unknown` can take 30-60s
            // on cold cache; doing it inside the test timeout causes false failures.
            // Note: "test-contract-integration" is the standard contract used by all
            // #[freenet_test] tests. A test that loads any other contract or a
            // delegate names it in `precompile_contracts` / `precompile_delegates`,
            // since the test body runs inside the timeout (#6784).
            // `eprintln!`, not `tracing`: no subscriber exists yet, so a warning
            // here would vanish and a failed pre-build would surface only as a
            // timeout later.
            if let Err(e) = freenet::test_utils::ensure_contract_compiled(#always_precompiled) {
                eprintln!("Failed to pre-compile test contract (will retry inside test): {}", e);
            }
            #(
                if let Err(e) = freenet::test_utils::ensure_contract_compiled(#precompile_contracts) {
                    eprintln!("Failed to pre-compile contract {} (will retry inside test): {}", #precompile_contracts, e);
                }
            )*
            #(
                if let Err(e) = freenet::test_utils::ensure_delegate_compiled(#precompile_delegates) {
                    eprintln!("Failed to pre-compile delegate {} (will retry inside test): {}", #precompile_delegates, e);
                }
            )*

            // 1. Setup TestLogger
            let mut __test_logger = TestLogger::new().with_json().with_level(#log_level);
            if std::env::var_os("FREENET_TEST_LOG_DISABLE_JSON").is_some() {
                __test_logger = __test_logger.with_pretty();
            }
            let _logger = __test_logger.init();

            tracing::info!("Starting test: {}", stringify!(#test_fn_name));

            // 2. Create node configurations
            #node_locations_init
            #node_setup

            // 3. Extract values before configs are moved
            #value_extraction

            // 4. Build nodes and collect flush handles
            #node_builds

            // 5. Build TestContext with flush handles
            #context_creation

            // 6. Start node tasks (run already-built nodes)
            #node_tasks

            // 7. Run test with coordination
            // Note: Catching panics in async code while maintaining Send bounds
            // and avoiding ctx move issues is complex. For now, use Result-based
            // errors (bail!, ensure!) for best diagnostics.
            let test_result = {
                #test_coordination
            };

            // 8. Handle failure reporting
            #failure_reporting

            test_result
        }

        // User's test body as inner function
        async fn #inner_fn_name(ctx: &mut TestContext) -> freenet::test_utils::TestResult #test_body
    };

    Ok(generated)
}

/// Generate node configuration setup code
fn generate_node_setup(args: &FreenetTestArgs) -> TokenStream {
    let mut setup_code = Vec::new();
    let node_count = args.nodes.len();
    let node_count_lit = LitInt::new(&node_count.to_string(), proc_macro2::Span::call_site());

    // First, allocate a unique block of node indices for this test.
    // This ensures parallel tests use non-overlapping IP address ranges.
    setup_code.push(quote! {
        // Allocate unique global node indices to prevent IP collisions in parallel tests
        let __base_node_idx = freenet::test_utils::allocate_test_node_block(#node_count_lit);
        tracing::debug!("Test allocated global node indices starting at {}", __base_node_idx);
    });

    // Generate all keypairs upfront and verify uniqueness
    // This prevents rare RNG collisions from causing confusing test failures
    setup_code.push(quote! {
        // Generate all transport keypairs upfront
        let __keypairs: Vec<freenet::dev_tool::TransportKeypair> = (0..#node_count_lit)
            .map(|_| freenet::dev_tool::TransportKeypair::new())
            .collect();

        // Verify all public keys are unique (sanity check against RNG issues)
        // Note: We use the full public key for comparison (via its Hash impl),
        // NOT the Display string which only captures 12 bytes of the DER encoding.
        {
            let mut seen_keys = std::collections::HashSet::<freenet::dev_tool::TransportPublicKey>::new();
            for (idx, keypair) in __keypairs.iter().enumerate() {
                if !seen_keys.insert(keypair.public().clone()) {
                    return Err(anyhow::anyhow!(
                        "FATAL: Generated duplicate transport keypair for node {} (key: {}). \
                         This indicates an RNG issue in the test environment. \
                         Please report this to the Freenet developers.",
                        idx,
                        keypair.public()
                    ));
                }
            }
            tracing::debug!("Verified {} unique transport keypairs", #node_count_lit);
        }
    });

    for (idx, node_label) in args.nodes.iter().enumerate() {
        let config_var = format_ident!("config_{}", idx);
        let temp_var = format_ident!("temp_{}", idx);
        let is_gw = is_gateway(args, node_label, idx);
        let idx_lit = LitInt::new(&idx.to_string(), proc_macro2::Span::call_site());

        if is_gw {
            // Gateway node configuration
            // Use varied loopback IPs for public_address so each node gets a unique ring location
            // (Location is derived from IP address, masking the last byte)
            // Actual socket binding is on 127.0.0.1 (LOCALHOST)
            let location_expr = node_location(args, idx, node_label);
            let network_port_var = format_ident!("network_port_{}", idx);
            let ws_port_var_local = format_ident!("ws_port_{}", idx);
            let node_ip_var = format_ident!("node_ip_{}", idx);
            setup_code.push(quote! {
                // Use varied loopback IPs (127.x.y.1) for both socket binding and location calculation
                let #node_ip_var = freenet::test_utils::test_ip_for_node(__base_node_idx + #idx_lit);
                // Reserve network port on the varied IP to match the socket binding address
                let #network_port_var = freenet::test_utils::reserve_local_port_on_ip(#node_ip_var)?;
                // WebSocket listener also uses varied IP for test isolation
                let #ws_port_var_local = freenet::test_utils::reserve_local_port_on_ip(#node_ip_var)?;
                let (#config_var, #temp_var) = {
                    let temp_dir = tempfile::tempdir()?;
                    let key = &__keypairs[#idx_lit];
                    let transport_keypair = temp_dir.path().join("private.pem");
                    key.save(&transport_keypair)?;
                    key.public().save(temp_dir.path().join("public.pem"))?;

                    let network_port = #network_port_var;
                    let ws_port = #ws_port_var_local;
                    let node_ip = #node_ip_var;

                    let location: f64 = #location_expr;

                    let config = freenet::config::ConfigArgs {
                        ws_api: freenet::config::WebsocketApiArgs {
                            // Bind to varied IP for test isolation (prevents port conflicts in parallel tests)
                            address: Some(node_ip.into()),
                            ws_api_port: Some(ws_port),
                            // All other ws_api args default (None) for tests. Use
                            // `..Default::default()` rather than listing each field
                            // so a new ws_api arg can't break this macro's compile
                            // (the per-user rate-limit fields, #4561, did exactly
                            // that before this change).
                            ..Default::default()
                        },
                        network_api: freenet::config::NetworkArgs {
                            // Use varied IP for public_address (affects location calculation)
                            public_address: Some(node_ip.into()),
                            public_port: Some(network_port),
                            is_gateway: true,
                            // QUIC off unless a test asks for it, whatever the
                            // node default is, as the simulation harness does.
                            transport_quic: Some("off".to_string()),
                            skip_load_from_network: true,
                            gateways: Some(vec![]),
                            location: Some(location),
                            ignore_protocol_checking: true,
                            // Bind to the same varied IP so ObservedAddress reports consistent address
                            address: Some(node_ip.into()),
                            network_port: Some(network_port),
                            min_connections: None,
                            max_connections: None,
                            bandwidth_limit: None,
                            blocked_addresses: None,
                            transient_budget: None,
                            transient_ttl_secs: None,
                            total_bandwidth_limit: None,
                            min_bandwidth_per_connection: None,
                            ..Default::default()
                        },
                        config_paths: freenet::config::ConfigPathsArgs {
                            config_dir: Some(temp_dir.path().to_path_buf()),
                            data_dir: Some(temp_dir.path().to_path_buf()),
                            log_dir: Some(temp_dir.path().to_path_buf()),
                        },
                        secrets: freenet::config::SecretArgs {
                            transport_keypair: Some(transport_keypair),
                            ..Default::default()
                        },
                        // Harness nodes run in Network mode, where the local
                        // event log is OFF by default (#4968). The failure
                        // report this macro emits reads that log back
                        // (`generate_failure_report` -> `aggregate_events` ->
                        // `event_log_path`), so without this opt-in the event
                        // section of every failing test's report is silently
                        // empty. Diagnostics are the whole point of the log in
                        // a test, and a temp-dir node pays none of the disk
                        // cost that made it opt-in for real peers. See #4972.
                        enable_event_log: Some(true),
                        ..Default::default()
                    };

                    (config, temp_dir)
                };
            });
        }
    }

    // Second pass: Generate gateway info variables
    // We need these for both auto_connect_peers and backward compatibility
    // Note: address is LOCALHOST for actual connectivity, but public_address (varied IP) affects location
    for (idx, node_label) in args.nodes.iter().enumerate() {
        let is_gw = is_gateway(args, node_label, idx);
        if is_gw {
            let gateway_info_var = format_ident!("gateway_info_{}", idx);
            let config_var = format_ident!("config_{}", idx);
            let temp_var = format_ident!("temp_{}", idx);

            setup_code.push(quote! {
                let #gateway_info_var = freenet::config::InlineGwConfig {
                    // Use the varied IP for connectivity (same as what the gateway binds to)
                    address: (#config_var.network_api.address.unwrap(), #config_var.network_api.public_port.unwrap()).into(),
                    location: #config_var.network_api.location,
                    public_key_path: #temp_var.path().join("public.pem"),
                };
            });
        }
    }

    // Third pass: Generate peer configurations (non-gateway nodes)
    for (idx, node_label) in args.nodes.iter().enumerate() {
        let config_var = format_ident!("config_{}", idx);
        let temp_var = format_ident!("temp_{}", idx);
        let is_gw = is_gateway(args, node_label, idx);
        let idx_lit = LitInt::new(&idx.to_string(), proc_macro2::Span::call_site());

        if !is_gw {
            let location_expr = node_location(args, idx, node_label);
            // Collect gateway info variables to serialize
            let gateways_config = if args.auto_connect_peers {
                // Collect all gateway_info_X variables
                let gateway_vars: Vec<_> = args
                    .nodes
                    .iter()
                    .enumerate()
                    .filter(|(gw_idx, gw_label)| is_gateway(args, gw_label, *gw_idx))
                    .map(|(gw_idx, _)| format_ident!("gateway_info_{}", gw_idx))
                    .collect();

                quote! {
                    Some(vec![
                        #(serde_json::to_string(&#gateway_vars)?),*
                    ])
                }
            } else {
                // Backward compatibility: use first gateway only
                let first_gateway_idx = args
                    .nodes
                    .iter()
                    .enumerate()
                    .find(|(gw_idx, gw_label)| is_gateway(args, gw_label, *gw_idx))
                    .map(|(gw_idx, _)| gw_idx)
                    .expect("At least one gateway must exist");

                let first_gateway_var = format_ident!("gateway_info_{}", first_gateway_idx);

                quote! {
                    Some(vec![serde_json::to_string(&#first_gateway_var)?])
                }
            };

            // Peer node configuration
            // Use varied loopback IPs for public_address so each node gets a unique ring location
            // (Location is derived from IP address, masking the last byte)
            // Socket binding is on the varied IP to match reserved port
            let network_port_var = format_ident!("network_port_{}", idx);
            let ws_port_var_local = format_ident!("ws_port_{}", idx);
            let node_ip_var = format_ident!("node_ip_{}", idx);
            setup_code.push(quote! {
                // Use varied loopback IPs (127.x.y.1) for both socket binding and location calculation
                let #node_ip_var = freenet::test_utils::test_ip_for_node(__base_node_idx + #idx_lit);
                // Reserve network port on the varied IP to match the socket binding address
                let #network_port_var = freenet::test_utils::reserve_local_port_on_ip(#node_ip_var)?;
                // WebSocket listener also uses varied IP for test isolation
                let #ws_port_var_local = freenet::test_utils::reserve_local_port_on_ip(#node_ip_var)?;
                let (#config_var, #temp_var) = {
                    let temp_dir = tempfile::tempdir()?;
                    let key = &__keypairs[#idx_lit];
                    let transport_keypair = temp_dir.path().join("private.pem");
                    key.save(&transport_keypair)?;
                    key.public().save(temp_dir.path().join("public.pem"))?;

                    let node_ip = #node_ip_var;
                    let network_port = #network_port_var;
                    let ws_port = #ws_port_var_local;

                    let location: f64 = #location_expr;

                    let config = freenet::config::ConfigArgs {
                        ws_api: freenet::config::WebsocketApiArgs {
                            // Bind to varied IP for test isolation (prevents port conflicts in parallel tests)
                            address: Some(node_ip.into()),
                            ws_api_port: Some(ws_port),
                            // All other ws_api args default (None) for tests. Use
                            // `..Default::default()` rather than listing each field
                            // so a new ws_api arg can't break this macro's compile
                            // (the per-user rate-limit fields, #4561, did exactly
                            // that before this change).
                            ..Default::default()
                        },
                        network_api: freenet::config::NetworkArgs {
                            // Use varied IP for public_address (affects location calculation)
                            public_address: Some(node_ip.into()),
                            public_port: Some(network_port),
                            is_gateway: false,
                            // QUIC off unless a test asks for it, whatever the
                            // node default is, as the simulation harness does.
                            transport_quic: Some("off".to_string()),
                            skip_load_from_network: true,
                            gateways: #gateways_config,
                            location: Some(location),
                            ignore_protocol_checking: true,
                            // Bind to the same varied IP so ObservedAddress reports consistent address
                            address: Some(node_ip.into()),
                            network_port: Some(network_port),
                            min_connections: None,
                            max_connections: None,
                            bandwidth_limit: None,
                            blocked_addresses: None,
                            transient_budget: None,
                            transient_ttl_secs: None,
                            total_bandwidth_limit: None,
                            min_bandwidth_per_connection: None,
                            ..Default::default()
                        },
                        config_paths: freenet::config::ConfigPathsArgs {
                            config_dir: Some(temp_dir.path().to_path_buf()),
                            data_dir: Some(temp_dir.path().to_path_buf()),
                            log_dir: Some(temp_dir.path().to_path_buf()),
                        },
                        secrets: freenet::config::SecretArgs {
                            transport_keypair: Some(transport_keypair),
                            ..Default::default()
                        },
                        // Harness nodes run in Network mode, where the local
                        // event log is OFF by default (#4968). The failure
                        // report this macro emits reads that log back
                        // (`generate_failure_report` -> `aggregate_events` ->
                        // `event_log_path`), so without this opt-in the event
                        // section of every failing test's report is silently
                        // empty. Diagnostics are the whole point of the log in
                        // a test, and a temp-dir node pays none of the disk
                        // cost that made it opt-in for real peers. See #4972.
                        enable_event_log: Some(true),
                        ..Default::default()
                    };

                    (config, temp_dir)
                };
            });
        }
    }

    quote! {
        #(#setup_code)*
    }
}

/// Generate node building and flush handle collection
fn generate_node_builds(args: &FreenetTestArgs) -> TokenStream {
    let mut builds = Vec::new();
    let node_count = args.nodes.len();

    // Encourage small test networks to converge to a mesh quickly.
    let connection_tuning = if node_count > 1 {
        let min_connections = (node_count - 1).max(1);
        let max_connections = std::cmp::max(min_connections + 2, min_connections * 2);

        let min_lit = LitInt::new(&min_connections.to_string(), proc_macro2::Span::call_site());
        let max_lit = LitInt::new(&max_connections.to_string(), proc_macro2::Span::call_site());

        quote! {
            let min_connections: usize = #min_lit;
            let max_connections: usize = #max_lit;
            node_config.min_number_of_connections(min_connections);
            node_config.max_number_of_connections(max_connections);
        }
    } else {
        quote! {}
    };

    for (idx, node_label) in args.nodes.iter().enumerate() {
        let node_var = format_ident!("node_{}", idx);
        let flush_handle_var = format_ident!("flush_handle_{}", idx);
        let config_var = format_ident!("config_{}", idx);
        let network_port_var = format_ident!("network_port_{}", idx);
        let ws_port_var = format_ident!("ws_port_{}", idx);
        let origin_contracts_var = format_ident!("origin_contracts_{}", idx);
        let api_clients_var = format_ident!("api_clients_{}", idx);
        // Same per-node `temp_N` the config setup created (see
        // `generate_node_setup`), reused here to scope the webapp cache.
        let temp_var = format_ident!("temp_{}", idx);

        builds.push(quote! {
            tracing::info!("Building node: {}", #node_label);
            // Release the network port reservation (UDP, used by transport layer)
            freenet::test_utils::release_local_port(#network_port_var);
            // Take the pre-bound TCP listener for the WS port to avoid a
            // release-then-rebind race window in parallel tests
            let ws_listener = freenet::test_utils::take_reserved_tcp_listener(#ws_port_var)
                .expect("ws port should have been reserved");
            let mut built_config = #config_var.build().await?;
            // Point this node's unpacked-webapp cache at its own temp dir. The
            // cache is LRU-size-bounded, so serving a web contract DELETES from
            // whatever directory this names; left at the default it is the
            // developer's real `~/.cache/freenet/webapp_cache`, and a test that
            // fetches a shell page (tests/playwright_shell.rs does, on a plain
            // `cargo test`) would evict it — including entries a node running
            // as the same user is serving right now.
            built_config.ws_api.webapp_cache_dir =
                #temp_var.path().join("webapp_cache");
            let mut node_config = freenet::local_node::NodeConfig::new(built_config.clone()).await?;
            node_config.relay_ready_connections(Some(0));
            #connection_tuning
            let (#api_clients_var, #origin_contracts_var) =
                freenet::server::serve_client_api_with_listener_and_contracts(built_config.ws_api, ws_listener).await?;
            let (#node_var, #flush_handle_var) = node_config
                .build_with_flush_handle(#api_clients_var)
                .await?;
        });
    }

    quote! {
        #(#builds)*
    }
}

/// Generate node startup tasks (after nodes are built)
fn generate_node_tasks(args: &FreenetTestArgs) -> TokenStream {
    let mut tasks = Vec::new();

    for (idx, node_label) in args.nodes.iter().enumerate() {
        let task_var = format_ident!("node_task_{}", idx);
        let node_var = format_ident!("node_{}", idx);

        tasks.push(quote! {
            let #task_var = {
                let node = #node_var;
                async move {
                    tracing::info!("Node running: {}", #node_label);
                    node.run().await
                }
                .instrument(tracing::info_span!("test_peer", test_node = #node_label))
                .boxed_local()
            };
        });
    }

    quote! {
        use futures::FutureExt;
        use tracing::Instrument;

        #(#tasks)*
    }
}

/// Extract values from configs before they're moved
/// Note: ws_port and network_port are already defined at top level by generate_config_setup,
/// so we only need to extract location here.
fn generate_value_extraction(args: &FreenetTestArgs) -> TokenStream {
    let mut value_extractions = Vec::new();

    for (idx, _node_label) in args.nodes.iter().enumerate() {
        let config_var = format_ident!("config_{}", idx);
        let location_var = format_ident!("location_{}", idx);

        value_extractions.push(quote! {
            // ws_port_X and network_port_X already exist from reserve_local_port calls
            let #location_var = #config_var.network_api.location.unwrap();
        });
    }

    quote! {
        #(#value_extractions)*
    }
}

/// Generate TestContext creation with flush handles
fn generate_context_creation_with_handles(args: &FreenetTestArgs) -> TokenStream {
    let mut node_infos = Vec::new();
    let mut flush_handle_pairs = Vec::new();

    for (idx, node_label) in args.nodes.iter().enumerate() {
        let temp_var = format_ident!("temp_{}", idx);
        let ws_port_var = format_ident!("ws_port_{}", idx);
        let network_port_var = format_ident!("network_port_{}", idx);
        let location_var = format_ident!("location_{}", idx);
        let node_ip_var = format_ident!("node_ip_{}", idx);
        let flush_handle_var = format_ident!("flush_handle_{}", idx);
        let origin_contracts_var = format_ident!("origin_contracts_{}", idx);
        let is_gw = is_gateway(args, node_label, idx);

        node_infos.push(quote! {
            NodeInfo {
                label: #node_label.to_string(),
                temp_dir_path: #temp_var.path().to_path_buf(),
                ws_port: #ws_port_var,
                network_port: Some(#network_port_var),
                is_gateway: #is_gw,
                location: #location_var,
                ip: #node_ip_var,
                origin_contracts: #origin_contracts_var,
            }
        });

        flush_handle_pairs.push(quote! {
            (#node_label.to_string(), #flush_handle_var)
        });
    }

    quote! {
        let mut ctx = TestContext::with_flush_handles(
            vec![#(#node_infos),*],
            vec![#(#flush_handle_pairs),*]
        );
    }
}

/// Generate test coordination code with select!
fn generate_test_coordination(args: &FreenetTestArgs, inner_fn_name: &syn::Ident) -> TokenStream {
    let timeout_secs = args.timeout_secs;
    let startup_wait_secs = args.startup_wait_secs;

    // Generate select! arms for each node
    let mut select_arms = Vec::new();
    for (idx, node_label) in args.nodes.iter().enumerate() {
        let task_var = format_ident!("node_task_{}", idx);
        select_arms.push(quote! {
            result = #task_var => {
                Err(anyhow!("Node '{}' exited unexpectedly: {:?}", #node_label, result))
            }
        });
    }

    // Add test arm
    select_arms.push(quote! {
        result = test_future => {
            match result {
                Ok(Ok(val)) => {
                    // Give event loggers time to flush their batches
                    // The EventRegister is cloned multiple times, so all senders need to be dropped
                    // before the record_logs task will exit and flush remaining events
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Ok(val)
                },
                Ok(Err(e)) => {
                    // Also flush on error
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Err(e)
                },
                Err(_) => Err(anyhow!("Test timed out after {} seconds", #timeout_secs)),
            }
        }
    });

    let startup_code = if args.health_check_readiness {
        quote! {
            // Health-check based readiness (wait until nodes actually respond)
            tracing::info!("Waiting for nodes to become ready (health-check mode, timeout: {}s)", #startup_wait_secs);
            match ctx.wait_for_all_nodes_ready(Duration::from_secs(#startup_wait_secs)).await {
                Ok(ready_time) => {
                    tracing::info!("All nodes ready in {:?}, starting test", ready_time);
                }
                Err(e) => {
                    return Err(anyhow!("Nodes failed to become ready: {}", e));
                }
            }
        }
    } else {
        quote! {
            // Fixed startup wait (backward compatibility)
            tracing::info!("Waiting {} seconds for nodes to start up (fixed wait)", #startup_wait_secs);
            tokio::time::sleep(Duration::from_secs(#startup_wait_secs)).await;
            tracing::info!("Startup wait complete, running test");
        }
    };

    quote! {
        let test_future = tokio::time::timeout(
            Duration::from_secs(#timeout_secs),
            async {
                // Wait for nodes to start (either health-check or fixed wait)
                #startup_code

                // Run user's test
                #inner_fn_name(&mut ctx).await
            }
        );

        select! {
            #(#select_arms),*
        }
    }
}

/// Generate failure reporting code
fn generate_failure_reporting(args: &FreenetTestArgs) -> TokenStream {
    match args.aggregate_events {
        AggregateEventsMode::Always => quote! {
            // Always generate report
            let report = if let Err(ref e) = test_result {
                ctx.generate_failure_report(e).await
            } else {
                ctx.generate_success_summary().await
            };
            eprintln!("{}", report);
        },
        AggregateEventsMode::OnFailure => quote! {
            // Only on failure
            if let Err(ref e) = test_result {
                let report = ctx.generate_failure_report(e).await;
                eprintln!("{}", report);
            }
        },
        AggregateEventsMode::Never => quote! {
            // No reporting
        },
    }
}

/// Generate tokio::test attribute with configuration
fn generate_tokio_attr(args: &FreenetTestArgs) -> TokenStream {
    use crate::parser::TokioFlavor;

    let flavor = match args.tokio_flavor {
        TokioFlavor::MultiThread => quote! { "multi_thread" },
        TokioFlavor::CurrentThread => quote! { "current_thread" },
    };

    // worker_threads is only valid for multi_thread flavor
    match (args.tokio_flavor, args.tokio_worker_threads) {
        (TokioFlavor::MultiThread, Some(worker_threads)) => {
            quote! {
                #[tokio::test(flavor = #flavor, worker_threads = #worker_threads)]
            }
        }
        (TokioFlavor::CurrentThread, _) => {
            // current_thread doesn't support worker_threads
            quote! {
                #[tokio::test(flavor = #flavor)]
            }
        }
        (TokioFlavor::MultiThread, None) => {
            quote! {
                #[tokio::test(flavor = #flavor)]
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use quote::quote;

    /// Every harness node must opt in to the local event log (#4972).
    ///
    /// Harness nodes run in Network mode, which is exactly the mode where the
    /// event log is OFF by default (#4968). But this macro's failure report
    /// reads that log back — `generate_failure_report` -> `aggregate_events`
    /// -> `event_log_path`. Drop the opt-in and the report does not fail, it
    /// just stops saying anything: the event section of every failing test's
    /// report goes silently empty, which reads like "nothing interesting
    /// happened" rather than "this diagnostic is switched off".
    ///
    /// Asserts against the GENERATED TOKENS rather than the source text, so
    /// reformatting cannot quietly make it vacuous, and expects one opt-in per
    /// node so that dropping it from only the gateway arm or only the peer arm
    /// still trips it.
    ///
    /// The expected count is derived from `args.nodes.len()` rather than
    /// hardcoded, but be precise about what that buys: only that editing the
    /// fixture's node count keeps working without a manual literal bump. It
    /// does NOT cover a newly-added config arm that this two-node fixture never
    /// reaches — verified by mutation: adding a third arm without the opt-in
    /// leaves this test green, because both the node count and both match
    /// counts stay at 2. Unreached-arm coverage is a property of the FIXTURE,
    /// and no token count against a single fixture can establish it.
    ///
    /// **That hole is not covered by any test.** A source-scrape guard for it
    /// was written and then deleted, because text matching cannot tell a field
    /// from prose. Three mutations defeated the final version: the opt-in named
    /// in a trailing comment, in a `/* block comment */`, and — worst — an
    /// innocuous production comment containing the words `mod tests`, which
    /// truncated the scraped region before the peer arm so the guard went green
    /// on exactly the bug it existed to catch.
    ///
    /// Two more defeated earlier or alternative versions: a literal in another
    /// function (beat the single-function slice, later widened), and the opt-in
    /// in a `///` doc comment (beat a `proc_macro2` lexer variant, since `///`
    /// becomes `#[doc = "..."]` and the phrase survives in the string literal).
    /// Each fix drew a new shape — which is the point: the problem is the
    /// approach, not any one bug. A guard that looks like protection but isn't
    /// is worse than none, because it stops the next person adding real
    /// protection.
    ///
    /// (`warn_if_no_events` would still surface a TOTAL runtime blackout, but
    /// it prints rather than fails, and would not catch a partial one where
    /// only a new arm's nodes lack the opt-in.)
    ///
    /// So: **if you add a node-config arm here, add a fixture node that reaches
    /// it.** If that ever needs enforcing, parse rather than match —
    /// `syn::parse_file`, walking for an `ExprStruct` whose path ends in
    /// `ConfigArgs`, since fields and doc attributes are structurally distinct
    /// there (note the walk needs manual recursion or syn's `visit` feature,
    /// which is not currently enabled). Better still, remove the duplication so
    /// both arms build their `ConfigArgs` through one shared helper and there
    /// is only one place to forget.
    /// The pre-builds named in `precompile_contracts` / `precompile_delegates`
    /// must be emitted, and before the test timeout starts (#6784). A failed
    /// pre-build only warns and the body then builds on the clock, so the
    /// tests using these lists pass whether or not this works; only this
    /// checks it.
    #[test]
    fn precompile_lists_build_before_the_timeout() {
        let args: FreenetTestArgs = syn::parse2(quote! {
            nodes = ["gateway"],
            precompile_contracts = ["c-1"],
            precompile_delegates = ["d-1", "d-2"]
        })
        .unwrap();
        let input: ItemFn = syn::parse2(quote! {
            async fn t(ctx: &mut TestContext) -> TestResult { Ok(()) }
        })
        .unwrap();
        let generated = generate_test_code(args, input).unwrap().to_string();
        let code: String = generated.chars().filter(|c| !c.is_whitespace()).collect();

        let timeout_at = code
            .find("tokio::time::timeout(")
            .expect("generated code no longer has the test timeout");
        for call in [
            "ensure_contract_compiled(\"test-contract-integration\")",
            "ensure_contract_compiled(\"c-1\")",
            "ensure_delegate_compiled(\"d-1\")",
            "ensure_delegate_compiled(\"d-2\")",
        ] {
            let at = code
                .find(call)
                .unwrap_or_else(|| panic!("{call} not emitted:\n{generated}"));
            assert!(
                at < timeout_at,
                "{call} is emitted after the timeout starts"
            );
        }
    }

    #[test]
    fn every_harness_node_enables_the_event_log() {
        let args: FreenetTestArgs = syn::parse2(quote! { nodes = ["gateway", "peer-1"] }).unwrap();
        let expected = args.nodes.len();

        let generated = generate_node_setup(&args).to_string();
        let normalized: String = generated.chars().filter(|c| !c.is_whitespace()).collect();

        // Vacuity guard: if the fixture ever stops generating one ConfigArgs per
        // node, the count below stops meaning "one opt-in per node". This also
        // subsumes a bare "did we generate anything" check — a count of
        // `expected` implies the literal is present.
        assert_eq!(
            normalized.matches("ConfigArgs{").count(),
            expected,
            "pin guard: expected one ConfigArgs per node, so this test is \
             asserting against the wrong thing. Generated:\n{generated}"
        );

        let count = normalized.matches("enable_event_log:Some(true)").count();
        assert_eq!(
            count, expected,
            "each of the {expected} harness nodes must set \
             `enable_event_log: Some(true)` (found {count}). Network-mode nodes \
             have the event log off by default (#4968) and #[freenet_test] reads \
             it back for failure reports and for assert-absence tests, so \
             dropping this silently empties both. See #4972.\nGenerated:\n{generated}"
        );
    }

    /// Every harness node must redirect its unpacked-webapp cache into its own
    /// temp dir.
    ///
    /// That cache is bounded by LRU EVICTION, so serving a web contract DELETES
    /// from whatever directory the node is pointed at. Left at the default it is
    /// the developer's real `~/.cache/freenet/webapp_cache`, and
    /// `tests/playwright_shell.rs` fetches a shell page on a plain `cargo test`
    /// — so dropping this makes the suite silently evict a real cache down to
    /// the production budget, and, since the eviction guards are per-process
    /// while the directory is per-user, evict entries a node running as the same
    /// user is serving right now.
    ///
    /// This is the second attempt at that isolation. The first gated a temp-dir
    /// redirect on `#[cfg(test)]`, which is FALSE in an integration test (the
    /// lib is linked as an ordinary dependency there), so it covered unit tests
    /// only and left the path above wide open. Hence a pin here, on the harness
    /// that integration tests actually go through.
    ///
    /// Asserts against generated TOKENS, per the note on the test above, and
    /// expects one assignment per node so dropping it from only the gateway arm
    /// or only the peer arm still trips.
    #[test]
    fn every_node_isolates_its_webapp_cache() {
        let args: FreenetTestArgs = syn::parse2(quote! { nodes = ["gateway", "peer-1"] }).unwrap();
        let expected = args.nodes.len();

        let generated = generate_node_builds(&args).to_string();
        let normalized: String = generated.chars().filter(|c| !c.is_whitespace()).collect();

        // Vacuity guard: the count below only means "once per node" if the
        // fixture really builds one server per node.
        assert_eq!(
            normalized
                .matches("serve_client_api_with_listener_and_contracts")
                .count(),
            expected,
            "pin guard: expected one server per node, so this test is asserting \
             against the wrong thing. Generated:\n{generated}"
        );

        let count = normalized.matches("ws_api.webapp_cache_dir=").count();
        assert_eq!(
            count, expected,
            "each of the {expected} harness nodes must point \
             `ws_api.webapp_cache_dir` at its own temp dir (found {count}). The \
             webapp cache is LRU-evicted, so without this a test that serves a \
             web contract deletes from the developer's real cache.\n\
             Generated:\n{generated}"
        );
    }
}
