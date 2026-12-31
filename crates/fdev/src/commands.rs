use std::{fs::File, io::Read, net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};

use freenet::{dev_tool::OperationMode, server::WebApp};
use freenet_stdlib::prelude::{
    ContractCode, ContractContainer, ContractWasmAPIVersion, Parameters, WrappedContract,
};
use freenet_stdlib::{
    client_api::{
        ClientRequest, ContractRequest, ContractResponse, DelegateRequest, HostResponse, WebApi,
    },
    prelude::*,
};
use xz2::read::XzDecoder;

use crate::config::{BaseConfig, GetConfig, PutConfig, SubscribeConfig, UpdateConfig};

mod v1;

/// Default timeout for waiting for server responses.
/// Contract operations (especially updates with large state) may take time to process
/// and propagate through the network. Network publish operations may require forwarding
/// through multiple hops, so we use a generous timeout.
pub(crate) const DEFAULT_RESPONSE_TIMEOUT: Duration = Duration::from_secs(300);

/// Environment variable that overrides the default response timeout (in seconds).
/// A `--timeout` CLI flag, when present, takes precedence over this variable.
/// See issue #4102.
pub(crate) const RESPONSE_TIMEOUT_ENV: &str = "FDEV_RESPONSE_TIMEOUT";

/// Error returned when the node did not deliver a response within the configured
/// timeout window. The operation may still have succeeded on the node/network —
/// see issue #4102. `fdev` maps this to a distinct process exit code (3) so that
/// release automation can verify out-of-band before treating it as a hard failure.
#[derive(Debug, thiserror::Error)]
#[error(
    "Timeout waiting for server response for {target} after {} seconds.\n\
     The operation may have succeeded on the network - verify out-of-band \
     (e.g. fetch the contract over the HTTP API) before treating this as a \
     failure. Increase the wait with --timeout <seconds> or the \
     FDEV_RESPONSE_TIMEOUT env var. See issue #4102.",
    .timeout.as_secs()
)]
pub(crate) struct ResponseTimeout {
    /// Human-readable description of what was awaited, e.g. "contract <key>".
    pub(crate) target: String,
    /// The timeout window that elapsed.
    pub(crate) timeout: Duration,
}

/// Resolve the response timeout with precedence: explicit `--timeout` flag >
/// `FDEV_RESPONSE_TIMEOUT` env var > [`DEFAULT_RESPONSE_TIMEOUT`].
///
/// A zero or non-numeric value — from either the flag or the env var — is
/// ignored (falls back to the default) so neither a malformed environment nor
/// an explicit `--timeout 0` ever silently disables the wait (which would
/// produce an immediate timeout without the request ever being awaited).
/// See issue #4102.
pub(crate) fn resolve_response_timeout(cli: Option<u64>) -> Duration {
    resolve_response_timeout_from(cli, std::env::var(RESPONSE_TIMEOUT_ENV).ok())
}

/// Pure inner form of [`resolve_response_timeout`], parameterized on the env
/// value so it can be unit-tested without mutating the process environment.
fn resolve_response_timeout_from(cli: Option<u64>, env: Option<String>) -> Duration {
    // `--timeout 0` is treated the same as `FDEV_RESPONSE_TIMEOUT=0`: ignored,
    // so a zero never disables the wait and produces a spurious "may have
    // succeeded" timeout before anything is awaited. See issue #4102.
    if let Some(secs) = cli {
        if secs > 0 {
            return Duration::from_secs(secs);
        }
    }
    if let Some(raw) = env {
        if let Ok(secs) = raw.trim().parse::<u64>() {
            if secs > 0 {
                return Duration::from_secs(secs);
            }
        }
    }
    DEFAULT_RESPONSE_TIMEOUT
}

#[derive(Debug, Clone, clap::Subcommand)]
pub(crate) enum PutType {
    /// Publish a new contract to the network
    Contract(PutContract),
    /// Publish a new delegate to the network
    Delegate(PutDelegate),
}

#[derive(clap::Parser, Clone, Debug)]
pub(crate) struct PutContract {
    /// Path to a file listing the related contracts
    #[arg(long)]
    pub(crate) related_contracts: Option<PathBuf>,
    /// Path to the initial state for the contract (typically binary format)
    #[arg(long)]
    pub(crate) state: Option<PathBuf>,
    /// Path to a pre-compressed tar.xz webapp archive containing the webapp files (must include index.html at root)
    #[arg(long)]
    pub(crate) webapp_archive: Option<PathBuf>,
    /// Path to the metadata file to include with the webapp (can be any binary format)
    #[arg(long)]
    pub(crate) webapp_metadata: Option<PathBuf>,
}

#[derive(clap::Parser, Clone, Debug)]
pub(crate) struct PutDelegate {
    /// Base58 encoded nonce for delegate encryption. If empty the default value will be used (only allowed in local mode)
    #[arg(long, env = "DELEGATE_NONCE", default_value_t = String::new())]
    pub(crate) nonce: String,
    /// Base58 encoded cipher for delegate encryption. If empty the default value will be used (only allowed in local mode)
    #[arg(long, env = "DELEGATE_CIPHER", default_value_t = String::new())]
    pub(crate) cipher: String,
}

pub async fn put(config: PutConfig, other: BaseConfig) -> anyhow::Result<()> {
    let params = if let Some(params) = &config.parameters {
        let mut buf = vec![];
        File::open(params)?.read_to_end(&mut buf)?;
        Parameters::from(buf)
    } else {
        Parameters::from(&[] as &[u8])
    };
    match &config.package_type {
        PutType::Contract(contract) => put_contract(&config, contract, other, params).await,
        PutType::Delegate(delegate) => put_delegate(&config, delegate, other, params).await,
    }
}

/// Load a contract code file for `Put` / `get-contract-id` and wrap
/// it in a `ContractContainer` ready to ship over the WS API.
///
/// Distinguishes raw WASM (magic at offset 0) from a packaged contract
/// emitted by `fdev build` (8-byte version + 32-byte hash header,
/// WASM magic at offset 40). Without this discrimination a packaged
/// file flows through `ContractCode::load_raw` (which is just
/// `read_to_end`), the metadata bytes get folded into
/// `ContractCode.data`, and the receiving node hands them to wasmtime
/// as-is. wasmtime's name-section parser then fails UTF-8 validation
/// on the metadata bytes and returns
/// `compile: input bytes aren't valid utf-8`.
///
/// Mirror of #2924 / #3012 — that fix covered the disk-fetch path
/// (`fetch_contract` now strips the prefix via
/// `load_versioned_from_path`); this is the symmetric fix on the
/// publish-input path. Both call sites (`put_contract` and
/// `get_contract_id`) had the same wrong precedence and now route
/// through this helper.
///
/// # Errors
///
/// Returns `Err` if the file cannot be read at all, or if the bytes
/// look packaged but `ContractCode::load_versioned_from_path` rejects
/// them (truncated header, unsupported API version, etc.). An empty
/// file surfaces the underlying read error rather than silently
/// producing a malformed contract.
fn load_contract_for_publish(
    code_path: &std::path::Path,
    params: Parameters<'static>,
) -> anyhow::Result<ContractContainer> {
    const WASM_MAGIC: &[u8; 4] = b"\0asm";
    let container = match ContractCode::load_raw(code_path) {
        Ok(raw_code) if raw_code.data().starts_with(WASM_MAGIC) => {
            let code = ContractCode::from(raw_code.data().to_vec());
            let wrapped = WrappedContract::new(Arc::new(code), params);
            let api_version = ContractWasmAPIVersion::V1(wrapped);
            ContractContainer::from(api_version)
        }
        _ => ContractContainer::try_from((code_path, params))?,
    };
    Ok(container)
}

/// Decompress and validate a pre-compressed `.tar.xz` webapp archive against
/// the same node unpack limits as `fdev website publish` and `fdev build`:
/// liblzma decoder memory limit, total decompressed stream cap, full xz/tar
/// integrity, entry count, unpacked byte limits, path depth/bytes, path safety,
/// duplicate/conflicting entries, and entry types. Returns `Ok(true)` if an
/// `index.html` entry is present.
pub(crate) fn validate_webapp_archive(
    archive: &[u8],
    source: &std::path::Path,
) -> anyhow::Result<bool> {
    validate_webapp_archive_with_stream_limit(
        archive,
        source,
        freenet::server::MAX_DECOMPRESSED_STREAM_BYTES,
    )
}

fn validate_webapp_archive_with_stream_limit(
    archive: &[u8],
    source: &std::path::Path,
    max_stream: u64,
) -> anyhow::Result<bool> {
    use std::io::Cursor;
    use tar::Archive;

    let stream =
        xz2::stream::Stream::new_stream_decoder(freenet::server::MAX_XZ_DECODER_MEM_BYTES, 0)?;
    let decoder = XzDecoder::new_stream(Cursor::new(archive), stream);
    let mut tar_buf = Vec::new();
    decoder.take(max_stream + 1).read_to_end(&mut tar_buf)?;
    if tar_buf.len() as u64 > max_stream {
        anyhow::bail!(
            "{} exceeds the node's {max_stream}-byte decompressed web archive limit",
            source.display()
        );
    }

    crate::website::ensure_archive_within_unpack_limits(&tar_buf, source)?;

    let mut tar = Archive::new(Cursor::new(&tar_buf));
    for entry in tar.entries()? {
        let entry = entry?;
        let path = entry.path()?;
        tracing::debug!("Found file in archive: {}", path.display());
        if path.file_name().map(|f| f.to_string_lossy()) == Some("index.html".into()) {
            tracing::debug!("Found index.html at path: {}", path.display());
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
fn archive_contains_index_html(archive: &[u8]) -> anyhow::Result<bool> {
    validate_webapp_archive(archive, std::path::Path::new("<webapp-archive>"))
}

async fn put_contract(
    config: &PutConfig,
    contract_config: &PutContract,
    other: BaseConfig,
    params: Parameters<'static>,
) -> anyhow::Result<()> {
    let contract = load_contract_for_publish(&config.code, params)?;
    let state = if let Some(ref webapp_archive) = contract_config.webapp_archive {
        // Read pre-compressed webapp archive
        let mut archive = vec![];
        File::open(webapp_archive)?.read_to_end(&mut archive)?;

        // Read optional metadata
        let metadata = if let Some(ref metadata_path) = contract_config.webapp_metadata {
            let mut buf = vec![];
            File::open(metadata_path)?.read_to_end(&mut buf)?;
            buf
        } else {
            vec![]
        };

        // Validate archive against node unpack limits and check for index.html (warning only)
        if !validate_webapp_archive(&archive, webapp_archive)? {
            tracing::warn!("Warning: No index.html found at root of webapp archive");
        }

        // Create WebApp state from pre-compressed archive
        let webapp = WebApp::from_compressed(metadata.clone(), archive)?;
        tracing::info!(
            metadata_len = metadata.len(),
            "Metadata being packed into WebApp state"
        );
        if !metadata.is_empty() {
            tracing::info!(
                first_32_bytes = format!("{:02x?}", &metadata[..metadata.len().min(32)]),
                "First 32 bytes of metadata"
            );
        }
        let packed = webapp.pack()?;
        tracing::info!(packed_len = packed.len(), "WebApp state after packing");
        if !packed.is_empty() {
            tracing::info!(
                first_32_bytes = format!("{:02x?}", &packed[..packed.len().min(32)]),
                "First 32 bytes of packed state"
            );
        }
        packed.into()
    } else if let Some(ref state_path) = contract_config.state {
        let mut buf = vec![];
        File::open(state_path)?.read_to_end(&mut buf)?;
        buf.into()
    } else {
        tracing::warn!(
            "no state provided for contract, if your contract cannot handle empty state correctly, this will always cause an error."
        );
        freenet_stdlib::prelude::State::from(vec![])
    };
    let related_contracts =
        resolve_related_contracts(contract_config.related_contracts.as_deref())?;

    let key = contract.key();
    println!("Publishing contract {key}");
    tracing::debug!(
        state_size = state.as_ref().len(),
        has_related = related_contracts.states().next().is_some(), // FIXME: Should have a better way to test whether there are related contracts
        "Contract details"
    );
    let request = ContractRequest::Put {
        contract,
        state: state.to_vec().into(),
        related_contracts,
        subscribe: config.subscribe,
        blocking_subscribe: false,
    }
    .into();
    tracing::debug!("Starting WebSocket client connection");
    let mut client = start_api_client(other).await?;
    tracing::debug!("WebSocket client connected successfully");
    execute_command(request, &mut client).await?;

    // Wait for server response before closing connection (with timeout)
    let timeout = resolve_response_timeout(config.timeout);
    tracing::info!(
        %key,
        "Request submitted, waiting for network response (timeout: {}s)...",
        timeout.as_secs()
    );

    let result = match tokio::time::timeout(timeout, client.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse {
            key: response_key,
        }))) => {
            tracing::info!(%response_key, "Contract published successfully");
            Ok(())
        }
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key: response_key,
            ..
        }))) => {
            // When updating an existing contract, server returns UpdateResponse
            tracing::info!(%response_key, "Contract updated successfully");
            Ok(())
        }
        Ok(Ok(other @ HostResponse::ContractResponse(_))) => {
            Err(anyhow::anyhow!("Unexpected contract response: {other}"))
        }
        Ok(Ok(other)) => Err(anyhow::anyhow!("Unexpected response type: {other}")),
        Ok(Err(e)) => Err(anyhow::anyhow!("Failed to receive response: {e}")),
        Err(_) => Err(ResponseTimeout {
            target: format!("contract {key}"),
            timeout,
        }
        .into()),
    };

    // Always gracefully close the WebSocket connection, even on timeout/error
    close_api_client(&mut client).await;

    result
}

async fn put_delegate(
    config: &PutConfig,
    delegate_config: &PutDelegate,
    other: BaseConfig,
    params: Parameters<'static>,
) -> anyhow::Result<()> {
    let delegate = DelegateContainer::try_from((config.code.as_path(), params))?;

    let (cipher, nonce) = if delegate_config.cipher.is_empty() && delegate_config.nonce.is_empty() {
        // freenet-stdlib 0.8.0 removed the public `DEFAULT_CIPHER` /
        // `DEFAULT_NONCE` constants (they seeded a world-known key).
        // Generate a fresh random cipher per fdev invocation. The nonce
        // field on the wire is unused by servers running freenet-core
        // >= 0.2.59 (per-write nonces landed in PR #4143); send zeros.
        use rand::RngCore;
        let mut cipher = [0u8; 32];
        rand::rng().fill_bytes(&mut cipher);
        println!(
            "No --cipher specified; generated a fresh random delegate cipher for this \
             session. Pass --cipher / --nonce explicitly to reuse a key across runs."
        );
        (cipher, [0u8; 24])
    } else {
        let mut cipher = [0; 32];
        bs58::decode(delegate_config.cipher.as_bytes())
            .with_alphabet(bs58::Alphabet::BITCOIN)
            .onto(&mut cipher)?;

        let mut nonce = [0; 24];
        bs58::decode(delegate_config.nonce.as_bytes())
            .with_alphabet(bs58::Alphabet::BITCOIN)
            .onto(&mut nonce)?;
        (cipher, nonce)
    };

    let delegate_key = delegate.key().clone();
    println!("Putting delegate {} ", delegate_key.encode());
    let request = DelegateRequest::RegisterDelegate {
        delegate,
        cipher,
        nonce,
    }
    .into();
    let mut client = start_api_client(other).await?;
    execute_command(request, &mut client).await?;

    // Wait for server response before closing connection (with timeout)
    let timeout = resolve_response_timeout(config.timeout);
    tracing::info!(
        delegate = %delegate_key.encode(),
        "Request submitted, waiting for network response (timeout: {}s)...",
        timeout.as_secs()
    );

    let result = match tokio::time::timeout(timeout, client.recv()).await {
        Ok(Ok(HostResponse::DelegateResponse { key, values })) => {
            tracing::info!(%key, response_count = values.len(), "Delegate registered successfully");
            Ok(())
        }
        Ok(Ok(other)) => Err(anyhow::anyhow!("Unexpected response type: {other}")),
        Ok(Err(e)) => Err(anyhow::anyhow!("Failed to receive response: {e}")),
        Err(_) => Err(ResponseTimeout {
            target: format!("delegate {}", delegate_key.encode()),
            timeout,
        }
        .into()),
    };

    // Always gracefully close the WebSocket connection, even on timeout/error
    close_api_client(&mut client).await;

    result
}

#[derive(clap::Parser, Clone, Debug)]
pub(crate) struct GetContractIdConfig {
    /// Path to the contract code (WASM file)
    #[arg(long)]
    pub(crate) code: PathBuf,

    /// Path to the parameters file
    #[arg(long)]
    pub(crate) parameters: Option<PathBuf>,
}

pub async fn get_contract_id(config: GetContractIdConfig) -> anyhow::Result<()> {
    let params = if let Some(params) = &config.parameters {
        let mut buf = vec![];
        File::open(params)?.read_to_end(&mut buf)?;
        Parameters::from(buf)
    } else {
        Parameters::from(&[] as &[u8])
    };

    let contract = load_contract_for_publish(&config.code, params)?;

    let key = contract.key();
    // Print to stdout for scripting use (not tracing, which may be filtered)
    println!("{key}");
    Ok(())
}

pub async fn update(config: UpdateConfig, other: BaseConfig) -> anyhow::Result<()> {
    // `ContractRequest::Update` carries a full `ContractKey` while the user gave
    // us only a base58 instance id, so the code hash is a placeholder the node
    // resolves from its own instance->code index. That resolution is #4978; on a
    // node older than that fix this placeholder fails with `missing contract`.
    let instance_id = ContractInstanceId::try_from(config.key)?;
    let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0u8; 32]));
    println!("Updating contract {key}");
    let data = {
        let mut buf = vec![];
        File::open(&config.delta)?.read_to_end(&mut buf)?;
        wrap_update_payload(buf, config.as_state)
    };
    let request = ContractRequest::Update { key, data }.into();
    let mut client = start_api_client(other).await?;
    execute_command(request, &mut client).await?;

    // Wait for server response before closing connection (with timeout)
    let timeout = resolve_response_timeout(config.timeout);
    tracing::info!(
        %key,
        "Request submitted, waiting for network response (timeout: {}s)...",
        timeout.as_secs()
    );

    let result = match tokio::time::timeout(timeout, client.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key: response_key,
            summary,
        }))) => {
            tracing::info!(
                %response_key,
                summary_bytes = summary.size(),
                "Contract updated successfully"
            );
            Ok(())
        }
        Ok(Ok(other @ HostResponse::ContractResponse(_))) => {
            Err(anyhow::anyhow!("Unexpected contract response: {other}"))
        }
        Ok(Ok(other)) => Err(anyhow::anyhow!("Unexpected response type: {other}")),
        Ok(Err(e)) => Err(anyhow::anyhow!("Failed to receive response: {e}")),
        Err(_) => Err(ResponseTimeout {
            target: format!("contract {key}"),
            timeout,
        }
        .into()),
    };

    // Always gracefully close the WebSocket connection, even on timeout/error
    close_api_client(&mut client).await;

    result
}

pub async fn get(config: GetConfig, other: BaseConfig) -> anyhow::Result<()> {
    let instance_id = ContractInstanceId::try_from(config.key)?;
    // Placeholder code hash — the node resolves the contract by instance ID, not full key
    let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0u8; 32]));
    eprintln!("Getting contract {key}");
    let request = ContractRequest::Get {
        key: *key.id(),
        return_contract_code: config.return_code,
        subscribe: false,
        blocking_subscribe: false,
    }
    .into();
    let mut client = start_api_client(other).await?;
    execute_command(request, &mut client).await?;

    let timeout = resolve_response_timeout(config.timeout);
    let result = match tokio::time::timeout(timeout, client.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::GetResponse {
            key: response_key,
            state,
            ..
        }))) => {
            let state_bytes: &[u8] = state.as_ref();
            eprintln!("Contract {response_key}: {} bytes", state_bytes.len());
            if let Some(output_path) = &config.output {
                std::fs::write(output_path, state_bytes)?;
                eprintln!("State written to {}", output_path.display());
            } else {
                use std::io::Write;
                std::io::stdout().write_all(state_bytes)?;
                std::io::stdout().flush()?;
            }
            Ok(())
        }
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::NotFound { instance_id }))) => {
            Err(anyhow::anyhow!("Contract not found: {instance_id}"))
        }
        Ok(Ok(other @ HostResponse::ContractResponse(_))) => {
            Err(anyhow::anyhow!("Unexpected contract response: {other}"))
        }
        Ok(Ok(other)) => Err(anyhow::anyhow!("Unexpected response type: {other}")),
        Ok(Err(e)) => Err(anyhow::anyhow!("Failed to receive response: {e}")),
        Err(_) => Err(ResponseTimeout {
            target: format!("contract {key}"),
            timeout,
        }
        .into()),
    };

    close_api_client(&mut client).await;
    result
}

pub async fn subscribe(config: SubscribeConfig, other: BaseConfig) -> anyhow::Result<()> {
    let instance_id = ContractInstanceId::try_from(config.key)?;
    // Placeholder code hash — the node resolves the contract by instance ID, not full key
    let key = ContractKey::from_id_and_code(instance_id, CodeHash::new([0u8; 32]));
    eprintln!("Subscribing to contract {key}");
    let request = ContractRequest::Subscribe {
        key: *key.id(),
        summary: None,
    }
    .into();
    let mut client = start_api_client(other).await?;
    execute_command(request, &mut client).await?;

    // Wait for initial subscribe confirmation. The timeout covers the whole wait,
    // so early updates do not extend it.
    let timeout = resolve_response_timeout(config.timeout);
    let output = config.output.as_deref();
    let mut update_count: u64 = 0;
    let confirmation = tokio::time::timeout(
        timeout,
        wait_for_subscribe_confirmation(&mut client, output, &mut update_count),
    )
    .await
    .unwrap_or_else(|_| {
        Err(ResponseTimeout {
            target: format!("contract {key} (subscribe)"),
            timeout,
        }
        .into())
    });
    match confirmation {
        Ok(response_key) => {
            eprintln!("Subscribed to {response_key}, waiting for updates (Ctrl+C to stop)...");
        }
        Err(e) => {
            close_api_client(&mut client).await;
            return Err(e);
        }
    }

    // Stream update notifications until interrupted
    loop {
        tokio::select! {
            response = client.recv() => {
                match response {
                    Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                        key: update_key,
                        update,
                    })) => {
                        deliver_update(&update_key, &update, output, &mut update_count)?;
                    }
                    Ok(other) => {
                        tracing::debug!("Received non-update response: {other}");
                    }
                    Err(e) => {
                        close_api_client(&mut client).await;
                        return Err(anyhow::anyhow!("Connection error: {e}"));
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                eprintln!("\nReceived {update_count} updates total");
                close_api_client(&mut client).await;
                return Ok(());
            }
        }
    }
}

/// Wait for the node to confirm a subscribe request, delivering any updates that
/// arrive first.
///
/// The node registers the client for updates before the network subscribe has
/// finished, so an update can overtake the confirmation.
async fn wait_for_subscribe_confirmation(
    client: &mut WebApi,
    output: Option<&std::path::Path>,
    update_count: &mut u64,
) -> anyhow::Result<ContractKey> {
    loop {
        match client.recv().await {
            Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed: true,
            })) => return Ok(key),
            Ok(HostResponse::ContractResponse(ContractResponse::SubscribeResponse {
                key,
                subscribed: false,
            })) => anyhow::bail!("Subscription rejected for contract {key}"),
            Ok(HostResponse::ContractResponse(ContractResponse::NotFound { instance_id })) => {
                anyhow::bail!("Contract not found: {instance_id}")
            }
            Ok(HostResponse::ContractResponse(ContractResponse::UpdateNotification {
                key,
                update,
            })) => deliver_update(&key, &update, output, update_count)?,
            Ok(other) => anyhow::bail!("Unexpected response: {other}"),
            Err(e) => anyhow::bail!("Failed to receive response: {e}"),
        }
    }
}

/// Count an update notification and write its bytes to `output`, or to stdout
/// when no output file was given.
fn deliver_update(
    key: &ContractKey,
    update: &UpdateData<'_>,
    output: Option<&std::path::Path>,
    update_count: &mut u64,
) -> anyhow::Result<()> {
    *update_count += 1;
    let update_bytes = extract_update_bytes(update);
    eprintln!(
        "Update #{update_count} for {key}: {} bytes ({})",
        update_bytes.len(),
        describe_update_variant(update),
    );
    if let Some(output_path) = output {
        atomic_write(output_path, update_bytes)?;
        eprintln!("Update written to {}", output_path.display());
    } else {
        use std::io::Write;
        std::io::stdout().write_all(update_bytes)?;
        std::io::stdout().flush()?;
    }
    Ok(())
}

pub(crate) async fn start_api_client(cfg: BaseConfig) -> anyhow::Result<WebApi> {
    v1::start_api_client(cfg).await
}

/// Gracefully close the WebSocket connection.
/// This sends a Disconnect message and waits briefly for the close handshake to complete,
/// preventing "Connection reset without closing handshake" errors on the server.
pub(crate) async fn close_api_client(client: &mut WebApi) {
    // Send disconnect message - ignore errors since we're closing anyway
    let _ = client.send(ClientRequest::Disconnect { cause: None }).await;
    // Brief delay to allow the close handshake to complete
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
}

/// Extract the primary state or delta bytes from an update notification.
///
/// `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0; the wildcard arm
/// returns an empty slice for unknown variants. fdev consumers display this
/// as "no payload" — they should be rebuilt against the stdlib version that
/// emits the new variant if the bytes are needed.
fn extract_update_bytes<'a>(update: &'a UpdateData<'_>) -> &'a [u8] {
    match update {
        UpdateData::State(state) => state.as_ref(),
        UpdateData::Delta(delta) => delta.as_ref(),
        UpdateData::StateAndDelta { state, .. } => state.as_ref(),
        UpdateData::RelatedState { state, .. } => state.as_ref(),
        UpdateData::RelatedDelta { delta, .. } => delta.as_ref(),
        UpdateData::RelatedStateAndDelta { state, .. } => state.as_ref(),
        _ => &[],
    }
}

/// `UpdateData` is `#[non_exhaustive]` since stdlib 0.6.0; the wildcard arm
/// returns "unknown" for future variants.
fn describe_update_variant(update: &UpdateData<'_>) -> &'static str {
    match update {
        UpdateData::State(_) => "state",
        UpdateData::Delta(_) => "delta",
        UpdateData::StateAndDelta { .. } => "state+delta",
        UpdateData::RelatedState { .. } => "related-state",
        UpdateData::RelatedDelta { .. } => "related-delta",
        UpdateData::RelatedStateAndDelta { .. } => "related-state+delta",
        _ => "unknown",
    }
}

/// Wrap raw bytes read from the user-supplied file as either a full-state
/// replacement or a delta payload. Pulled out of `update()` so the branching
/// logic is unit-testable without spinning up the async client path.
fn wrap_update_payload(buf: Vec<u8>, as_state: bool) -> UpdateData<'static> {
    if as_state {
        UpdateData::State(State::from(buf))
    } else {
        UpdateData::Delta(StateDelta::from(buf))
    }
}

/// Write to a file atomically (write to temp, then rename) to prevent partial reads.
fn atomic_write(path: &std::path::Path, data: &[u8]) -> anyhow::Result<()> {
    let dir = path.parent().unwrap_or(std::path::Path::new("."));
    let tmp = dir.join(format!(
        ".{}.tmp",
        path.file_name().unwrap_or_default().to_string_lossy()
    ));
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

pub(crate) async fn execute_command(
    request: ClientRequest<'static>,
    api_client: &mut WebApi,
) -> anyhow::Result<()> {
    tracing::debug!("Starting execute_command with request: {request}");
    tracing::debug!("Sending request to server and waiting for response...");
    match v1::execute_command(request, api_client).await {
        Ok(_) => {
            tracing::debug!("Server confirmed successful execution");
            Ok(())
        }
        Err(e) => {
            tracing::error!("Server returned error: {}", e);
            Err(e)
        }
    }
}

/// Resolve optional `--related-contracts` input for contract publishing/put,
/// returning an explicit error until related-contract loading is implemented.
fn resolve_related_contracts(
    related_contracts: Option<&std::path::Path>,
) -> anyhow::Result<freenet_stdlib::prelude::RelatedContracts<'static>> {
    if related_contracts.is_some() {
        anyhow::bail!("--related-contracts is not yet supported for contract publishing/put");
    }
    Ok(Default::default())
}

#[cfg(test)]
mod tests {

    /// The other half of a mirrored constant (#5432).
    ///
    /// `freenet`'s streaming-PUT stall watchdog
    /// (`operations::stream_progress::STREAM_OP_INACTIVITY_TIMEOUT`) is sized to
    /// fire a margin BEFORE this timeout, so that a stalled publish surfaces the
    /// node's specific reason rather than fdev's generic "may have succeeded,
    /// verify out-of-band". Core cannot reference this constant — fdev depends
    /// on core, not the reverse — so core asserts the bound against a local copy
    /// of this value in
    /// `stream_progress::tests::inactivity_window_is_bounded_at_both_ends`.
    ///
    /// A mirrored constant guarded on only one side is a guard whose two inputs
    /// can rot from a single edit: lowering this value alone would silently
    /// invalidate core's bound while core's own test stayed green. This test is
    /// the counter-pin. If you change the timeout, expect BOTH to fail, and
    /// update them together.
    #[test]
    fn default_response_timeout_matches_the_core_stall_pin() {
        assert_eq!(
            DEFAULT_RESPONSE_TIMEOUT,
            Duration::from_secs(300),
            "freenet's STREAM_OP_INACTIVITY_TIMEOUT is sized against this value; \
             see stream_progress::tests::inactivity_window_is_bounded_at_both_ends \
             and change both together"
        );
    }
    use super::*;
    use std::io::Write;

    /// Minimal-but-real WASM module: just the magic + version. The
    /// helper doesn't compile the bytes; it only inspects the magic
    /// to choose the load path, so an empty module is enough.
    const TINY_WASM: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, // \0asm magic
        0x01, 0x00, 0x00, 0x00, // version 1
    ];

    fn write_tmp(bytes: &[u8]) -> tempfile::NamedTempFile {
        let mut f = tempfile::NamedTempFile::new().expect("create tmp");
        f.write_all(bytes).expect("write tmp");
        f.flush().expect("flush tmp");
        f
    }

    // ---------------------------------------------------------------
    // load_contract_for_publish — guards the #4075 fix on the publish
    // input path (raw WASM vs `fdev build`'s packaged container).
    // ---------------------------------------------------------------

    /// Raw WASM file (magic at offset 0) takes the V1-wrapping path
    /// and lands in `ContractCode.data` byte-for-byte unchanged.
    #[test]
    fn raw_wasm_loads_into_v1_container() {
        let f = write_tmp(TINY_WASM);
        let container = load_contract_for_publish(f.path(), Parameters::from(vec![]))
            .expect("raw WASM should load");
        match container {
            ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped)) => {
                assert_eq!(wrapped.code().data(), TINY_WASM);
            }
            other => panic!("expected V1 wasm container, got: {other:?}"),
        }
    }

    /// Packaged contract emitted by `fdev build`: 8-byte version
    /// (u64 BE) + 32-byte code hash + WASM. The bug under fix folded
    /// the 40-byte header into `ContractCode.data` and then wasmtime
    /// rejected those bytes as `compile: input bytes aren't valid utf-8`.
    /// After the fix the discrimination routes through
    /// `ContractContainer::try_from`, which strips the prefix.
    ///
    /// This test would fail on the pre-fix code path because
    /// `wrapped.code().data()` would equal the full `packed` blob
    /// (40 extra header bytes), not just `TINY_WASM`.
    #[test]
    fn packaged_contract_strips_version_prefix() {
        let mut packed = Vec::new();
        // APIVersion::Version0_0_1 encodes as u64 0 (see
        // freenet-stdlib `APIVersion::into_u64`).
        packed.extend_from_slice(&0u64.to_be_bytes());
        packed.extend_from_slice(&[0xab; 32]); // dummy code_hash
        packed.extend_from_slice(TINY_WASM);
        let f = write_tmp(&packed);

        let container = load_contract_for_publish(f.path(), Parameters::from(vec![]))
            .expect("packaged contract should load");

        match container {
            ContractContainer::Wasm(ContractWasmAPIVersion::V1(wrapped)) => {
                assert_eq!(
                    wrapped.code().data(),
                    TINY_WASM,
                    "version prefix must be stripped before reaching ContractCode \
                     (regression: pre-fix this kept the 40-byte header attached)"
                );
            }
            other => panic!("expected V1 wasm container, got: {other:?}"),
        }
    }

    /// File whose bytes are neither WASM nor a parseable versioned
    /// container surfaces an error rather than silently producing a
    /// malformed contract that would only fail on the receiving node.
    #[test]
    fn garbage_file_surfaces_error() {
        let f = write_tmp(&[0xff; 16]);
        let err = load_contract_for_publish(f.path(), Parameters::from(vec![]))
            .expect_err("non-WASM, non-versioned bytes must surface as error");
        assert!(
            !err.to_string().is_empty(),
            "error must carry a diagnostic message, got: {err:?}"
        );
    }

    /// Empty input file: load_raw succeeds (zero bytes), magic check
    /// fails (no first 4 bytes), fallback to load_versioned tries to
    /// read a u64 version header out of nothing and returns Err.
    /// Important boundary: we MUST NOT silently produce an empty
    /// contract — that would be accepted as a valid "raw WASM of
    /// length 0" without the magic check.
    #[test]
    fn empty_file_surfaces_error() {
        let f = write_tmp(&[]);
        let err = load_contract_for_publish(f.path(), Parameters::from(vec![]))
            .expect_err("empty file must surface as error, not produce empty contract");
        assert!(
            !err.to_string().is_empty(),
            "error must carry a diagnostic message, got: {err:?}"
        );
    }

    // ---------------------------------------------------------------
    // wrap_update_payload — preserved from upstream/main; covers the
    // `--as-state` toggle on the `fdev update` path. Independent of
    // the #4075 fix above but lives in the same module.
    // ---------------------------------------------------------------

    /// `--as-state` flag toggles wrapping between `State` (full replacement,
    /// required by facade-style contracts whose `update_state` only matches
    /// `UpdateData::State`) and the default `Delta` variant.
    #[test]
    fn wrap_update_payload_state_variant() {
        let bytes = vec![1u8, 2, 3, 4];
        let wrapped = wrap_update_payload(bytes.clone(), true);
        assert!(matches!(wrapped, UpdateData::State(_)));
        assert_eq!(extract_update_bytes(&wrapped), bytes.as_slice());
        assert_eq!(describe_update_variant(&wrapped), "state");
    }

    #[test]
    fn wrap_update_payload_delta_variant_default() {
        let bytes = vec![9u8, 8, 7];
        let wrapped = wrap_update_payload(bytes.clone(), false);
        assert!(matches!(wrapped, UpdateData::Delta(_)));
        assert_eq!(extract_update_bytes(&wrapped), bytes.as_slice());
        assert_eq!(describe_update_variant(&wrapped), "delta");
    }

    // ---------------------------------------------------------------
    // #4102: configurable response timeout + distinguishable timeout
    // error. These reference `resolve_response_timeout_from` and
    // `ResponseTimeout`, which do not exist on pre-fix code.
    // ---------------------------------------------------------------

    /// Explicit `--timeout` flag wins over env var and default.
    #[test]
    fn timeout_flag_takes_precedence() {
        let d = resolve_response_timeout_from(Some(600), Some("90".to_string()));
        assert_eq!(d, Duration::from_secs(600));
        // Even a garbage env value is irrelevant when the flag is set.
        let d = resolve_response_timeout_from(Some(600), Some("not-a-number".to_string()));
        assert_eq!(d, Duration::from_secs(600));
    }

    /// #4102: `--timeout 0` is rejected the same way `FDEV_RESPONSE_TIMEOUT=0`
    /// is — it must NOT be honored as an immediate timeout (which would emit a
    /// spurious "may have succeeded" before the request is ever awaited).
    /// A zero flag falls back to the env var, and to the default when the env
    /// is also unset/zero.
    #[test]
    fn timeout_flag_zero_falls_back() {
        // Zero flag, no env → default.
        assert_eq!(
            resolve_response_timeout_from(Some(0), None),
            DEFAULT_RESPONSE_TIMEOUT
        );
        // Zero flag, zero env → still the default (never disabled).
        assert_eq!(
            resolve_response_timeout_from(Some(0), Some("0".to_string())),
            DEFAULT_RESPONSE_TIMEOUT
        );
        // Zero flag defers to a valid env value rather than short-circuiting.
        assert_eq!(
            resolve_response_timeout_from(Some(0), Some("90".to_string())),
            Duration::from_secs(90)
        );
    }

    /// Env var is used when no flag is given.
    #[test]
    fn timeout_env_used_when_no_flag() {
        let d = resolve_response_timeout_from(None, Some("90".to_string()));
        assert_eq!(d, Duration::from_secs(90));
        // Surrounding whitespace is tolerated.
        let d = resolve_response_timeout_from(None, Some("  120 ".to_string()));
        assert_eq!(d, Duration::from_secs(120));
    }

    /// Neither flag nor env → the 300s default.
    #[test]
    fn timeout_defaults_when_absent() {
        let d = resolve_response_timeout_from(None, None);
        assert_eq!(d, DEFAULT_RESPONSE_TIMEOUT);
        assert_eq!(d, Duration::from_secs(300));
    }

    /// A zero or non-numeric env value is rejected and falls back to the
    /// default rather than silently disabling the wait.
    #[test]
    fn timeout_env_zero_or_garbage_falls_back_to_default() {
        assert_eq!(
            resolve_response_timeout_from(None, Some("0".to_string())),
            DEFAULT_RESPONSE_TIMEOUT
        );
        assert_eq!(
            resolve_response_timeout_from(None, Some("not-a-number".to_string())),
            DEFAULT_RESPONSE_TIMEOUT
        );
        assert_eq!(
            resolve_response_timeout_from(None, Some(String::new())),
            DEFAULT_RESPONSE_TIMEOUT
        );
    }

    /// The timeout error survives conversion into `anyhow::Error` and can be
    /// downcast back to `ResponseTimeout`, so `main` can map it to a distinct
    /// exit code. The "may have succeeded" wording is preserved for humans.
    #[test]
    fn response_timeout_downcasts_through_anyhow() {
        let err: anyhow::Error = ResponseTimeout {
            target: "contract ABC".to_string(),
            timeout: Duration::from_secs(300),
        }
        .into();
        let downcast = err.downcast_ref::<ResponseTimeout>();
        assert!(
            downcast.is_some(),
            "timeout error must remain downcastable to ResponseTimeout"
        );
        assert_eq!(downcast.unwrap().timeout, Duration::from_secs(300));
        assert!(err.to_string().contains("may have succeeded"));

        // A different error type must NOT downcast to ResponseTimeout.
        let other: anyhow::Error = anyhow::anyhow!("some other failure");
        assert!(other.downcast_ref::<ResponseTimeout>().is_none());
    }

    fn forged_xz_stream_with_dict_prop(dict_prop: u8) -> Vec<u8> {
        // Minimal valid `.xz` stream header + single LZMA2 block header requesting
        // the dictionary size encoded by `dict_prop` (CRC32 over header fields).
        fn crc32(bytes: &[u8]) -> u32 {
            let mut crc: u32 = 0xFFFF_FFFF;
            for &b in bytes {
                crc ^= u32::from(b);
                for _ in 0..8 {
                    let mask = (crc & 1).wrapping_neg();
                    crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
                }
            }
            !crc
        }

        let mut out = Vec::new();
        out.extend_from_slice(&[0xFD, b'7', b'z', b'X', b'Z', 0x00]);
        let stream_flags = [0x00u8, 0x00u8];
        out.extend_from_slice(&stream_flags);
        out.extend_from_slice(&crc32(&stream_flags).to_le_bytes());

        // Block header: size byte = 2 => (2 + 1) * 4 = 12 bytes total.
        let block_hdr_body = [
            0x02u8,    // encoded header size
            0x00,      // block flags: 1 filter, no packed/unpacked size
            0x21,      // filter id: LZMA2
            0x01,      // property size: 1 byte
            dict_prop, // LZMA2 dictionary size code
            0x00, 0x00, 0x00, // padding to 4-byte boundary
        ];
        out.extend_from_slice(&block_hdr_body);
        out.extend_from_slice(&crc32(&block_hdr_body).to_le_bytes());
        out.push(0x00); // end-of-payload marker
        out
    }

    #[test]
    fn archive_contains_index_html_bounds_xz_memory_and_detects_index() {
        // Oversize LZMA2 dictionaries (96 MiB dict + overhead, 128 MiB, 2 GiB)
        // must fail with liblzma's memory limit error before allocating.
        for dict_prop in [0x1Du8, 0x1E, 0x26] {
            let stream = forged_xz_stream_with_dict_prop(dict_prop);
            let err = archive_contains_index_html(&stream)
                .expect_err("oversize xz dictionary must be rejected");
            assert!(
                err.to_string().contains("memory limit reached"),
                "expected memory limit error for dict_prop {dict_prop:#x}, got: {err:#}"
            );
        }

        // Valid xz-compressed tar archives with and without index.html.
        let build_archive = |file_name: &str| -> Vec<u8> {
            let enc = xz2::write::XzEncoder::new(Vec::new(), 1);
            let mut tar = tar::Builder::new(enc);
            let data = b"<html>ok</html>";
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(data.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            tar.append_data(&mut hdr, file_name, &data[..])
                .expect("append tar entry");
            tar.into_inner()
                .expect("finish tar")
                .finish()
                .expect("finish xz")
        };

        assert!(
            archive_contains_index_html(&build_archive("index.html"))
                .expect("valid archive with index.html"),
            "archive containing index.html must return true"
        );
        assert!(
            !archive_contains_index_html(&build_archive("app.js"))
                .expect("valid archive without index.html"),
            "archive without index.html must return false"
        );
    }

    #[test]
    fn validate_webapp_archive_rejects_limit_violations_and_corrupt_streams() {
        use std::io::Write;
        let source = std::path::Path::new("site.tar.xz");

        let compress = |tar_bytes: &[u8]| -> Vec<u8> {
            let mut enc = xz2::write::XzEncoder::new(Vec::new(), 1);
            enc.write_all(tar_bytes).unwrap();
            enc.finish().unwrap()
        };

        // 1. Archive exceeding MAX_WEBSITE_ENTRIES (valid 0-byte files).
        let mut too_many_tar = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut too_many_tar);
            for i in 0..=freenet::dev_tool::MAX_WEBSITE_ENTRIES {
                let mut hdr = tar::Header::new_gnu();
                hdr.set_size(0);
                hdr.set_mode(0o644);
                hdr.set_cksum();
                tar.append_data(&mut hdr, format!("f{i}.txt"), std::io::empty())
                    .unwrap();
            }
            tar.finish().unwrap();
        }
        let err = validate_webapp_archive(&compress(&too_many_tar), source)
            .expect_err("archive exceeding MAX_WEBSITE_ENTRIES must be rejected");
        assert!(
            err.to_string().contains("files and folders"),
            "expected entry-count refusal error, got: {err:#}"
        );

        // 2. Archive containing a symlink (unsupported entry type).
        let mut symlink_tar = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut symlink_tar);
            let mut hdr = tar::Header::new_gnu();
            hdr.set_entry_type(tar::EntryType::Symlink);
            hdr.set_size(0);
            hdr.set_mode(0o777);
            tar.append_link(&mut hdr, "link", "index.html").unwrap();
            tar.finish().unwrap();
        }
        let err = validate_webapp_archive(&compress(&symlink_tar), source)
            .expect_err("symlink entry must be rejected");
        assert!(
            err.to_string().contains("Symlink"),
            "expected unsupported entry type error, got: {err:#}"
        );

        // 3. Archive exceeding MAX_WEBSITE_PATH_DEPTH.
        let deep_path = format!(
            "{}/index.html",
            vec!["a"; freenet::dev_tool::MAX_WEBSITE_PATH_DEPTH].join("/")
        );
        let mut deep_tar = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut deep_tar);
            let data = b"<html>deep</html>";
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(data.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            tar.append_data(&mut hdr, &deep_path, &data[..]).unwrap();
            tar.finish().unwrap();
        }
        let err = validate_webapp_archive(&compress(&deep_tar), source)
            .expect_err("deeply nested path must be rejected");
        assert!(
            err.to_string().contains("levels deep"),
            "expected path-depth refusal error, got: {err:#}"
        );

        // 4. Corrupt / truncated xz stream must be rejected.
        let mut valid_tar = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut valid_tar);
            let data = b"<html>ok</html>";
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(data.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            tar.append_data(&mut hdr, "index.html", &data[..]).unwrap();
            tar.finish().unwrap();
        }
        let valid_xz = compress(&valid_tar);
        assert!(
            validate_webapp_archive(&valid_xz, source).expect("valid archive must pass"),
            "valid archive with index.html must return Ok(true)"
        );
        let truncated_xz = &valid_xz[..valid_xz.len() - 4];
        assert!(
            validate_webapp_archive(truncated_xz, source).is_err(),
            "truncated xz stream must be rejected"
        );

        // 5. Decompressed stream limit guard rejects oversized decompressed streams.
        let err = validate_webapp_archive_with_stream_limit(&valid_xz, source, 512)
            .expect_err("decompressed tar exceeding stream limit must be rejected");
        assert!(
            err.to_string().contains("decompressed web archive limit"),
            "expected stream limit error, got: {err:#}"
        );

        // 6. Absolute path and `..` traversal must be rejected (build raw tar
        // headers directly since `tar::Builder::append_data` refuses them).
        let raw_single_entry_tar = |name: &str, data: &[u8]| -> Vec<u8> {
            let mut raw = Vec::new();
            let mut hdr = tar::Header::new_gnu();
            hdr.set_entry_type(tar::EntryType::Regular);
            hdr.set_size(data.len() as u64);
            hdr.set_mode(0o644);
            let name_bytes = name.as_bytes();
            hdr.as_gnu_mut().unwrap().name[..name_bytes.len()].copy_from_slice(name_bytes);
            hdr.set_cksum();
            raw.extend_from_slice(hdr.as_bytes());
            raw.extend_from_slice(data);
            let pad = (512 - (data.len() % 512)) % 512;
            raw.extend(std::iter::repeat_n(0u8, pad));
            raw.extend(std::iter::repeat_n(0u8, 1024));
            raw
        };
        let abs_err = validate_webapp_archive(
            &compress(&raw_single_entry_tar("/etc/passwd", b"root")),
            source,
        )
        .expect_err("absolute path must be rejected");
        assert!(
            abs_err.to_string().contains("points outside the website"),
            "expected outside-website error, got: {abs_err:#}"
        );

        let traversal_err = validate_webapp_archive(
            &compress(&raw_single_entry_tar("../escape.html", b"bad")),
            source,
        )
        .expect_err("parent traversal path must be rejected");
        assert!(
            traversal_err
                .to_string()
                .contains("points outside the website"),
            "expected outside-website error, got: {traversal_err:#}"
        );

        // 7. Regular file ending with `/` must be rejected.
        let mut trailing_slash_tar = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut trailing_slash_tar);
            let mut hdr = tar::Header::new_gnu();
            hdr.set_entry_type(tar::EntryType::Regular);
            hdr.set_size(3);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            tar.append_data(&mut hdr, "ambig/", &b"abc"[..]).unwrap();
            tar.finish().unwrap();
        }
        let slash_err = validate_webapp_archive(&compress(&trailing_slash_tar), source)
            .expect_err("regular file with trailing slash must be rejected");
        assert!(
            slash_err
                .to_string()
                .contains("regular file path must not end with '/'"),
            "expected trailing-slash error, got: {slash_err:#}"
        );

        // 8. Duplicate normalized entry paths must be rejected.
        let mut dup_tar = Vec::new();
        {
            let mut tar = tar::Builder::new(&mut dup_tar);
            for path in ["index.html", "./index.html"] {
                let mut hdr = tar::Header::new_gnu();
                hdr.set_size(2);
                hdr.set_mode(0o644);
                hdr.set_cksum();
                tar.append_data(&mut hdr, path, &b"ok"[..]).unwrap();
            }
            tar.finish().unwrap();
        }
        let dup_err = validate_webapp_archive(&compress(&dup_tar), source)
            .expect_err("duplicate normalized entry must be rejected");
        assert!(
            dup_err.to_string().contains("duplicates or conflicts"),
            "expected duplicate error, got: {dup_err:#}"
        );
    }

    #[test]
    fn resolve_related_contracts_returns_explicit_error_when_set() {
        assert!(resolve_related_contracts(None).is_ok());
        let err = resolve_related_contracts(Some(std::path::Path::new("related.json")))
            .expect_err("setting --related-contracts must return an error instead of panicking");
        assert!(
            err.to_string().contains("--related-contracts"),
            "unexpected error: {err:#}"
        );
    }

    // ---------------------------------------------------------------
    // subscribe: updates that arrive before the subscribe confirmation
    // ---------------------------------------------------------------

    type ServerSocket = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

    /// Upper bound on any single wait in the subscribe tests, so that a
    /// regression fails instead of hanging.
    const SUBSCRIBE_TEST_LIMIT: Duration = Duration::from_secs(20);

    fn subscribe_test_key() -> ContractKey {
        ContractKey::from_id_and_code(ContractInstanceId::new([7; 32]), CodeHash::new([9; 32]))
    }

    fn update_notification(state: &[u8]) -> ContractResponse {
        ContractResponse::UpdateNotification {
            key: subscribe_test_key(),
            update: UpdateData::State(State::from(state.to_vec())),
        }
    }

    fn subscribe_response(subscribed: bool) -> ContractResponse {
        ContractResponse::SubscribeResponse {
            key: subscribe_test_key(),
            subscribed,
        }
    }

    async fn send_response(ws: &mut ServerSocket, response: ContractResponse) {
        use futures::SinkExt;
        let response: HostResponse<WrappedState> = HostResponse::ContractResponse(response);
        let bytes = bincode::serialize(&Ok::<_, freenet_stdlib::client_api::ClientError>(response))
            .expect("serialize response");
        // The client may already have hung up; the test asserts on its result.
        let _ = ws
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                bytes.into(),
            ))
            .await;
    }

    /// Run the real `subscribe` command against a mock node. `node` takes over
    /// the connection once the subscribe request has arrived, and the
    /// connection drops when it returns. Yields the error `subscribe` ended with
    /// (it only returns `Ok` on Ctrl+C).
    async fn subscribe_against<F>(
        output: Option<PathBuf>,
        timeout_secs: u64,
        node: impl FnOnce(ServerSocket) -> F,
    ) -> anyhow::Error
    where
        F: std::future::Future<Output = ()>,
    {
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("bind");
        let port = listener.local_addr().expect("local addr").port();
        let config = SubscribeConfig {
            key: subscribe_test_key().id().to_string(),
            output,
            timeout: Some(timeout_secs),
        };
        let base = BaseConfig {
            paths: Default::default(),
            mode: OperationMode::Local,
            port,
            address: std::net::Ipv4Addr::LOCALHOST.into(),
            node_url: None,
        };
        let server = async {
            use futures::StreamExt;
            let (stream, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(stream)
                .await
                .expect("ws accept");
            ws.next().await.expect("request").expect("receive request");
            node(ws).await;
            // Leave the result to `subscribe`.
            std::future::pending::<()>().await
        };
        tokio::time::timeout(SUBSCRIBE_TEST_LIMIT, async {
            tokio::select! {
                result = subscribe(config, base) => {
                    result.expect_err("subscribe only returns Ok on Ctrl+C")
                }
                () = server => unreachable!("the mock node never finishes"),
            }
        })
        .await
        .expect("subscribe did not finish")
    }

    async fn wait_for_file(path: &std::path::Path, expected: &[u8]) {
        while std::fs::read(path).ok().as_deref() != Some(expected) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The node registers the subscriber before the network subscribe finishes,
    /// so an update can overtake the confirmation. It must be delivered at once,
    /// and the command must carry on to the confirmation and later updates.
    #[tokio::test]
    async fn subscribe_accepts_update_before_confirmation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let output = dir.path().join("update.bin");
        let delivered = std::cell::Cell::new(0);
        let err = subscribe_against(Some(output.clone()), 15, async |mut ws| {
            // Each step waits for the previous one, so the early updates are
            // delivered before the confirmation is even sent.
            for (i, early) in [b"early 1", b"early 2"].into_iter().enumerate() {
                send_response(&mut ws, update_notification(early)).await;
                wait_for_file(&output, early).await;
                delivered.set(i + 1);
            }
            send_response(&mut ws, subscribe_response(true)).await;
            send_response(&mut ws, update_notification(b"late")).await;
            wait_for_file(&output, b"late").await;
            delivered.set(3);
        })
        .await;

        assert_eq!(delivered.get(), 3, "subscribe stopped early: {err:#}");
        // The mock node hanging up is what ended the command.
        assert!(err.to_string().contains("Connection error"), "{err:#}");
    }

    /// An early update is not a confirmation: a refusal after it still fails.
    #[tokio::test]
    async fn subscribe_reports_refusal_after_early_update() {
        for (refusal, expected) in [
            (subscribe_response(false), "Subscription rejected"),
            (
                ContractResponse::NotFound {
                    instance_id: *subscribe_test_key().id(),
                },
                "Contract not found",
            ),
        ] {
            let err = subscribe_against(None, 15, async |mut ws| {
                send_response(&mut ws, update_notification(b"early")).await;
                send_response(&mut ws, refusal).await;
                std::future::pending::<()>().await
            })
            .await;
            assert!(err.to_string().contains(expected), "{err:#}");
        }
    }

    /// `--timeout` bounds the whole wait for the confirmation. Updates that keep
    /// arriving faster than the timeout must not extend it.
    #[tokio::test]
    async fn subscribe_early_updates_do_not_extend_confirmation_timeout() {
        let err = subscribe_against(None, 1, async |mut ws| {
            loop {
                send_response(&mut ws, update_notification(b"early")).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        let timeout = err
            .downcast_ref::<ResponseTimeout>()
            .unwrap_or_else(|| panic!("expected ResponseTimeout, got: {err:#}"));
        assert_eq!(timeout.timeout, Duration::from_secs(1));
    }

    /// Only updates are accepted early; any other response is still an error.
    #[tokio::test]
    async fn subscribe_rejects_unrelated_response_before_confirmation() {
        let err = subscribe_against(None, 15, async |mut ws| {
            send_response(
                &mut ws,
                ContractResponse::PutResponse {
                    key: subscribe_test_key(),
                },
            )
            .await;
            std::future::pending::<()>().await
        })
        .await;
        assert!(err.to_string().contains("Unexpected response"), "{err:#}");
    }
}
