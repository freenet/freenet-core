use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use ciborium::ser::into_writer;
use clap::Subcommand;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use freenet::dev_tool::{
    MAX_CONTRACT_STATE_SIZE, MAX_WEBSITE_ENTRIES, MAX_WEBSITE_FILE_BYTES, MAX_WEBSITE_PATH_BYTES,
    MAX_WEBSITE_PATH_DEPTH, MAX_WEBSITE_UNPACKED_BYTES,
};
use freenet::server::WebApp;
use freenet_stdlib::client_api::{ContractRequest, ContractResponse, HostResponse};
use freenet_stdlib::prelude::*;
use serde::{Deserialize, Serialize};
use xz2::write::XzEncoder;

use crate::commands::{
    ResponseTimeout, close_api_client, execute_command, resolve_response_timeout, start_api_client,
};
use crate::config::BaseConfig;

/// Pre-compiled website container contract WASM, embedded at build time.
///
/// This binary is committed at `crates/fdev/resources/website_contract.wasm` and is NOT
/// recompiled when building fdev. If the contract source (`crates/website-contract/src/lib.rs`)
/// changes, the WASM must be manually rebuilt and the updated binary committed. See
/// `crates/website-contract/README.md` for the rebuild procedure.
///
/// Changing this binary changes all contract keys produced by `fdev website init`.
const WEBSITE_CONTRACT_WASM: &[u8] = include_bytes!("../resources/website_contract.wasm");

/// Metadata for a website container state, serialized as CBOR.
/// Must match the struct in the website-contract crate.
#[derive(Serialize, Deserialize)]
struct WebContainerMetadata {
    version: u32,
    signature: Signature,
}

#[derive(Subcommand, Clone)]
pub enum WebsiteCommand {
    /// Generate a new signing keypair for website publishing.
    ///
    /// Keys are stored in ~/.config/freenet/website-keys/<name>.toml.
    /// Each name produces a unique contract key (website address).
    Init {
        /// Name for this website (e.g., "my-blog", "docs")
        name: String,
    },
    /// Publish a directory as a new website to Freenet
    Publish {
        /// Directory containing the website files (must contain index.html)
        directory: PathBuf,
        /// Name of the key to use (from `fdev website init <name>`)
        #[arg(long, short)]
        key: String,
        /// Path to a custom contract WASM file (uses built-in contract by default)
        #[arg(long)]
        contract_wasm: Option<PathBuf>,
        /// Maximum seconds to wait for the node's response before giving up.
        /// Takes precedence over the `FDEV_RESPONSE_TIMEOUT` env var; when
        /// neither is set the default of 300s applies. See issue #4102.
        #[arg(long)]
        timeout: Option<u64>,
    },
    /// Update an existing website with new content (publishes with a higher version)
    Update {
        /// Directory containing the updated website files
        directory: PathBuf,
        /// Name of the key to use (from `fdev website init <name>`)
        #[arg(long, short)]
        key: String,
        /// Path to a custom contract WASM file (uses built-in contract by default)
        #[arg(long)]
        contract_wasm: Option<PathBuf>,
        /// Maximum seconds to wait for the node's response before giving up.
        /// Takes precedence over the `FDEV_RESPONSE_TIMEOUT` env var; when
        /// neither is set the default of 300s applies. See issue #4102.
        #[arg(long)]
        timeout: Option<u64>,
    },
    /// List all website signing keys
    List,
}

fn keys_dir() -> anyhow::Result<PathBuf> {
    let config_dir = dirs::config_dir().context("Could not determine config directory")?;
    Ok(config_dir.join("freenet").join("website-keys"))
}

fn key_path_for_name(name: &str) -> anyhow::Result<PathBuf> {
    Ok(keys_dir()?.join(format!("{name}.toml")))
}

fn read_signing_key(name: &str) -> anyhow::Result<SigningKey> {
    let path = key_path_for_name(name)?;
    let config_str = fs::read_to_string(&path).with_context(|| {
        format!(
            "No key named '{}'. Run `fdev website init {}` first.",
            name, name
        )
    })?;
    let config: toml::Table = toml::from_str(&config_str)?;
    let key_hex = config
        .get("keys")
        .and_then(|k| k.get("signing_key"))
        .and_then(|v| v.as_str())
        .context("Missing keys.signing_key in config")?;
    let key_bytes = hex::decode(key_hex).context("Invalid hex in signing key")?;
    let key_array: [u8; 32] = key_bytes
        .try_into()
        .map_err(|v: Vec<u8>| anyhow::anyhow!("Signing key must be 32 bytes, got {}", v.len()))?;
    Ok(SigningKey::from_bytes(&key_array))
}

fn compress_directory(dir: &Path) -> anyhow::Result<Vec<u8>> {
    // Verify index.html exists
    let index_path = dir.join("index.html");
    if !index_path.exists() {
        anyhow::bail!(
            "Directory {} does not contain index.html. \
             A website must have an index.html at its root.",
            dir.display()
        );
    }

    // The archive is built in memory, so check file sizes from metadata first:
    // a site with a file over the node's limit is refused without reading it.
    check_unpack_limits(&prescan_sizes(dir), dir, true)?;

    // Create tar archive
    let mut tar_buf = Vec::new();
    {
        let mut tar = tar::Builder::new(&mut tar_buf);
        // Nodes refuse GNU sparse entries, which the builder emits by default
        // for files with holes; store every file whole.
        tar.sparse(false);
        tar.append_dir_all(".", dir)
            .with_context(|| format!("Failed to create tar archive from {}", dir.display()))?;
        tar.finish()?;
    }
    let stats = ensure_within_unpack_limits(&tar_buf, dir)?;
    if stats.entries > PREVIOUS_NODE_MAX_ENTRIES {
        eprintln!(
            "Warning: this website has {} files and folders. Nodes from releases before \
             the {MAX_WEBSITE_ENTRIES} limit refuse websites with more than \
             {PREVIOUS_NODE_MAX_ENTRIES}, so visitors on older nodes cannot open it until \
             they update.",
            stats.entries
        );
    }

    // Compress with xz
    let mut xz_buf = Vec::new();
    {
        let mut encoder = XzEncoder::new(&mut xz_buf, 6);
        encoder.write_all(&tar_buf)?;
        encoder.finish()?;
    }

    println!(
        "Compressed {} -> {} bytes ({} files)",
        dir.display(),
        xz_buf.len(),
        count_files(dir)?
    );
    Ok(xz_buf)
}

/// Refuse a site that every node would refuse to unpack.
///
/// Nodes cap a website archive's entries (files and folders, root included),
/// its total unpacked bytes, its largest file and how deep its paths nest, and
/// accept only regular files and folders (`freenet::server`'s `app_packaging`
/// limits). Publishing a site over any of them succeeds, and then every
/// visitor's node refuses to open it, so the author would find out only from
/// visitors (#6551). This reads the archive that will be published, so it
/// counts the entries a node counts. (A node also caps the raw decompressed
/// stream, headers included, at a bound these limits keep a normal site far
/// below; that one is not re-checked here.)
pub(crate) fn ensure_within_unpack_limits(
    tar_bytes: &[u8],
    dir: &Path,
) -> anyhow::Result<ArchiveStats> {
    let stats = archive_stats(tar_bytes)?;
    check_unpack_limits(&stats, dir, true)?;
    Ok(stats)
}

/// Same node unpack-limit check as [`ensure_within_unpack_limits`], formatted
/// for a pre-compressed archive file (`--webapp-archive`) rather than a source
/// directory.
pub(crate) fn ensure_archive_within_unpack_limits(
    tar_bytes: &[u8],
    archive_path: &Path,
) -> anyhow::Result<ArchiveStats> {
    let stats = archive_stats(tar_bytes)?;
    check_unpack_limits(&stats, archive_path, false)?;
    Ok(stats)
}

/// The entry limit of nodes released before it was raised to
/// `MAX_WEBSITE_ENTRIES` (#6551). A site between the two publishes, with a
/// warning, since those nodes cannot open it until they update.
const PREVIOUS_NODE_MAX_ENTRIES: usize = 4096;

/// File sizes under `dir` from metadata, before anything is read. Symlinks
/// are followed, as the archive builder follows them.
fn prescan_sizes(dir: &Path) -> ArchiveStats {
    let mut stats = ArchiveStats::default();
    for path in walkdir(dir).unwrap_or_default() {
        if let Ok(meta) = fs::metadata(&path) {
            let size = meta.len();
            stats.total = stats.total.saturating_add(size);
            if stats.largest.as_ref().is_none_or(|(l, _)| size > *l) {
                let shown = path.strip_prefix(dir).unwrap_or(&path).to_path_buf();
                stats.largest = Some((size, shown));
            }
        }
    }
    stats
}

/// What the node's unpack limits look at, read from a tar archive.
#[derive(Debug, Default)]
pub(crate) struct ArchiveStats {
    entries: usize,
    longest_path: Option<(usize, PathBuf)>,
    total: u64,
    largest: Option<(u64, PathBuf)>,
    deepest: Option<(usize, PathBuf)>,
    unsupported: Option<(PathBuf, tar::EntryType)>,
    invalid_path: Option<(PathBuf, &'static str)>,
    duplicate_or_conflicting: Option<PathBuf>,
}

fn archive_stats(tar_bytes: &[u8]) -> anyhow::Result<ArchiveStats> {
    use std::collections::HashSet;
    use std::path::Component;

    let mut stats = ArchiveStats::default();
    let mut seen_files: HashSet<PathBuf> = HashSet::new();
    let mut seen_dirs: HashSet<PathBuf> = HashSet::new();

    for entry in tar::Archive::new(tar_bytes).entries()? {
        let entry = entry?;
        stats.entries += 1;
        let path_bytes = entry.path_bytes();
        let path_len = path_bytes.len();
        let ends_with_slash = path_bytes.ends_with(b"/");
        let path = entry.path()?.into_owned();
        if stats
            .longest_path
            .as_ref()
            .is_none_or(|(l, _)| path_len > *l)
        {
            stats.longest_path = Some((path_len, path.clone()));
        }
        let entry_type = entry.header().entry_type();

        // Reject absolute/rooted paths and `..` traversal (matching
        // `app_packaging::WebApp::unpack`).
        if stats.invalid_path.is_none()
            && (path.is_absolute()
                || path.components().any(|c| {
                    matches!(
                        c,
                        Component::ParentDir | Component::Prefix(_) | Component::RootDir
                    )
                }))
        {
            stats.invalid_path = Some((path.clone(), "points outside the website"));
        }

        let normal_parts: Vec<&std::ffi::OsStr> = path
            .components()
            .filter_map(|c| match c {
                Component::Normal(p) => Some(p),
                _ => None,
            })
            .collect();
        let depth = normal_parts.len();
        if stats.deepest.as_ref().is_none_or(|(d, _)| depth > *d) {
            stats.deepest = Some((depth, path.clone()));
        }
        match entry_type {
            tar::EntryType::Regular => {
                let size = entry.size();
                let is_legacy_bsd_dir = entry.header().as_ustar().is_none() && ends_with_slash;
                if stats.invalid_path.is_none() {
                    if normal_parts.is_empty() {
                        stats.invalid_path =
                            Some((path.clone(), "regular file has empty normalized path"));
                    } else if ends_with_slash && (!is_legacy_bsd_dir || size != 0) {
                        stats.invalid_path =
                            Some((path.clone(), "regular file path must not end with '/'"));
                    }
                }
                if !normal_parts.is_empty() && stats.duplicate_or_conflicting.is_none() {
                    let mut rel = PathBuf::new();
                    for part in &normal_parts[..normal_parts.len() - 1] {
                        rel.push(part);
                        if seen_files.contains(&rel) {
                            stats.duplicate_or_conflicting = Some(path.clone());
                            break;
                        }
                        seen_dirs.insert(rel.clone());
                    }
                    if stats.duplicate_or_conflicting.is_none() {
                        rel.push(normal_parts[normal_parts.len() - 1]);
                        if is_legacy_bsd_dir {
                            if seen_files.contains(&rel) {
                                stats.duplicate_or_conflicting = Some(path.clone());
                            } else {
                                seen_dirs.insert(rel);
                            }
                        } else if seen_files.contains(&rel) || seen_dirs.contains(&rel) {
                            stats.duplicate_or_conflicting = Some(path.clone());
                        } else {
                            seen_files.insert(rel);
                        }
                    }
                }
                stats.total = stats.total.saturating_add(size);
                if stats.largest.as_ref().is_none_or(|(l, _)| size > *l) {
                    stats.largest = Some((size, path));
                }
            }
            tar::EntryType::Directory => {
                if !normal_parts.is_empty() && stats.duplicate_or_conflicting.is_none() {
                    let mut rel = PathBuf::new();
                    for part in &normal_parts[..normal_parts.len() - 1] {
                        rel.push(part);
                        if seen_files.contains(&rel) {
                            stats.duplicate_or_conflicting = Some(path.clone());
                            break;
                        }
                        seen_dirs.insert(rel.clone());
                    }
                    if stats.duplicate_or_conflicting.is_none() {
                        rel.push(normal_parts[normal_parts.len() - 1]);
                        if seen_files.contains(&rel) {
                            stats.duplicate_or_conflicting = Some(path.clone());
                        } else {
                            seen_dirs.insert(rel);
                        }
                    }
                }
            }
            other => {
                if stats.unsupported.is_none() {
                    stats.unsupported = Some((path, other));
                }
            }
        }
    }
    Ok(stats)
}

/// The decision half of [`ensure_within_unpack_limits`].
fn check_unpack_limits(stats: &ArchiveStats, source: &Path, is_dir: bool) -> anyhow::Result<()> {
    // Sizes in exact bytes: a site one byte over a limit would otherwise read
    // as "128.0 MiB, over the 128 MiB limit".
    let mib = |bytes: u64| bytes / (1024 * 1024);
    let entries = stats.entries;
    if entries > MAX_WEBSITE_ENTRIES {
        if is_dir {
            anyhow::bail!(
                "{dir} has {entries} files and folders (counting {dir} itself); Freenet nodes \
                 refuse to open a website with more than {MAX_WEBSITE_ENTRIES}. Split it into \
                 several websites or combine small files.",
                dir = source.display(),
            );
        } else {
            anyhow::bail!(
                "{archive} has {entries} files and folders; Freenet nodes refuse to open a \
                 website with more than {MAX_WEBSITE_ENTRIES}. Split it into several websites \
                 or combine small files.",
                archive = source.display(),
            );
        }
    }
    if let Some((path, entry_type)) = &stats.unsupported {
        anyhow::bail!(
            "{} is a {entry_type:?} entry; Freenet nodes refuse to open a website containing \
             anything other than regular files and folders.",
            path.display(),
        );
    }
    if let Some((path, reason)) = &stats.invalid_path {
        anyhow::bail!(
            "{} is an invalid archive path ({reason}); Freenet nodes refuse to unpack it.",
            path.display(),
        );
    }
    if let Some(path) = &stats.duplicate_or_conflicting {
        anyhow::bail!(
            "{} duplicates or conflicts with an earlier entry in the archive; Freenet nodes \
             refuse to unpack it.",
            path.display(),
        );
    }
    if let Some((len, path)) = stats
        .longest_path
        .as_ref()
        .filter(|(len, _)| *len > MAX_WEBSITE_PATH_BYTES)
    {
        anyhow::bail!(
            "{} is a {len}-byte path; Freenet nodes refuse to open a website with a path \
             longer than {MAX_WEBSITE_PATH_BYTES} bytes.",
            path.display(),
        );
    }
    if let Some((depth, path)) = stats
        .deepest
        .as_ref()
        .filter(|(depth, _)| *depth > MAX_WEBSITE_PATH_DEPTH)
    {
        anyhow::bail!(
            "{} is nested {depth} levels deep; Freenet nodes refuse to open a website with \
             paths more than {MAX_WEBSITE_PATH_DEPTH} levels deep.",
            path.display(),
        );
    }
    let total = stats.total;
    if total > MAX_WEBSITE_UNPACKED_BYTES {
        let largest_listing = if is_dir {
            largest_files(source)
        } else {
            String::new()
        };
        anyhow::bail!(
            "{source} is {total} bytes before compression; Freenet nodes refuse to open a \
             website larger than {MAX_WEBSITE_UNPACKED_BYTES} bytes ({} MiB) unpacked. Host \
             large media separately and link to it.{largest_listing}",
            mib(MAX_WEBSITE_UNPACKED_BYTES),
            source = source.display(),
        );
    }
    if let Some((size, path)) = stats
        .largest
        .as_ref()
        .filter(|(size, _)| *size > MAX_WEBSITE_FILE_BYTES)
    {
        anyhow::bail!(
            "{} is {size} bytes; Freenet nodes refuse to open a website containing a file \
             larger than {MAX_WEBSITE_FILE_BYTES} bytes ({} MiB). Host large media \
             separately and link to it.",
            path.display(),
            mib(MAX_WEBSITE_FILE_BYTES),
        );
    }
    Ok(())
}

fn count_files(dir: &Path) -> anyhow::Result<usize> {
    let mut count = 0;
    for entry in walkdir(dir)? {
        if entry.is_file() {
            count += 1;
        }
    }
    Ok(count)
}

fn walkdir(dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            files.extend(walkdir(&path)?);
        } else {
            files.push(path);
        }
    }
    Ok(files)
}

fn generate_version() -> anyhow::Result<u32> {
    // Use unix timestamp (seconds since epoch) as the version.
    //
    // Second granularity — not minute granularity — is required (#4064): the
    // website contract's update_state rejects any state whose version is not
    // strictly greater than the current one. With minute granularity
    // (unix_secs / 60), two republishes within the same wall-clock minute tie,
    // and subscribed peers reject the broadcast with
    // "New state version X must be higher than current version X", staying
    // pinned to the old build. Seconds give each republish (>= 1s apart) a
    // strictly higher version.
    //
    // This is backward-compatible with sites already published at minute
    // granularity: seconds-since-epoch (~1.78e9) is strictly greater than any
    // minute-granularity value (~2.96e7), so the first seconds-based republish
    // always supersedes the old state. u32 holds seconds-since-epoch until 2106.
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("System clock is before Unix epoch")?
        .as_secs();
    Ok(secs as u32)
}

fn sign_webapp(
    webapp_bytes: &[u8],
    version: u32,
    signing_key: &SigningKey,
) -> WebContainerMetadata {
    let mut message = version.to_be_bytes().to_vec();
    message.extend_from_slice(webapp_bytes);
    let signature = signing_key.sign(&message);
    WebContainerMetadata { version, signature }
}

/// Fail fast if a packed website state exceeds the node's contract-state limit.
///
/// A node's state store rejects any state larger than [`MAX_CONTRACT_STATE_SIZE`]
/// (50 MiB). Without this pre-flight check the oversized PUT is sent and rejected
/// by the node either way, but with an opaque message: a state in the ~50-64 MiB
/// range reassembles fine and is rejected by the node's own state-size check
/// (`state size X bytes exceeds maximum allowed 52428800 bytes`), while a very
/// large site (>64 MiB serialized) exceeds the WebSocket transport cap and is
/// rejected during stream reassembly with a cryptic
/// `stream reassembly error: total_chunks N exceeds maximum 256` message
/// (issue #4653). Checking here lets us surface the actual size, the limit, and
/// a concrete remediation hint before anything is sent.
fn ensure_state_within_limit(state_len: usize, dir: &Path) -> anyhow::Result<()> {
    if state_len > MAX_CONTRACT_STATE_SIZE {
        let state_mib = state_len as f64 / (1024.0 * 1024.0);
        let limit_mib = MAX_CONTRACT_STATE_SIZE / (1024 * 1024);
        anyhow::bail!(
            "Website is {state_mib:.1} MiB after compression, exceeding Freenet's \
             {limit_mib} MiB contract-state limit. Reduce the size of {dir}: check for \
             large media files, or an accidentally included node_modules/, .git/, or \
             build/target/ directory.{largest}",
            dir = dir.display(),
            largest = largest_files(dir),
        );
    }
    Ok(())
}

/// The largest files under `dir` (uncompressed sizes), one per line after a
/// heading, or an empty string if none can be read. Best effort: it only
/// decorates a message, so it never returns an error. A file whose size cannot
/// be read is skipped; if any directory cannot be listed, the whole list is
/// omitted.
fn largest_files(dir: &Path) -> String {
    let mib = |bytes: u64| bytes as f64 / (1024.0 * 1024.0);
    let mut files: Vec<(u64, PathBuf)> = walkdir(dir)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|path| Some((fs::metadata(&path).ok()?.len(), path)))
        .collect();
    if files.is_empty() {
        return String::new();
    }
    files.sort_by_key(|(len, _)| std::cmp::Reverse(*len));
    let lines: Vec<String> = files
        .iter()
        .take(LARGE_SITE_FILES_SHOWN)
        .map(|(len, path)| {
            let shown = path.strip_prefix(dir).unwrap_or(path);
            format!("  {:>7.1} MiB  {}", mib(*len), shown.display())
        })
        .collect();
    format!(
        "\nLargest files (before compression):\n{}",
        lines.join("\n")
    )
}

/// Packed state size above which `publish` warns that the site is large.
///
/// A nudge, not a limit: the publish goes ahead. Every visitor's node fetches
/// the whole state before it can show any page, and every republish ships it
/// again, so a site this size loads slowly for everyone. Typical sites are a
/// few MiB; the hard ceiling is [`MAX_CONTRACT_STATE_SIZE`].
const LARGE_SITE_WARNING_BYTES: usize = 10 * 1024 * 1024;

/// How many of the largest files the size messages name.
const LARGE_SITE_FILES_SHOWN: usize = 3;

/// The warning `publish` prints for a large site, or `None` at or below
/// [`LARGE_SITE_WARNING_BYTES`]. Names the largest files, since one or two
/// media files are usually most of it.
///
/// It measures the packed (compressed) state, which is what the network
/// carries and every visitor downloads. A node's unpack limits (entries and
/// uncompressed bytes) are a separate, hard check: [`ensure_within_unpack_limits`]
/// refuses to publish a site over them.
fn large_site_warning(state_len: usize, dir: &Path) -> Option<String> {
    if state_len <= LARGE_SITE_WARNING_BYTES {
        return None;
    }
    Some(format!(
        "Warning: this website is {:.1} MiB after compression. Every visitor's node \
         downloads the whole site before it can show a page, and each republish sends it \
         again, so large sites load slowly. Consider hosting large media separately and \
         linking to it.{}",
        state_len as f64 / (1024.0 * 1024.0),
        largest_files(dir),
    ))
}

fn load_contract_wasm(custom_path: Option<&Path>) -> anyhow::Result<Vec<u8>> {
    match custom_path {
        Some(path) => {
            let mut buf = Vec::new();
            File::open(path)
                .with_context(|| format!("Failed to open contract WASM: {}", path.display()))?
                .read_to_end(&mut buf)?;
            Ok(buf)
        }
        None => Ok(WEBSITE_CONTRACT_WASM.to_vec()),
    }
}

fn build_contract_key(wasm_bytes: &[u8], verifying_key: &VerifyingKey) -> ContractKey {
    let code = ContractCode::from(wasm_bytes.to_vec());
    let params = Parameters::from(verifying_key.to_bytes().to_vec());
    let wrapped = WrappedContract::new(Arc::new(code), params);
    let api_version = ContractWasmAPIVersion::V1(wrapped);
    let container = ContractContainer::from(api_version);
    container.key()
}

pub fn init(name: String) -> anyhow::Result<()> {
    let mut key_bytes = [0u8; 32];
    rand::fill(&mut key_bytes);
    let signing_key = SigningKey::from_bytes(&key_bytes);
    let verifying_key = signing_key.verifying_key();

    let signing_hex = hex::encode(signing_key.to_bytes());
    let verifying_hex = hex::encode(verifying_key.to_bytes());
    let config =
        format!("[keys]\nsigning_key = \"{signing_hex}\"\nverifying_key = \"{verifying_hex}\"\n");

    let path = key_path_for_name(&name)?;

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    if path.exists() {
        anyhow::bail!(
            "Key '{}' already exists at {}. \
             Remove it first if you want to generate a new keypair. \
             WARNING: Losing your signing key means you can never update your website.",
            name,
            path.display()
        );
    }

    fs::write(&path, &config)?;

    // Show the contract key so the user knows their website URL
    let wasm_bytes = WEBSITE_CONTRACT_WASM;
    let key = build_contract_key(wasm_bytes, &verifying_key);

    println!(
        "Keypair '{}' generated and saved to: {}",
        name,
        path.display()
    );
    println!();
    println!("Your website contract key: {key}");
    println!("Website URL: http://127.0.0.1:7509/v1/contract/web/{key}/");
    println!();
    println!("To publish:  fdev website publish ./my-site/ --key {name}");
    println!("To update:   fdev website update ./my-site/ --key {name}");
    println!();
    println!(
        "IMPORTANT: Back up your key file! Losing it means you can never update your website."
    );
    Ok(())
}

pub fn list() -> anyhow::Result<()> {
    let dir = keys_dir()?;
    if !dir.exists() {
        println!("No website keys found. Run `fdev website init <name>` to create one.");
        return Ok(());
    }
    let mut found = false;
    for entry in fs::read_dir(&dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) == Some("toml") {
            let name = path.file_stem().unwrap_or_default().to_string_lossy();
            // Try to read the key and compute the contract key
            match read_signing_key(&name) {
                Ok(signing_key) => {
                    let verifying_key = signing_key.verifying_key();
                    let key = build_contract_key(WEBSITE_CONTRACT_WASM, &verifying_key);
                    println!("{name}  {key}");
                }
                Err(_) => {
                    println!("{name}  (invalid key file)");
                }
            }
            found = true;
        }
    }
    if !found {
        println!("No website keys found. Run `fdev website init <name>` to create one.");
    }
    Ok(())
}

pub async fn publish(
    directory: PathBuf,
    key_name: String,
    contract_wasm: Option<PathBuf>,
    timeout_secs: Option<u64>,
    base_config: BaseConfig,
) -> anyhow::Result<()> {
    let signing_key = read_signing_key(&key_name)?;
    let verifying_key = signing_key.verifying_key();
    let wasm_bytes = load_contract_wasm(contract_wasm.as_deref())?;

    // Compress website directory
    let webapp_bytes = compress_directory(&directory)?;

    // Sign
    let version = generate_version()?;
    let metadata = sign_webapp(&webapp_bytes, version, &signing_key);

    // Serialize metadata
    let mut metadata_bytes = Vec::new();
    into_writer(&metadata, &mut metadata_bytes)
        .map_err(|e| anyhow::anyhow!("Failed to serialize metadata: {}", e))?;

    // Build contract
    let params = Parameters::from(verifying_key.to_bytes().to_vec());
    let code = ContractCode::from(wasm_bytes);
    let wrapped = WrappedContract::new(Arc::new(code), params);
    let api_version = ContractWasmAPIVersion::V1(wrapped);
    let contract = ContractContainer::from(api_version);
    let key = contract.key();

    // Build WebApp state
    let webapp = WebApp::from_compressed(metadata_bytes, webapp_bytes)?;
    let state: State = webapp.pack()?.into();

    // Pre-flight size check: reject an oversized site here with a clear,
    // actionable error rather than letting the node reject it with an opaque
    // message (its state-size limit for ~50-64 MiB, or a cryptic chunk-count
    // stream-reassembly error for >64 MiB serialized) (#4653).
    ensure_state_within_limit(state.as_ref().len(), &directory)?;
    if let Some(warning) = large_site_warning(state.as_ref().len(), &directory) {
        eprintln!("{warning}");
    }

    println!("Publishing website as contract {key} (version {version})");

    let request = ContractRequest::Put {
        contract,
        state: state.to_vec().into(),
        related_contracts: Default::default(),
        subscribe: false,
        blocking_subscribe: false,
    }
    .into();

    let mut client = start_api_client(base_config).await?;
    execute_command(request, &mut client).await?;

    let timeout = resolve_response_timeout(timeout_secs);
    let result = match tokio::time::timeout(timeout, client.recv()).await {
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::PutResponse {
            key: response_key,
        }))) => {
            println!("Website published successfully!");
            println!("URL: http://127.0.0.1:7509/v1/contract/web/{response_key}/");
            Ok(())
        }
        Ok(Ok(HostResponse::ContractResponse(ContractResponse::UpdateResponse {
            key: response_key,
            ..
        }))) => {
            println!("Website updated successfully!");
            println!("URL: http://127.0.0.1:7509/v1/contract/web/{response_key}/");
            Ok(())
        }
        Ok(Ok(other)) => Err(anyhow::anyhow!("Unexpected response: {:?}", other)),
        Ok(Err(e)) => Err(anyhow::anyhow!("Failed to receive response: {e}")),
        Err(_) => Err(ResponseTimeout {
            target: format!("website contract {key}"),
            timeout,
        }
        .into()),
    };

    close_api_client(&mut client).await;
    result
}

pub async fn update(
    directory: PathBuf,
    key_name: String,
    contract_wasm: Option<PathBuf>,
    timeout_secs: Option<u64>,
    base_config: BaseConfig,
) -> anyhow::Result<()> {
    // Update is the same as publish -- the node handles PUT vs UPDATE based on
    // whether the contract already exists. The contract's update_state validates
    // that the version is strictly increasing.
    publish(
        directory,
        key_name,
        contract_wasm,
        timeout_secs,
        base_config,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Override the keys directory for testing by writing directly to a temp path
    /// and calling the internal parsing logic.
    fn read_key_from_path(path: &Path) -> anyhow::Result<SigningKey> {
        let config_str = fs::read_to_string(path)
            .with_context(|| format!("Failed to read key file: {}", path.display()))?;
        let config: toml::Table = toml::from_str(&config_str)?;
        let key_hex = config
            .get("keys")
            .and_then(|k| k.get("signing_key"))
            .and_then(|v| v.as_str())
            .context("Missing keys.signing_key in config")?;
        let key_bytes = hex::decode(key_hex).context("Invalid hex in signing key")?;
        let key_array: [u8; 32] = key_bytes.try_into().map_err(|v: Vec<u8>| {
            anyhow::anyhow!("Signing key must be 32 bytes, got {}", v.len())
        })?;
        Ok(SigningKey::from_bytes(&key_array))
    }

    #[test]
    fn test_read_signing_key_missing_section() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-keys.toml");

        // Missing [keys] section entirely
        fs::write(&path, "[other]\nfoo = \"bar\"\n").unwrap();
        let result = read_key_from_path(&path);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Missing keys.signing_key"),
            "should report missing key, not panic"
        );
    }

    #[test]
    fn test_read_signing_key_missing_key_field() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-keys.toml");

        // Has [keys] but no signing_key
        fs::write(&path, "[keys]\nverifying_key = \"abc\"\n").unwrap();
        let result = read_key_from_path(&path);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Missing keys.signing_key"),
        );
    }

    /// A site directory of `n` tar entries: the root folder, `index.html`, and
    /// `n - 2` more empty pages.
    fn site_with_entries(n: usize) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("index.html"), b"<p>hi</p>").unwrap();
        for i in 0..n - 2 {
            fs::write(dir.path().join(format!("p{i}.html")), b"").unwrap();
        }
        dir
    }

    /// Through `compress_directory`, the path `publish` and `update` take, so
    /// the test fails if the check is not called there.
    #[test]
    fn publish_refuses_one_entry_over_the_node_limit() {
        let dir = site_with_entries(MAX_WEBSITE_ENTRIES);
        compress_directory(dir.path()).expect("a site at the limit must be accepted");

        let dir = site_with_entries(MAX_WEBSITE_ENTRIES + 1);
        let err = compress_directory(dir.path())
            .expect_err("over the limit must be refused")
            .to_string();
        assert!(
            err.contains(&format!(
                "has {} files and folders",
                MAX_WEBSITE_ENTRIES + 1
            )) && err.contains(&format!("more than {MAX_WEBSITE_ENTRIES}")),
            "{err}"
        );
    }

    #[test]
    fn publish_refuses_paths_nested_deeper_than_the_node_limit() {
        let deep = |depth: usize| {
            let dir = tempfile::tempdir().unwrap();
            fs::write(dir.path().join("index.html"), b"").unwrap();
            let mut leaf = dir.path().to_path_buf();
            for _ in 0..depth - 1 {
                leaf.push("d");
            }
            fs::create_dir_all(&leaf).unwrap();
            fs::write(leaf.join("f.html"), b"").unwrap();
            dir
        };
        // `./d/.../f.html` with `depth` normal components.
        compress_directory(deep(MAX_WEBSITE_PATH_DEPTH).path())
            .expect("a path at the depth limit must be accepted");
        let err = compress_directory(deep(MAX_WEBSITE_PATH_DEPTH + 1).path())
            .expect_err("a path past the depth limit must be refused")
            .to_string();
        assert!(err.contains("levels deep"), "{err}");
    }

    /// A file with holes is stored whole (nodes refuse sparse entries), and a
    /// file over the node's limit is refused from its size before it is read.
    #[test]
    fn publish_stores_sparse_files_whole_and_refuses_oversized_ones_unread() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("index.html"), b"").unwrap();
        let holey = File::create(dir.path().join("holey.bin")).unwrap();
        holey.set_len(1024 * 1024).unwrap();
        drop(holey);
        let packed = compress_directory(dir.path()).expect("a small sparse file publishes");
        let mut tar = Vec::new();
        xz2::read::XzDecoder::new(packed.as_slice())
            .read_to_end(&mut tar)
            .unwrap();
        let stats = archive_stats(&tar).unwrap();
        assert!(stats.unsupported.is_none(), "{stats:?}");
        assert_eq!(stats.total, 1024 * 1024);

        // Logical size over the limit: refused before the archive is built
        // (the file is sparse, so building it would mean reading 128 MiB+).
        let huge = File::options()
            .write(true)
            .open(dir.path().join("holey.bin"))
            .unwrap();
        huge.set_len(MAX_WEBSITE_FILE_BYTES + 1).unwrap();
        drop(huge);
        // Unreadable, so only the metadata pre-scan can name it: the archive
        // builder would fail without saying which file.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(
                dir.path().join("holey.bin"),
                fs::Permissions::from_mode(0o000),
            )
            .unwrap();
        }
        let err = compress_directory(dir.path())
            .expect_err("a file over the node's limit must be refused")
            .to_string();
        assert!(err.contains("holey.bin"), "{err}");
    }

    #[test]
    fn archive_stats_reports_entry_types_nodes_refuse() {
        let mut tar = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_size(0);
        tar.append_link(&mut header, "link", "/etc/passwd").unwrap();
        let stats = archive_stats(&tar.into_inner().unwrap()).unwrap();
        let (path, ty) = stats.unsupported.expect("a symlink must be reported");
        assert_eq!((path, ty), (PathBuf::from("link"), tar::EntryType::Symlink));
    }

    #[test]
    fn archive_stats_sums_sizes_and_finds_the_largest_file() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("a")).unwrap();
        fs::write(dir.path().join("index.html"), vec![0u8; 10]).unwrap();
        fs::write(dir.path().join("a/big.bin"), vec![0u8; 300]).unwrap();
        fs::write(dir.path().join("a/mid.bin"), vec![0u8; 20]).unwrap();
        let mut tar = tar::Builder::new(Vec::new());
        tar.append_dir_all(".", dir.path()).unwrap();
        let stats = archive_stats(&tar.into_inner().unwrap()).unwrap();

        // Root, `a`, and three files.
        assert_eq!(stats.entries, 5);
        assert_eq!(stats.total, 330);
        let (size, path) = stats.largest.unwrap();
        assert_eq!((size, path), (300, PathBuf::from("a/big.bin")));
        assert_eq!(stats.deepest.unwrap().0, 2);
        assert!(stats.unsupported.is_none());
    }

    #[test]
    fn unpack_limit_check_refuses_oversized_file_total_and_unsupported_entries() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("big.bin"), vec![0u8; 64]).unwrap();
        let stats = |total, largest, unsupported| ArchiveStats {
            entries: 3,
            longest_path: None,
            total,
            largest: Some((largest, PathBuf::from("media/big.webm"))),
            deepest: Some((2, PathBuf::from("media/big.webm"))),
            unsupported,
            invalid_path: None,
            duplicate_or_conflicting: None,
        };

        check_unpack_limits(
            &stats(MAX_WEBSITE_UNPACKED_BYTES, MAX_WEBSITE_FILE_BYTES, None),
            dir.path(),
            true,
        )
        .expect("at the byte limits must be accepted");

        let err = check_unpack_limits(
            &stats(MAX_WEBSITE_FILE_BYTES + 1, MAX_WEBSITE_FILE_BYTES + 1, None),
            dir.path(),
            true,
        )
        .expect_err("a file over the node's limit must be refused")
        .to_string();
        assert!(
            err.contains("media/big.webm") && err.contains("containing a file larger"),
            "{err}"
        );

        let err = check_unpack_limits(
            &stats(MAX_WEBSITE_UNPACKED_BYTES + 1, MAX_WEBSITE_FILE_BYTES, None),
            dir.path(),
            true,
        )
        .expect_err("a site over the node's total limit must be refused")
        .to_string();
        assert!(
            err.contains("unpacked") && err.contains("Largest files (before compression):"),
            "directory error should list largest files: {err}"
        );

        let archive_err = check_unpack_limits(
            &stats(MAX_WEBSITE_UNPACKED_BYTES + 1, MAX_WEBSITE_FILE_BYTES, None),
            dir.path(),
            false,
        )
        .expect_err("an archive over the node's total limit must be refused")
        .to_string();
        assert!(
            archive_err.contains("unpacked")
                && !archive_err.contains("Largest files (before compression):"),
            "archive error should not walk a directory: {archive_err}"
        );

        let mut too_many = stats(1, 1, None);
        too_many.entries = MAX_WEBSITE_ENTRIES + 1;
        let dir_entries_err = check_unpack_limits(&too_many, dir.path(), true)
            .expect_err("directory over entry limit must be refused")
            .to_string();
        assert!(
            dir_entries_err.contains("counting "),
            "directory entry-count error should mention counting the root dir: {dir_entries_err}"
        );
        let archive_entries_err = check_unpack_limits(&too_many, dir.path(), false)
            .expect_err("archive over entry limit must be refused")
            .to_string();
        assert!(
            !archive_entries_err.contains("counting "),
            "archive entry-count error should not mention counting a root dir: {archive_entries_err}"
        );

        let err = check_unpack_limits(
            &stats(
                1,
                1,
                Some((PathBuf::from("hole.bin"), tar::EntryType::GNUSparse)),
            ),
            dir.path(),
            true,
        )
        .expect_err("an entry type nodes refuse must be refused")
        .to_string();
        assert!(
            err.contains("hole.bin") && err.contains("regular files"),
            "{err}"
        );
    }

    #[test]
    fn large_site_warning_names_the_largest_files_above_the_threshold() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("assets")).unwrap();
        fs::write(dir.path().join("index.html"), vec![0u8; 100]).unwrap();
        fs::write(
            dir.path().join("assets/video.webm"),
            vec![0u8; 3 * 1024 * 1024],
        )
        .unwrap();
        fs::write(
            dir.path().join("assets/song.mp3"),
            vec![0u8; 2 * 1024 * 1024],
        )
        .unwrap();
        fs::write(dir.path().join("assets/pic.jpg"), vec![0u8; 1024 * 1024]).unwrap();

        // At the threshold: no warning, so ordinary sites publish quietly.
        assert!(large_site_warning(LARGE_SITE_WARNING_BYTES, dir.path()).is_none());

        // Over it: a warning naming the largest files, largest first, and
        // not the small ones beyond LARGE_SITE_FILES_SHOWN.
        let warning = large_site_warning(LARGE_SITE_WARNING_BYTES + 1, dir.path())
            .expect("a site over the threshold must be warned about");
        let video = warning.find("video.webm").expect(&warning);
        let song = warning.find("song.mp3").expect(&warning);
        let pic = warning.find("pic.jpg").expect(&warning);
        assert!(video < song && song < pic, "{warning}");
        assert!(!warning.contains("index.html"), "{warning}");
        assert!(warning.contains("10.0 MiB"), "{warning}");

        // The hard ceiling's error names them too: that is where the author
        // most needs to know what to trim.
        let err = ensure_state_within_limit(MAX_CONTRACT_STATE_SIZE + 1, dir.path())
            .unwrap_err()
            .to_string();
        assert!(err.contains("video.webm"), "{err}");

        // A directory that cannot be read still warns, just without a list:
        // the nudge must never fail a publish.
        let missing = dir.path().join("does-not-exist");
        let warning = large_site_warning(LARGE_SITE_WARNING_BYTES + 1, &missing)
            .expect("the warning does not depend on reading the files");
        assert!(!warning.contains("Largest files"), "{warning}");
    }

    #[test]
    fn test_ensure_state_within_limit() {
        // A path that does not exist: the error now lists the largest files
        // under it, and a fixed shared path such as /tmp/my-site could be
        // another process's real directory.
        let tmp = tempfile::tempdir().unwrap();
        let dir_buf = tmp.path().join("my-site");
        let dir = dir_buf.as_path();

        // Just over the limit: rejected, and the error names both the actual
        // size and the limit so the user can act on it.
        let over = ensure_state_within_limit(MAX_CONTRACT_STATE_SIZE + 1, dir);
        assert!(over.is_err(), "state over the limit must be rejected");
        let msg = over.unwrap_err().to_string();
        assert!(
            msg.contains("50 MiB"),
            "error should mention the 50 MiB limit: {msg}"
        );
        assert!(
            msg.contains("50.0 MiB"),
            "error should mention the actual size in MiB: {msg}"
        );
        assert!(
            msg.contains(&dir.display().to_string()),
            "error should name the directory to trim: {msg}"
        );

        // Exactly at the limit: accepted (the limit is inclusive, matching the
        // node's state store, which accepts state of exactly MAX_STATE_SIZE).
        assert!(
            ensure_state_within_limit(MAX_CONTRACT_STATE_SIZE, dir).is_ok(),
            "state at exactly the limit must be accepted"
        );

        // A small state: accepted.
        assert!(
            ensure_state_within_limit(1024, dir).is_ok(),
            "small state must be accepted"
        );
    }

    #[test]
    fn test_generate_version_is_seconds_since_epoch() {
        // Regression for #4064: generate_version() must use second granularity,
        // not minute granularity. Minute-granularity versions (unix_secs / 60)
        // tie whenever a publisher republishes within the same wall-clock minute,
        // and the website contract's strictly-increasing version check rejects
        // the tied broadcast on every subscribed peer, pinning them to the old
        // build. Second granularity gives each republish (>=1s apart) a strictly
        // higher version.
        let version = generate_version().unwrap();
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        // Version is seconds-since-epoch: within a few seconds of now, and well
        // above any plausible minute-granularity value (unix_secs / 60 ~= 2.96e7).
        assert!(
            version as u64 >= now_secs.saturating_sub(5) && (version as u64) <= now_secs + 5,
            "version {version} should be seconds-since-epoch (~{now_secs}), \
             not minutes-since-epoch"
        );
        assert!(
            version > 1_700_000_000,
            "version {version} should be seconds-since-epoch (> 1.7e9), \
             a minute-granularity value would be ~2.96e7"
        );
    }

    #[test]
    fn test_generate_version_exceeds_minute_granularity() {
        // Backward-compatibility guard for #4064: sites already published with a
        // minute-granularity version must still be superseded by the first
        // seconds-based republish. Seconds-since-epoch (~1.78e9) is strictly
        // greater than the minute-granularity version derived from the same
        // instant (~2.96e7), so monotonicity holds across the granularity change.
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let minute_version = (secs / 60) as u32;
        let seconds_version = generate_version().unwrap();
        assert!(
            seconds_version > minute_version,
            "seconds version {seconds_version} must exceed the minute-granularity \
             version {minute_version} for the same instant"
        );
    }

    #[test]
    fn test_read_signing_key_valid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("keys.toml");

        let signing_key = SigningKey::from_bytes(&[42u8; 32]);
        let verifying_key = signing_key.verifying_key();
        let config = format!(
            "[keys]\nsigning_key = \"{}\"\nverifying_key = \"{}\"\n",
            hex::encode(signing_key.to_bytes()),
            hex::encode(verifying_key.to_bytes()),
        );
        fs::write(&path, config).unwrap();

        let result = read_key_from_path(&path);
        assert!(result.is_ok());
        assert_eq!(result.unwrap().to_bytes(), signing_key.to_bytes());
    }
}
