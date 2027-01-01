use std::fs;
use std::io::Write;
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
use crate::web_container::{self, SiteKeys, WEB_CONTAINER_WASM, format};

mod forward;
mod key_file;

use key_file::KeyFile;

/// The contract of websites from before the shared web container
/// ([`crate::web_container`]), built from `crates/website-contract`.
///
/// Never replace it: its hash is part of the address of every such website.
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
    /// Create the keys, and so the address, of a new website.
    ///
    /// Keys are stored in ~/.config/freenet/website-keys/<name>.toml.
    Init {
        /// Name for this website (e.g., "my-blog", "docs"), or a path for the key
        /// file (e.g., "./keys.toml")
        name: String,
    },
    /// Publish a website to Freenet, or a new version of it
    #[command(visible_alias = "update")]
    Publish {
        /// Directory with the website's files, or a .tar.xz archive of them.
        /// There must be an index.html at its root.
        source: PathBuf,
        #[command(flatten)]
        site: SiteArgs,
        #[command(flatten)]
        timeout: TimeoutArg,
    },
    /// Print the contract key that is the website's address
    Address {
        #[command(flatten)]
        site: SiteArgs,
    },
    /// List all website keys and their addresses
    List,
    /// Give a website from an older fdev new keys that a quantum computer cannot
    /// forge, and with them a new address.
    ///
    /// This only adds the new keys to the key file. Then run `publish`, which from
    /// now on publishes at the new address, and `forward`.
    Migrate {
        /// Name of the key, or path of the key file
        #[arg(long, short)]
        key: String,
    },
    /// Replace a moved website's old address with pages that forward to the new one.
    ///
    /// Run it after `migrate` and `publish`. Each HTML page gets a forwarding page; one
    /// that the new website does not have forwards to its start page. Links to other
    /// files at the old address stop working.
    Forward {
        /// Name of the key, or path of the key file
        #[arg(long, short)]
        key: String,
        /// The contract WASM of the old address (default: that of older fdev versions)
        #[arg(long)]
        contract_wasm: Option<PathBuf>,
        /// Publish as the highest possible version, so that nodes that have the
        /// forwarding pages never replace them, even if the old key is forged one
        /// day. You can never change the old address again.
        #[arg(long = "final")]
        is_final: bool,
        #[command(flatten)]
        timeout: TimeoutArg,
    },
    /// Replace the keys that sign a website's releases. The address stays the same.
    ///
    /// The first keys, which the address is made from, are moved to a file of their
    /// own. Keep that file offline: it is needed only for the next key change, and
    /// whoever has it controls the website. The change takes effect with the next
    /// `publish`.
    ChangeKeys {
        /// Name of the key, or path of the key file
        #[arg(long, short)]
        key: String,
        /// Key file that still has the first keys, if they were moved away
        #[arg(long)]
        first_keys: Option<PathBuf>,
    },
}

#[derive(clap::Args, Clone)]
pub struct SiteArgs {
    /// Name of the key (from `fdev website init <name>`), or path of the key file
    #[arg(long, short)]
    key: String,
    /// Path to a custom contract WASM file (uses built-in contract by default)
    #[arg(long)]
    contract_wasm: Option<PathBuf>,
}

#[derive(clap::Args, Clone)]
pub struct TimeoutArg {
    /// Maximum seconds to wait for the node's response before giving up.
    /// Takes precedence over the `FDEV_RESPONSE_TIMEOUT` env var; when
    /// neither is set the default of 300s applies. See issue #4102.
    #[arg(long)]
    pub(crate) timeout: Option<u64>,
}

pub async fn run(command: WebsiteCommand, base_config: BaseConfig) -> anyhow::Result<()> {
    match command {
        WebsiteCommand::Init { name } => init(name),
        WebsiteCommand::Publish {
            source,
            site,
            timeout,
        } => publish(source, site, timeout, base_config).await,
        WebsiteCommand::Address { site } => {
            let site_contract =
                Address::of(&KeyFile::load(&site.key)?)?.contract(site.contract_wasm.as_deref())?;
            println!("{}", site_contract.key());
            Ok(())
        }
        WebsiteCommand::List => list(),
        WebsiteCommand::Migrate { key } => migrate(key),
        WebsiteCommand::Forward {
            key,
            contract_wasm,
            is_final,
            timeout,
        } => forward(key, contract_wasm, is_final, timeout, base_config).await,
        WebsiteCommand::ChangeKeys { key, first_keys } => change_keys(key, first_keys),
    }
}

/// What a website's address is made from, with the keys to sign for it.
enum Address {
    /// The shared web container.
    Current(SiteKeys),
    /// The contract of older fdev versions.
    Old(SigningKey),
}

impl Address {
    /// The address that `publish` uses: the new one if the file has both.
    fn of(file: &KeyFile) -> anyhow::Result<Self> {
        if let Some(keys) = file.site_keys()? {
            return Ok(Self::Current(keys));
        }
        let old = file
            .old_key()?
            .with_context(|| format!("There are no website keys in {}", file.path.display()))?;
        Ok(Self::Old(old))
    }

    fn contract(&self, custom_wasm: Option<&Path>) -> anyhow::Result<ContractContainer> {
        let wasm = |built_in: &[u8]| match custom_wasm {
            Some(path) => fs::read(path)
                .with_context(|| format!("Failed to open contract WASM: {}", path.display())),
            None => Ok(built_in.to_vec()),
        };
        Ok(match self {
            Self::Current(keys) => {
                web_container::contract(wasm(WEB_CONTAINER_WASM)?, &keys.site_id()?)
            }
            Self::Old(key) => old_contract(wasm(WEBSITE_CONTRACT_WASM)?, &key.verifying_key()),
        })
    }
}

/// The website's files as a `.tar.xz` that nodes will unpack.
fn load_archive(source: &Path) -> anyhow::Result<Vec<u8>> {
    if source.is_dir() {
        return compress_directory(source);
    }
    let archive =
        fs::read(source).with_context(|| format!("Failed to read {}", source.display()))?;
    if !crate::commands::validate_webapp_archive(&archive, source)? {
        anyhow::bail!(
            "{} does not contain index.html. A website must have an index.html at its root.",
            source.display()
        );
    }
    Ok(archive)
}

fn compress(tar: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut encoder = XzEncoder::new(Vec::new(), 6);
    encoder.write_all(tar)?;
    Ok(encoder.finish()?)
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

    let xz_buf = compress(&tar_buf)?;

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

fn since_epoch() -> anyhow::Result<std::time::Duration> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("System clock is before Unix epoch")
}

/// The version of a release: milliseconds since the epoch, so that the later of
/// two releases wins even when they are made in the same second.
fn generate_version() -> anyhow::Result<u64> {
    Ok(since_epoch()?.as_millis() as u64)
}

/// The version of a release at an address from before the shared web container.
///
/// Seconds, not minutes (#4064): that contract refuses a version that is not
/// strictly higher, so of two releases in one minute the second was lost. A u32
/// holds seconds since the epoch until 2106.
fn generate_old_version() -> anyhow::Result<u32> {
    Ok(since_epoch()?.as_secs() as u32)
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

fn old_contract(wasm: Vec<u8>, verifying_key: &VerifyingKey) -> ContractContainer {
    let params = Parameters::from(verifying_key.to_bytes().to_vec());
    let wrapped = WrappedContract::new(Arc::new(ContractCode::from(wasm)), params);
    ContractContainer::from(ContractWasmAPIVersion::V1(wrapped))
}

fn old_state(archive: Vec<u8>, version: u32, key: &SigningKey) -> anyhow::Result<Vec<u8>> {
    let metadata = sign_webapp(&archive, version, key);
    let mut metadata_bytes = Vec::new();
    into_writer(&metadata, &mut metadata_bytes)
        .map_err(|e| anyhow::anyhow!("Failed to serialize metadata: {}", e))?;
    Ok(WebApp::from_compressed(metadata_bytes, archive)?.pack()?)
}

fn url(key: &ContractKey) -> String {
    format!("http://127.0.0.1:7509/v1/contract/web/{key}/")
}

fn init(name: String) -> anyhow::Result<()> {
    let keys = SiteKeys::generate()?;
    let key = Address::Current(keys.clone()).contract(None)?.key();
    let file = KeyFile::create(&name, &keys)?;

    println!(
        "Keys '{name}' generated and saved to: {}",
        file.path.display()
    );
    println!();
    println!("Your website contract key: {key}");
    println!("Website URL: {}", url(&key));
    println!();
    println!("To publish:  fdev website publish ./my-site/ --key {name}");
    println!("To update:   fdev website update ./my-site/ --key {name}");
    println!();
    println!(
        "IMPORTANT: Back up your key file! Losing it means you can never update your website."
    );
    Ok(())
}

fn list() -> anyhow::Result<()> {
    let names = KeyFile::names()?;
    if names.is_empty() {
        println!("No website keys found. Run `fdev website init <name>` to create one.");
    }
    let line = |name: &str| -> anyhow::Result<String> {
        let file = KeyFile::read(key_file::keys_dir()?.join(format!("{name}.toml")))?;
        let address = Address::of(&file)?;
        let key = address.contract(None)?.key();
        Ok(match (&address, file.old_key()?) {
            (Address::Current(_), Some(old)) => {
                let old = Address::Old(old).contract(None)?.key();
                format!("{name}  {key}  (old address: {old})")
            }
            (Address::Current(_), None) => format!("{name}  {key}"),
            (Address::Old(_), _) => {
                format!("{name}  {key}  (older format, see `fdev website migrate --help`)")
            }
        })
    };
    for name in names {
        println!(
            "{}",
            line(&name).unwrap_or_else(|_| format!("{name}  (invalid key file)"))
        );
    }
    Ok(())
}

async fn publish(
    source: PathBuf,
    site: SiteArgs,
    timeout: TimeoutArg,
    base_config: BaseConfig,
) -> anyhow::Result<()> {
    let address = Address::of(&KeyFile::load(&site.key)?)?;
    let contract = address.contract(site.contract_wasm.as_deref())?;
    let archive = load_archive(&source)?;
    let (version, state) = match &address {
        Address::Current(keys) => {
            let version = generate_version()?;
            (version, keys.sign(version, &archive)?)
        }
        Address::Old(key) => {
            eprintln!(
                "Note: this website is signed only with Ed25519, which a quantum computer could \
                 forge one day. To move it to a safer address, see `fdev website migrate --help`."
            );
            let version = generate_old_version()?;
            (version.into(), old_state(archive, version, key)?)
        }
    };

    // Pre-flight size check: reject an oversized site here with a clear,
    // actionable error rather than letting the node reject it with an opaque
    // message (its state-size limit for ~50-64 MiB, or a cryptic chunk-count
    // stream-reassembly error for >64 MiB serialized) (#4653).
    ensure_state_within_limit(state.len(), &source)?;
    if let Some(warning) = large_site_warning(state.len(), &source) {
        eprintln!("{warning}");
    }

    println!(
        "Publishing website as contract {} (version {version})",
        contract.key()
    );
    let mut client = Client::connect(timeout, base_config).await?;
    let result = client.publish(&address, contract, state).await;
    client.close().await;
    result
}

fn migrate(name: String) -> anyhow::Result<()> {
    let mut file = KeyFile::load(&name)?;
    if file.site_keys()?.is_some() {
        anyhow::bail!("'{name}' already has the new keys. `fdev website list` shows its address.");
    }
    // Fails if there is no old key: then this is not a website's key file.
    let _old = Address::of(&file)?;
    let keys = SiteKeys::generate()?;
    file.save_site_keys(&keys)?;
    let key = Address::Current(keys).contract(None)?.key();

    println!("New keys added to {}", file.path.display());
    println!();
    println!("Your new website contract key: {key}");
    println!("New website URL: {}", url(&key));
    println!();
    println!("Next:");
    println!("  1. Back up the key file again. A backup from before has only the old key.");
    println!("  2. If your site is built with its address in it, build it with the new one.");
    println!("  3. fdev website publish ./my-site/ --key {name}");
    println!("  4. fdev website forward --key {name}");
    Ok(())
}

async fn forward(
    name: String,
    old_wasm: Option<PathBuf>,
    is_final: bool,
    timeout: TimeoutArg,
    base_config: BaseConfig,
) -> anyhow::Result<()> {
    let file = KeyFile::load(&name)?;
    let (Some(old_key), Some(keys)) = (file.old_key()?, file.site_keys()?) else {
        anyhow::bail!(
            "'{name}' has only one address. Only a website that was moved with \
             `fdev website migrate` can forward."
        );
    };
    let site = keys.site_id()?;
    let new_key = Address::Current(keys).contract(None)?.key();
    let version = if is_final {
        u32::MAX
    } else {
        generate_old_version()?
    };

    let mut client = Client::connect(timeout, base_config).await?;
    let result = async {
        // Never send visitors to an address that does not serve the website.
        let new_state = client.get(&new_key).await.with_context(|| {
            format!("The website is not at its new address, {new_key}. Publish it there first")
        })?;
        let new_site = format::Site::parse(&new_state)?;
        new_site.verify(&site)?;
        let old = Address::Old(old_key.clone());
        let contract = old.contract(old_wasm.as_deref())?;
        // With a wrong contract WASM this would publish at an address nobody visits.
        let old_site = client.get(&contract.key()).await.with_context(|| {
            format!(
                "No website was found at the old address, {}. If another tool than fdev \
                 published it, pass its contract with --contract-wasm",
                contract.key()
            )
        })?;
        let old_site = WebApp::try_from(old_site.as_slice())?.web;
        let (archive, pages) = forward::forwarding_site(&old_site, new_site.archive, new_key.id())?;
        let state = old_state(archive, version, &old_key)?;
        println!(
            "Publishing {pages} forwarding page(s) as contract {} (version {version})",
            contract.key()
        );
        client.publish(&old, contract, state).await
    }
    .await;
    client.close().await;
    result
}

fn change_keys(name: String, first_keys: Option<PathBuf>) -> anyhow::Result<()> {
    let mut file = KeyFile::load(&name)?;
    let keys = file.site_keys()?.with_context(|| {
        format!("'{name}' is in an older format. Run `fdev website migrate --key {name}` first.")
    })?;
    let first_path = if keys.has_first_seed() {
        file.copy_first_keys()?
    } else {
        first_keys.unwrap_or_else(|| file.first_keys_path())
    };
    let first = KeyFile::read(first_path.clone())
        .and_then(|f| f.site_keys()?.context("no website keys in it"))
        .with_context(|| {
            format!(
                "Changing keys needs the first keys, and {} could not be used. \
                 Pass the file that has them with --first-keys",
                first_path.display()
            )
        })?;
    let changed = keys.change(&first, since_epoch()?.as_secs() as u32)?;
    file.save_site_keys(&changed)?;

    println!("New signing keys saved to: {}", file.path.display());
    println!("The first keys are in:     {}", first_path.display());
    println!();
    println!("Next:");
    println!("  1. Publish the website again. Until then the replaced keys still work.");
    println!("  2. Move the file with the first keys offline, and keep a copy. It is needed");
    println!("     only to change keys again, and whoever has it controls the website.");
    println!("  3. Back up the key file.");
    Ok(())
}

/// A connection to the node with one time limit for each answer.
struct Client {
    api: freenet_stdlib::client_api::WebApi,
    timeout: std::time::Duration,
}

impl Client {
    async fn connect(timeout: TimeoutArg, config: BaseConfig) -> anyhow::Result<Self> {
        Ok(Self {
            api: start_api_client(config).await?,
            timeout: resolve_response_timeout(timeout.timeout),
        })
    }

    async fn close(mut self) {
        close_api_client(&mut self.api).await;
    }

    async fn request(
        &mut self,
        request: ContractRequest<'static>,
        key: &ContractKey,
    ) -> anyhow::Result<HostResponse> {
        execute_command(request.into(), &mut self.api).await?;
        match tokio::time::timeout(self.timeout, self.api.recv()).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(e)) => Err(anyhow::anyhow!("Failed to receive response: {e}")),
            Err(_) => Err(ResponseTimeout {
                target: format!("website contract {key}"),
                timeout: self.timeout,
            }
            .into()),
        }
    }

    async fn get(&mut self, key: &ContractKey) -> anyhow::Result<Vec<u8>> {
        let request = ContractRequest::Get {
            key: *key.id(),
            return_contract_code: false,
            subscribe: false,
            blocking_subscribe: false,
        };
        match self.request(request, key).await? {
            HostResponse::ContractResponse(ContractResponse::GetResponse { state, .. }) => {
                Ok(state.as_ref().to_vec())
            }
            HostResponse::ContractResponse(ContractResponse::NotFound { .. }) => {
                anyhow::bail!("contract not found")
            }
            other => anyhow::bail!("Unexpected response: {other}"),
        }
    }

    async fn publish(
        &mut self,
        address: &Address,
        contract: ContractContainer,
        state: Vec<u8>,
    ) -> anyhow::Result<()> {
        let key = contract.key();
        let published = match address {
            Address::Current(_) => {
                let site = format::Site::parse(&state)?;
                Some((site.rank(), site.metadata))
            }
            Address::Old(_) => None,
        };
        let request = ContractRequest::Put {
            contract,
            state: state.into(),
            related_contracts: Default::default(),
            subscribe: false,
            blocking_subscribe: false,
        };
        // The node handles PUT vs UPDATE based on whether the contract already exists.
        let done = match self.request(request, &key).await? {
            HostResponse::ContractResponse(ContractResponse::PutResponse { .. }) => "published",
            HostResponse::ContractResponse(ContractResponse::UpdateResponse { .. }) => "updated",
            other => anyhow::bail!("Unexpected response: {other}"),
        };
        // The shared web container keeps the newer release and reports no error, so
        // ask which one the node has now.
        if let Some((rank, metadata)) = published {
            match self.get(&key).await {
                Ok(held) => ensure_published(&rank, &metadata, &held)?,
                Err(e) => eprintln!("Warning: could not check that the release arrived: {e:#}"),
            }
        }
        println!("Website {done} successfully!");
        println!("URL: {}", url(&key));
        Ok(())
    }
}

/// Fails if the node holds a release that beats the one just published.
fn ensure_published(
    rank: &format::Rank,
    published: &format::Metadata,
    held: &[u8],
) -> anyhow::Result<()> {
    let held = format::Site::parse(held)?;
    if held.rank() <= *rank {
        return Ok(());
    }
    let held = held.metadata;
    let (number, version) = (published.key_change_number(), published.version);
    if held.key_change_number() > number {
        anyhow::bail!(
            "Not published: this website's keys were changed after this key file was made. \
             Use the newest key file. If it is lost or stolen, make new keys with \
             `fdev website change-keys` and the first keys."
        );
    }
    anyhow::bail!(
        "Not published: the network already has a newer release (version {}, this one is \
         {version}). Another release was just made, or a clock is wrong.",
        held.version
    );
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::io::Read;

    use super::*;

    fn read_key_from_path(path: &Path) -> anyhow::Result<Address> {
        Address::of(&KeyFile::read(path.to_path_buf())?)
    }

    #[test]
    fn test_read_signing_key_missing_section() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-keys.toml");

        // Missing [keys] section entirely
        fs::write(&path, "[other]\nfoo = \"bar\"\n").unwrap();
        let result = read_key_from_path(&path).map(|_| ());
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("There are no website keys"),
            "should report missing key, not panic"
        );
    }

    #[test]
    fn test_read_signing_key_missing_key_field() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-keys.toml");

        // Has [keys] but no signing_key
        fs::write(&path, "[keys]\nverifying_key = \"abc\"\n").unwrap();
        let result = read_key_from_path(&path).map(|_| ());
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
    fn test_generate_old_version_is_seconds_since_epoch() {
        // Regression for #4064: generate_old_version() must use second granularity,
        // not minute granularity. Minute-granularity versions (unix_secs / 60)
        // tie whenever a publisher republishes within the same wall-clock minute,
        // and the website contract's strictly-increasing version check rejects
        // the tied broadcast on every subscribed peer, pinning them to the old
        // build. Second granularity gives each republish (>=1s apart) a strictly
        // higher version.
        let version = generate_old_version().unwrap();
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
    fn test_generate_old_version_exceeds_minute_granularity() {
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
        let seconds_version = generate_old_version().unwrap();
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

        assert_eq!(old_key_from_path(&path), signing_key.to_bytes());

        // What the tools of River, and of Mail and Raven, write.
        let base58 = bs58::encode(signing_key.to_bytes()).into_string();
        for prefix in ["river:v1:sk:", ""] {
            let config = format!("[keys]\nsigning_key = \"{prefix}{base58}\"\n");
            fs::write(&path, config).unwrap();
            assert_eq!(old_key_from_path(&path), signing_key.to_bytes());
        }
    }

    fn old_key_from_path(path: &Path) -> [u8; 32] {
        match read_key_from_path(path).unwrap() {
            Address::Old(key) => key.to_bytes(),
            Address::Current(_) => panic!("no new keys in this file"),
        }
    }

    /// `fdev website migrate` and `change-keys` on a key file: the old key stays,
    /// the address moves once and never again, and no secret is lost.
    #[test]
    fn migrating_and_changing_keys_keep_every_secret_and_the_address() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("site.toml");
        let name = path.to_str().unwrap().to_string();
        fs::write(
            &path,
            format!("[keys]\nsigning_key = \"{}\"\n", hex::encode([42u8; 32])),
        )
        .unwrap();
        change_keys(name.clone(), None).expect_err("not migrated yet");

        migrate(name.clone()).unwrap();
        migrate(name.clone()).expect_err("already migrated");
        let load = |path: &Path| KeyFile::read(path.to_path_buf()).unwrap();
        let site = |path: &Path| load(path).site_keys().unwrap().unwrap();
        let address = site(&path).site_id().unwrap();

        let first_path = dir.path().join("site.first-keys.toml");
        // Numbered with the time, so that starting again from the first keys gets a
        // higher number than every change before.
        let mut last = since_epoch().unwrap().as_secs() as u32 - 1;
        for _ in 0..2 {
            change_keys(name.clone(), None).unwrap();
            assert!(site(&first_path).has_first_seed());
            assert!(!site(&path).has_first_seed());
            assert_eq!(site(&path).site_id().unwrap(), address);
            let state = site(&path).sign(1, b"site").unwrap();
            let metadata = format::Site::parse(&state).unwrap().metadata;
            assert!(metadata.key_change_number() > last);
            last = metadata.key_change_number();
        }
        let old = load(&path).old_key().unwrap().unwrap();
        assert_eq!(old.to_bytes(), [42u8; 32]);
        #[cfg(unix)]
        for path in [&path, &first_path] {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }

        // Another website's first keys are never overwritten.
        let other = dir.path().join("other.toml");
        init(other.to_str().unwrap().to_string()).unwrap();
        let other_first = dir.path().join("other.first-keys.toml");
        fs::copy(&first_path, &other_first).unwrap();
        change_keys(other.to_str().unwrap().to_string(), None).expect_err("in the way");
        assert!(site(&other).has_first_seed());
        assert_eq!(
            fs::read(&other_first).unwrap(),
            fs::read(&first_path).unwrap()
        );

        // The first keys kept elsewhere, as advised.
        let offline = dir.path().join("offline.toml");
        fs::rename(&first_path, &offline).unwrap();
        change_keys(name.clone(), None).expect_err("the first keys are away");
        change_keys(name, Some(offline)).unwrap();
    }

    #[test]
    fn a_release_that_lost_is_reported() {
        let first = SiteKeys::generate().unwrap();
        let release = |keys: &SiteKeys, version| keys.sign(version, b"site").unwrap();
        let check = |mine: &[u8], held: &[u8]| {
            let mine = format::Site::parse(mine).unwrap();
            ensure_published(&mine.rank(), &mine.metadata, held).map_err(|e| e.to_string())
        };
        let mine = release(&first, 5);
        check(&mine, &mine).unwrap();
        // The node may not have applied it yet; that is not a loss.
        check(&mine, &release(&first, 4)).unwrap();
        let e = check(&mine, &release(&first, 6)).unwrap_err();
        assert!(e.contains("newer release (version 6"), "{e}");
        let e = check(&mine, &release(&first.change(&first, 0).unwrap(), 1)).unwrap_err();
        assert!(e.contains("Use the newest key file"), "{e}");
    }
}
