//! Helper functions and types for dealing with HTTP client API compatible contracts.
use std::{
    collections::HashSet,
    io::{Cursor, Read},
    path::{Path, PathBuf},
};
use tracing::{debug, instrument};

use byteorder::{BigEndian, ReadBytesExt, WriteBytesExt};
use tar::{Archive, Builder};
use xz2::read::{XzDecoder, XzEncoder};

#[derive(Debug, thiserror::Error)]
pub enum WebContractError {
    #[error("unpacking error: {0}")]
    UnpackingError(anyhow::Error),
    #[error("{0}")]
    StoringError(std::io::Error),
    #[error("file not found: {0}")]
    FileNotFound(String),
    /// The archive is well-formed but this node will not unpack it: it breaks
    /// one of the per-entry unpack checks (file size, total size, entry count,
    /// entry type, path). The message is shown to whoever asked for the site,
    /// since it is the only way a site's author learns why the page does not
    /// load. The decompressed-stream cap, state-framing checks, duplicate or
    /// conflicting entries, and mid-file stream truncation/corruption report
    /// `UnpackingError`, which is shown generically and negatively cached by
    /// state hash. `StoringError` is reserved for genuine local filesystem/OS
    /// errors while writing the unpacked tree.
    ///
    /// Up to [`SHOWN_PATH_MAX_CHARS`] characters of the archive author's own
    /// text (an entry path) therefore appear on a page at the node's origin:
    /// quoted, escaped, HTML-escaped by the response layer, and framed as a
    /// path in the site. Accepted, because the author needs the name to fix
    /// the site and can show any text they like in the site itself.
    ///
    /// It is composed here from the limits and the archive's own headers, never
    /// from a filesystem error, so it carries no detail of the node's disk. The
    /// one archive-controlled part, an entry path, goes through
    /// [`shown_path`], which bounds its length: the message is returned on
    /// every request and kept in the node's negative cache, and a tar long-name
    /// record can make a path megabytes long.
    #[error("{0}")]
    Refused(String),
}

/// Most characters of an archive entry path quoted in a [`WebContractError::Refused`]
/// message, counted after escaping.
const SHOWN_PATH_MAX_CHARS: usize = 120;

/// An archive entry path quoted for a refusal message: each character escaped
/// with `char::escape_debug` (control, bidi and combining characters become
/// `\u{..}`, quotes are backslashed; slightly stricter than `str`'s `Debug`,
/// which leaves `'` and non-initial combining marks alone), cut at a whole
/// escape once [`SHOWN_PATH_MAX_CHARS`] escaped characters are reached, then
/// quoted, with `...` after the closing quote when cut.
///
/// The cap counts the ESCAPED output: one bidi override expands to eight
/// characters, so capping the raw path would let a hostile name push the
/// message past `unpack_failed_message`'s backstop, which would then cut the
/// hint and split an escape. A huge path is never formatted whole.
fn shown_path(path: &Path) -> String {
    let lossy = path.to_string_lossy();
    let mut out = String::from("\"");
    let mut shown = 0;
    let mut cut = false;
    for c in lossy.chars() {
        let escaped = c.escape_debug();
        let len = escaped.len();
        if shown + len > SHOWN_PATH_MAX_CHARS {
            cut = true;
            break;
        }
        out.extend(escaped);
        shown += len;
    }
    out.push('"');
    if cut {
        out.push_str("...");
    }
    out
}

/// `bytes` in MiB with one decimal, for messages a person reads.
fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

/// `size` and `limit` for a "size is over limit" message. In MiB unless the
/// two would round to the same figure (within about 50 KiB of each other),
/// where the message would read as a contradiction; then in bytes.
fn size_and_limit(size: u64, limit: u64) -> (String, String) {
    let (s, l) = (mib(size), mib(limit));
    if s == l {
        (format!("{size} bytes"), format!("{limit} byte"))
    } else {
        (s, l)
    }
}

/// Largest compressed web archive accepted from a contract's state.
const MAX_WEB_SIZE: u64 = 1024 * 1024 * 100;

/// Most bytes a web archive may unpack to, summed over all entries.
///
/// `MAX_WEB_SIZE` bounds only the compressed bytes, and xz compresses runs of
/// zeros by several orders of magnitude, so it says nothing about what lands on
/// disk. This bound stays below the node's webapp cache budget
/// (`WEBAPP_CACHE_MAX_BYTES`, 512 MiB; a const assert in `path_handlers` pins the
/// relation) so a single archive can never exceed the budget by itself.
///
/// Sizing: media-heavy sites exist and are legitimate. The site at contract
/// `Ch5S5guTNAontnYX2qTFLmHxAh2kLodU1xpoJjv4dx5J`, measured on 2026-11-19, is
/// 51.9 MB compressed (xz barely shrinks gif/webm/mp3), 53.0 MB (50.6 MiB)
/// unpacked in 8 files, largest 18.3 MB. The previous 48 MiB total refused it
/// (#6281 regression). 256 MiB is about 4.8x that site and about 5x the largest
/// compressed state a node stores (`MAX_STATE_SIZE`, 50 MiB), so a legitimate
/// site has headroom while a decompression bomb is still cut off at a fixed,
/// small multiple of what the network will carry.
pub const MAX_UNPACKED_TOTAL_BYTES: u64 = 256 * 1024 * 1024;

// Headroom over the measured site (53,046,895 bytes unpacked): at least 4x.
const _: () = assert!(MAX_UNPACKED_TOTAL_BYTES >= 4 * 53_046_895);

/// Largest single file in a web archive: about 7x the largest file measured
/// (18.3 MB, a 2026-11 mp3), and half the total bound.
pub const MAX_UNPACKED_FILE_BYTES: u64 = 128 * 1024 * 1024;

/// Most entries (files plus directories, the archive's root included) in a web
/// archive. Folders unpack creates for an entry's path count as entries too,
/// so this bounds everything unpack creates. (An archive listing a folder
/// after a file inside it has that folder counted twice; archives list
/// parents first, as `tar` and `fdev` write them.)
///
/// Sizing: bundled apps have tens to a few hundred entries, but static sites
/// with one file per page have thousands. The site at contract
/// `GEt5QiY4GqeZXQeFjsH18R9vSnoU5efpqwHBf3HT2jZ5`, measured on 2026-12-03, has
/// 4148 entries (4147 HTML pages plus the root), 23.6 MB unpacked, largest file
/// 84 KB; the previous 4096 refused it (#6551). 16384 is about 4x that site.
///
/// What it bounds: files created (inodes) and per-file work in one unpack, and
/// the per-entry share of [`MAX_DECOMPRESSED_STREAM_BYTES`]. The webapp cache
/// charges every cached entry [`TAR_ENTRY_OVERHEAD_BYTES`] on top of its bytes,
/// so a const assert in `path_handlers` keeps one maximal archive within the
/// cache budget counting entries as well as bytes.
pub const MAX_ARCHIVE_ENTRIES: usize = 16384;

// Headroom over the measured site (4148 entries): at least 3x.
const _: () = assert!(MAX_ARCHIVE_ENTRIES >= 3 * 4148);

/// Most components an entry's path may have (its file name included), so at
/// most this many minus one folders above it. Real sites nest a handful of
/// levels; this bounds the folders one entry can require and the per-entry
/// path walk.
pub const MAX_ARCHIVE_PATH_DEPTH: usize = 64;

/// Longest entry path, in bytes, a web archive may contain. Checked before
/// unpack copies or splits the path, so the per-entry path work stays small.
/// Matches the common `PATH_MAX`; real site paths are far shorter.
pub const MAX_ARCHIVE_PATH_BYTES: usize = 4096;

/// Classification of failures inside [`extract_entry_safely`] so deterministic
/// archive defects (`UnpackingError` / `Refused`) stay cleanly separated from
/// local OS/filesystem write errors (`StoringError`).
enum ExtractError {
    EntryBudgetSpent,
    Archive(anyhow::Error),
    Storage(std::io::Error),
}

impl From<std::io::Error> for ExtractError {
    fn from(err: std::io::Error) -> Self {
        Self::Storage(err)
    }
}

fn too_many_entries() -> WebContractError {
    WebContractError::Refused(format!(
        "the website has more than {MAX_ARCHIVE_ENTRIES} files and folders, over this \
         node's limit for one website."
    ))
}

/// Per-entry allowance for tar headers, extension records and padding when
/// bounding the raw decompressed stream. The webapp cache charges each cached
/// file and folder the same fixed amount.
pub(crate) const TAR_ENTRY_OVERHEAD_BYTES: u64 = 4096;

/// Most decompressed bytes read from the xz stream, headers and padding
/// included. Backstops the per-entry checks: whatever the tar headers claim,
/// the decoder is never asked for more than this. 256 MiB + 16384 x 4 KiB =
/// 320 MiB.
pub const MAX_DECOMPRESSED_STREAM_BYTES: u64 =
    MAX_UNPACKED_TOTAL_BYTES + MAX_ARCHIVE_ENTRIES as u64 * TAR_ENTRY_OVERHEAD_BYTES;

/// Upper bound on liblzma decoder memory (including the LZMA2 dictionary)
/// per web archive unpack. Standard `xz` presets 0..=9 use at most a 64 MiB
/// dictionary (~65 MiB total decoder memory); 96 MiB admits every standard
/// preset with headroom while rejecting streams that request gigabytes of
/// dictionary memory from a few dozen bytes of input.
pub const MAX_XZ_DECODER_MEM_BYTES: u64 = 96 * 1024 * 1024;

/// A reader that fails (rather than reporting a clean EOF) once more than
/// `remaining` bytes have been read.
struct LimitedReader<R> {
    inner: R,
    remaining: u64,
}

impl<R: Read> Read for LimitedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            // At the limit: any further byte is an error, a clean EOF is fine.
            let mut probe = [0u8; 1];
            return match self.inner.read(&mut probe)? {
                0 => Ok(0),
                _ => Err(std::io::Error::other(
                    "web archive exceeds the decompressed size limit",
                )),
            };
        }
        let max = self.remaining.min(buf.len() as u64) as usize;
        let n = self.inner.read(&mut buf[..max])?;
        self.remaining -= n as u64;
        Ok(n)
    }
}

#[non_exhaustive]
pub struct WebApp {
    pub metadata: Vec<u8>,
    pub web: Vec<u8>,
}

impl WebApp {
    #[instrument(level = "debug", skip(metadata, web))]
    pub fn from_data(
        metadata: Vec<u8>,
        web: Builder<Cursor<Vec<u8>>>,
    ) -> Result<Self, WebContractError> {
        debug!("Creating WebApp from metadata ({} bytes)", metadata.len());
        check_metadata_len(&metadata)?;
        let buf = web.into_inner().unwrap().into_inner();
        let mut encoder = XzEncoder::new(Cursor::new(buf), 6);
        let mut compressed = vec![];
        encoder.read_to_end(&mut compressed).unwrap();
        Ok(Self {
            metadata,
            web: compressed,
        })
    }

    pub fn from_compressed(
        metadata: Vec<u8>,
        compressed_web: Vec<u8>,
    ) -> Result<Self, WebContractError> {
        debug!(
            "Creating WebApp with metadata size {} bytes and pre-compressed web content {} bytes",
            metadata.len(),
            compressed_web.len()
        );
        check_metadata_len(&metadata)?;
        Ok(Self {
            metadata,
            web: compressed_web,
        })
    }

    pub fn pack(mut self) -> std::io::Result<Vec<u8>> {
        let mut output = Vec::with_capacity(
            self.metadata.len() + self.web.len() + (std::mem::size_of::<u64>() * 2),
        );
        output.write_u64::<BigEndian>(self.metadata.len() as u64)?;
        output.append(&mut self.metadata);
        output.write_u64::<BigEndian>(self.web.len() as u64)?;
        output.append(&mut self.web);
        Ok(output)
    }

    /// Unpacks the web archive into `dst`, confining every written file to that
    /// directory.
    ///
    /// Web contracts are authored by untrusted third parties, so the embedded
    /// tar archive is adversarial input. A malicious author can hand-craft tar
    /// bytes whose entry paths contain `..`, are absolute, or are symlinks /
    /// hardlinks pointing outside `dst`; left unchecked, those entries let the
    /// archive write arbitrary files on the node operator's filesystem (CWE-22
    /// path traversal / zip-slip). See freenet/freenet-core#3946.
    ///
    /// We therefore validate each entry ourselves and **reject** (rather than
    /// silently skip) anything that could escape the destination or exhaust the
    /// node's resources:
    ///
    /// - every entry type other than regular files and directories (links,
    ///   GNU sparse files, devices, FIFOs, ...),
    /// - absolute paths and any component equal to `..` (`ParentDir`),
    /// - more than [`MAX_ARCHIVE_ENTRIES`] entries, any file larger than
    ///   [`MAX_UNPACKED_FILE_BYTES`], or more than [`MAX_UNPACKED_TOTAL_BYTES`]
    ///   in total. The decoder itself is also capped, so the limits hold
    ///   whatever the tar headers claim.
    ///
    /// Overwrite is disabled so a republished contract cannot clobber files
    /// already present at the destination via a crafted duplicate entry.
    /// Untrusted archive permission bits are ignored: directories and regular
    /// files are created with safe default non-executable permissions so an
    /// archive cannot leave read-only/untraversable directories or executable
    /// static assets on disk. On any error, everything this call created under
    /// `dst` is removed again.
    #[instrument(level = "debug", skip(self, dst))]
    pub fn unpack(&mut self, dst: impl AsRef<Path>) -> Result<(), WebContractError> {
        let dst = dst.as_ref();
        debug!("Unpacking web content to {:?}", dst);

        let mut created: Vec<PathBuf> = Vec::new();
        let result = self.unpack_checked(dst, &mut created);
        if result.is_err() {
            for path in created.iter().rev() {
                let removed = match std::fs::symlink_metadata(path) {
                    Ok(meta) if meta.file_type().is_dir() => remove_dir_all_permissive(path),
                    Ok(_) => remove_file_permissive(path),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(e) => Err(e),
                };
                if let Err(e) = removed {
                    debug!("could not remove partial web archive output {path:?}: {e}");
                }
            }
        }
        result
    }

    fn unpack_checked(
        &mut self,
        dst: &Path,
        created: &mut Vec<PathBuf>,
    ) -> Result<(), WebContractError> {
        use std::path::Component;
        use tar::EntryType;

        let reject = WebContractError::Refused;

        let mut decoded_web = self.decode_web()?;

        let entries = decoded_web
            .entries()
            .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;

        let dst_existed_before = !matches!(
            std::fs::symlink_metadata(dst),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound
        );
        // Mirrors `created` for O(1) membership: a flat site of
        // `MAX_ARCHIVE_ENTRIES` files would otherwise scan the list once per
        // entry.
        let mut created_set: HashSet<PathBuf> = created.iter().cloned().collect();
        let mut seen_files: HashSet<PathBuf> = HashSet::new();
        let mut seen_dirs: HashSet<PathBuf> = HashSet::new();
        let mut canon_dst: Option<PathBuf> = None;
        let mut total: u64 = 0;
        let mut count: usize = 0;
        for entry in entries {
            let mut entry =
                entry.map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;

            count += 1;
            if count > MAX_ARCHIVE_ENTRIES {
                return Err(too_many_entries());
            }
            let path_len = entry.path_bytes().len();
            if path_len > MAX_ARCHIVE_PATH_BYTES {
                return Err(reject(format!(
                    "the website contains a path of {path_len} bytes, over this node's \
                     {MAX_ARCHIVE_PATH_BYTES} byte limit for one path."
                )));
            }

            // Allow-list: only regular files and directories. Links are the
            // zip-slip vector, and sparse files (typeflag `S`) materialise a
            // file far larger than their on-wire size.
            let entry_type = entry.header().entry_type();
            if !matches!(entry_type, EntryType::Regular | EntryType::Directory) {
                let path = entry.path().map(|p| p.to_path_buf()).unwrap_or_default();
                return Err(reject(format!(
                    "the website contains {} as a {entry_type:?} entry; a website may hold \
                     only regular files and folders.",
                    shown_path(&path),
                )));
            }

            let path = entry
                .path()
                .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?
                .into_owned();

            // Reject absolute/rooted paths and any `..` component before
            // touching the filesystem (checking `RootDir` as well as
            // `is_absolute()` so leading `/` or `\` is rejected on Windows too).
            if path.is_absolute()
                || path.components().any(|c| {
                    matches!(
                        c,
                        Component::ParentDir | Component::Prefix(_) | Component::RootDir
                    )
                })
            {
                return Err(reject(format!(
                    "the website contains the path {}, which points outside the website.",
                    shown_path(&path),
                )));
            }

            // `entry.size()` is the size of the data that will actually be read
            // for this entry (it honours PAX overrides), and the entry reader
            // yields no more than that, so this is what gets written.
            let size = entry.size();
            if size > MAX_UNPACKED_FILE_BYTES {
                let (size, limit) = size_and_limit(size, MAX_UNPACKED_FILE_BYTES);
                return Err(reject(format!(
                    "the website's file {} is {size}, over this node's {limit} limit for one \
                     file. A website is downloaded whole by every visitor, so large media \
                     is better hosted separately and linked to.",
                    shown_path(&path),
                )));
            }
            total = total.saturating_add(size);
            if total > MAX_UNPACKED_TOTAL_BYTES {
                // `total` is what was counted before stopping, so the site is
                // at least this big; the rest is never read.
                let (total, limit) = size_and_limit(total, MAX_UNPACKED_TOTAL_BYTES);
                return Err(reject(format!(
                    "the website unpacks to at least {total}, over this node's {limit} limit \
                     for one website. A website is downloaded whole by every visitor, so large \
                     media (video, audio, big images) is better hosted separately and linked to."
                )));
            }

            let normal_parts = collect_normal_components(&path)
                .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;
            if normal_parts.len() > MAX_ARCHIVE_PATH_DEPTH {
                return Err(reject(format!(
                    "the website contains {}, more than {MAX_ARCHIVE_PATH_DEPTH} levels deep, \
                     over this node's limit for one website.",
                    shown_path(&path),
                )));
            }
            if normal_parts.is_empty() {
                if entry_type == EntryType::Directory {
                    continue;
                }
                return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                    "regular file entry has empty normalized path"
                )));
            }

            let ends_with_slash = entry.path_bytes().ends_with(b"/");
            let is_legacy_bsd_dir = entry_type == EntryType::Regular
                && entry.header().as_ustar().is_none()
                && ends_with_slash;
            if entry_type == EntryType::Regular
                && ends_with_slash
                && (!is_legacy_bsd_dir || size != 0)
            {
                return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                    "regular file entry path must not end with '/'"
                )));
            }
            let is_dir = entry_type == EntryType::Directory || is_legacy_bsd_dir;

            // Detect archive-internal duplicate entries and file/directory path
            // collisions before touching the filesystem so they classify as
            // deterministic `UnpackingError` (negatively cached) rather than
            // local filesystem `StoringError`.
            let mut rel = PathBuf::new();
            for part in &normal_parts[..normal_parts.len() - 1] {
                rel.push(part);
                if seen_files.contains(&rel) {
                    return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                        "archive entry parent path collides with an earlier regular file"
                    )));
                }
                seen_dirs.insert(rel.clone());
            }
            rel.push(normal_parts[normal_parts.len() - 1]);
            if is_dir {
                if seen_files.contains(&rel) {
                    return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                        "archive directory entry collides with an earlier regular file"
                    )));
                }
                seen_dirs.insert(rel);
            } else {
                if seen_files.contains(&rel) || seen_dirs.contains(&rel) {
                    return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                        "duplicate or conflicting archive file entry"
                    )));
                }
                seen_files.insert(rel);
            }

            let resolved_dst = match &canon_dst {
                Some(p) => p.as_path(),
                None => {
                    if !dst_existed_before {
                        std::fs::create_dir_all(dst).map_err(WebContractError::StoringError)?;
                        created.push(dst.to_path_buf());
                        created_set.insert(dst.to_path_buf());
                    }
                    let c = dst.canonicalize().map_err(WebContractError::StoringError)?;
                    canon_dst.insert(c).as_path()
                }
            };

            // Remember the first new top-level path under `dst` so a failure
            // can remove what this call created without touching pre-existing
            // files or dangling symlinks in `dst`.
            if dst_existed_before {
                let first = resolved_dst.join(normal_parts[0]);
                let is_absent = matches!(
                    std::fs::symlink_metadata(&first),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound
                );
                if is_absent && created_set.insert(first.clone()) {
                    created.push(first);
                }
            }

            // Extract without applying untrusted tar header permission bits
            // (`tar::Entry::unpack_in` unconditionally chmods entries to
            // `mode & 0o777` even when `preserve_permissions` is false).
            // Folders created on the way to an entry count as entries too, so
            // the limit bounds everything written, not just what the archive
            // lists. `count` is at most `MAX_ARCHIVE_ENTRIES` here.
            let folder_budget = MAX_ARCHIVE_ENTRIES - count;
            match extract_entry_safely(
                &mut entry,
                is_dir,
                size,
                &normal_parts,
                resolved_dst,
                folder_budget,
            ) {
                Ok(folders_created) => count += folders_created,
                Err(ExtractError::EntryBudgetSpent) => return Err(too_many_entries()),
                Err(ExtractError::Archive(e)) => return Err(WebContractError::UnpackingError(e)),
                Err(ExtractError::Storage(e)) => return Err(WebContractError::StoringError(e)),
            }
        }

        Ok(())
    }

    #[instrument(level = "debug", skip(self))]
    pub fn get_file(&mut self, path: &str) -> Result<Vec<u8>, WebContractError> {
        debug!("Retrieving file from web content: {}", path);
        let mut decoded_web = self.decode_web()?;
        for e in decoded_web
            .entries()
            .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?
        {
            let e = e.map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;
            if e.path()
                .ok()
                .filter(|p| p.to_string_lossy() == path)
                .is_some()
            {
                if e.size() > MAX_UNPACKED_FILE_BYTES {
                    return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                        "web archive entry {path} is {} bytes, over the {MAX_UNPACKED_FILE_BYTES} byte limit",
                        e.size()
                    )));
                }
                let mut bytes = vec![];
                e.take(MAX_UNPACKED_FILE_BYTES)
                    .read_to_end(&mut bytes)
                    .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;
                return Ok(bytes);
            }
        }
        Err(WebContractError::FileNotFound(path.to_owned()))
    }

    fn decode_web(&self) -> Result<Archive<LimitedReader<XzDecoder<&[u8]>>>, WebContractError> {
        debug!("Decoding compressed web content ({} bytes)", self.web.len());
        let stream = xz2::stream::Stream::new_stream_decoder(MAX_XZ_DECODER_MEM_BYTES, 0)
            .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;
        Ok(Archive::new(LimitedReader {
            inner: XzDecoder::new_stream(self.web.as_slice(), stream),
            remaining: MAX_DECOMPRESSED_STREAM_BYTES,
        }))
    }
}

/// Collect normalized relative path components, failing closed on any root,
/// prefix, or parent-directory component.
fn collect_normal_components(path: &Path) -> std::io::Result<Vec<&std::ffi::OsStr>> {
    use std::path::Component;

    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(p) => parts.push(p),
            Component::CurDir => {}
            Component::Prefix(_) | Component::RootDir | Component::ParentDir => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "refusing non-relative path component in `{}`",
                        path.display()
                    ),
                ));
            }
        }
    }
    Ok(parts)
}

/// Extract a validated regular file or directory entry into `canon_dst` without
/// applying untrusted tar header permission bits.
///
/// Enforces canonical containment inside `canon_dst`, rejects symlinks along
/// any parent component, refuses to overwrite existing files (`create_new`),
/// checks exact written length against the header size, and creates
/// directories/files with safe default non-executable permissions.
fn extract_entry_safely<R: Read>(
    entry: &mut tar::Entry<'_, R>,
    is_dir: bool,
    size: u64,
    normal_parts: &[&std::ffi::OsStr],
    canon_dst: &Path,
    folder_budget: usize,
) -> Result<usize, ExtractError> {
    use std::io::{ErrorKind, Write};

    let Some((leaf, parents)) = normal_parts.split_last() else {
        return Ok(0);
    };
    let mut folders_created = 0usize;

    // Create/verify every intermediate parent directory starting from
    // `canon_dst` without traversing symlinks.
    let mut cur = canon_dst.to_path_buf();
    for part in parents {
        cur.push(part);
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(ExtractError::Storage(std::io::Error::new(
                        ErrorKind::InvalidInput,
                        format!("refusing to traverse symlink parent `{}`", cur.display()),
                    )));
                }
                if !meta.is_dir() {
                    return Err(ExtractError::Storage(std::io::Error::new(
                        ErrorKind::AlreadyExists,
                        format!("parent path `{}` is not a directory", cur.display()),
                    )));
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                if folders_created == folder_budget {
                    return Err(ExtractError::EntryBudgetSpent);
                }
                create_dir_safe(&cur)?;
                folders_created += 1;
            }
            Err(e) => return Err(ExtractError::Storage(e)),
        }
    }

    // Defense in depth: verify the resolved parent directory stays within `canon_dst`.
    let canon_parent = cur.canonicalize()?;
    if !canon_parent.starts_with(canon_dst) {
        return Err(ExtractError::Storage(std::io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "path `{}` escapes destination directory",
                canon_parent.display()
            ),
        )));
    }

    let file_dst = canon_parent.join(leaf);

    if is_dir {
        match create_dir_safe(&file_dst) {
            Ok(()) => Ok(folders_created),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                let meta = std::fs::symlink_metadata(&file_dst)?;
                if !meta.file_type().is_symlink() && meta.is_dir() {
                    Ok(folders_created)
                } else {
                    Err(ExtractError::Storage(e))
                }
            }
            Err(e) => Err(ExtractError::Storage(e)),
        }
    } else {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o644);
        }
        let mut file = opts.open(&file_dst)?;
        // Separate archive-stream read errors (corrupt/truncated xz/tar or
        // LimitedReader cap -> Archive/UnpackingError) from local disk write
        // errors (ENOSPC/EIO -> Storage/StoringError).
        let mut buf = [0u8; 16 * 1024];
        let mut written: u64 = 0;
        loop {
            let n = match entry.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(ExtractError::Archive(anyhow::anyhow!(e))),
            };
            file.write_all(&buf[..n]).map_err(ExtractError::Storage)?;
            written += n as u64;
        }
        if written != size {
            return Err(ExtractError::Archive(anyhow::anyhow!(
                "failed to write entire file: archive entry truncated ({written} of {size} bytes)"
            )));
        }
        Ok(folders_created)
    }
}

#[cfg(unix)]
fn create_dir_safe(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;

    let mut builder = std::fs::DirBuilder::new();
    builder.mode(0o755);
    builder.create(path)
}

#[cfg(not(unix))]
fn create_dir_safe(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir(path)
}

pub(crate) fn remove_file_permissive(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        #[cfg(not(unix))]
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
            if let Ok(meta) = std::fs::symlink_metadata(path) {
                if !meta.file_type().is_symlink() {
                    let mut perms = meta.permissions();
                    // Gated to non-Unix (Windows): clears FILE_ATTRIBUTE_READONLY
                    // so remove_file can delete read-only files.
                    #[allow(clippy::permissions_set_readonly_false)]
                    perms.set_readonly(false);
                    if let Err(perm_err) = std::fs::set_permissions(path, perms) {
                        debug!("could not clear readonly flag on {path:?}: {perm_err}");
                    }
                }
            }
            match std::fs::remove_file(path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e),
    }
}

/// Remove a directory tree, restoring owner permissions on non-symlink entries
/// if an initial `remove_dir_all` fails with `PermissionDenied`.
///
/// Symlinks are never followed or chmodded, so a symlink inside the directory
/// cannot cause permission changes on external targets.
pub(crate) fn remove_dir_all_permissive(path: &Path) -> std::io::Result<()> {
    use std::io::ErrorKind;

    match std::fs::remove_dir_all(path) {
        Ok(()) => return Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) if e.kind() == ErrorKind::PermissionDenied => {}
        Err(e) => return Err(e),
    }

    let mut stack = vec![path.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(meta) = std::fs::symlink_metadata(&cur) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            make_entry_writable(&cur, &meta, true);
            if let Ok(entries) = std::fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    if let Ok(ft) = entry.file_type() {
                        if !ft.is_symlink() {
                            stack.push(entry.path());
                        }
                    }
                }
            }
        } else {
            make_entry_writable(&cur, &meta, false);
        }
    }

    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn make_entry_writable(path: &Path, meta: &std::fs::Metadata, is_dir: bool) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if is_dir {
            let mode = meta.permissions().mode();
            if mode & 0o700 != 0o700 {
                // Restrict to owner-only rwx during teardown rather than
                // widening any legacy group/world/special bits.
                if let Err(e) =
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
                {
                    debug!("could not restore owner permissions on {path:?}: {e}");
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = is_dir;
        let mut perms = meta.permissions();
        if perms.readonly() {
            // Gated to non-Unix (Windows): clears FILE_ATTRIBUTE_READONLY so
            // remove_dir_all can delete read-only directories and files.
            #[allow(clippy::permissions_set_readonly_false)]
            perms.set_readonly(false);
            if let Err(e) = std::fs::set_permissions(path, perms) {
                debug!("could not clear readonly flag on {path:?}: {e}");
            }
        }
    }
}

/// Async wrapper around [`remove_dir_all_permissive`] running on a blocking thread.
pub(crate) async fn remove_dir_all_permissive_async(path: PathBuf) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || remove_dir_all_permissive(&path))
        .await
        .map_err(std::io::Error::other)?
}

/// Maximum size of the metadata section of a packed web container state.
///
/// The metadata carries the container's signature material. Post-quantum
/// signatures are far larger than the classical ones this limit was first
/// sized for: ML-DSA-65 is 3,309 B, ML-DSA-87 is 4,627 B and SLH-DSA-128s is
/// 7,856 B, and a hybrid set carries several of them. 64 KiB leaves room for
/// those plus version and key fields. A bound is kept because the check limits
/// allocation from untrusted state. See freenet/freenet-core#6563 (part of
/// #6561).
const MAX_METADATA_SIZE: u64 = 64 * 1024;

/// Refuse to build a container whose metadata the unpacking side would reject,
/// so a publisher learns at pack time rather than after publishing.
fn check_metadata_len(metadata: &[u8]) -> Result<(), WebContractError> {
    if metadata.len() as u64 > MAX_METADATA_SIZE {
        return Err(WebContractError::UnpackingError(anyhow::anyhow!(
            "Exceeded metadata size limit of {MAX_METADATA_SIZE} bytes: {} bytes",
            metadata.len()
        )));
    }
    Ok(())
}

impl<'a> TryFrom<&'a [u8]> for WebApp {
    type Error = WebContractError;

    fn try_from(state: &'a [u8]) -> Result<Self, Self::Error> {
        debug!(
            "Attempting to create WebApp from {} bytes of state",
            state.len()
        );
        // Decompose the state and extract the compressed web interface
        let total_len = state.len() as u64;
        let mut state = Cursor::new(state);

        let metadata_size = state
            .read_u64::<BigEndian>()
            .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;
        if metadata_size > MAX_METADATA_SIZE {
            return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                "Exceeded metadata size limit of {MAX_METADATA_SIZE} bytes: {metadata_size} bytes"
            )));
        }
        let remaining = total_len.saturating_sub(state.position());
        if metadata_size > remaining {
            return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                "Truncated metadata: header claims {metadata_size} bytes, only {remaining} remain"
            )));
        }
        let mut metadata = vec![0; metadata_size as usize];
        state
            .read_exact(&mut metadata)
            .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;

        let web_size = state
            .read_u64::<BigEndian>()
            .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;
        if web_size > MAX_WEB_SIZE {
            return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                "Exceeded packed web size of 100MB: {} bytes",
                web_size
            )));
        }
        let remaining = total_len.saturating_sub(state.position());
        if web_size > remaining {
            return Err(WebContractError::UnpackingError(anyhow::anyhow!(
                "Truncated web archive: header claims {web_size} bytes, only {remaining} remain"
            )));
        }
        let mut web = vec![0; web_size as usize];
        state
            .read_exact(&mut web)
            .map_err(|e| WebContractError::UnpackingError(anyhow::anyhow!(e)))?;

        Ok(Self { metadata, web })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tar::{Builder, EntryType, Header};

    /// Append a regular-file entry whose in-header path is written from raw
    /// bytes, deliberately bypassing `tar::Builder`'s append-time path
    /// validation.
    ///
    /// `tar::Builder::append_data` rejects paths containing `..` or absolute
    /// paths, so a benign packer can never *produce* a malicious archive
    /// through the high-level API. A real attacker, however, writes the tar
    /// bytes directly with any tool, so the header name field can contain
    /// arbitrary bytes. Writing the name field directly here reproduces that
    /// adversarial archive faithfully.
    fn append_raw_path_file(
        builder: &mut Builder<Cursor<Vec<u8>>>,
        raw_path: &str,
        payload: &[u8],
    ) {
        let mut header = Header::new_gnu();
        header.set_entry_type(EntryType::Regular);
        header.set_size(payload.len() as u64);
        // Write the path straight into the old-header name field, skipping the
        // `set_path` validation that would otherwise reject `..`/absolute.
        let name_bytes = raw_path.as_bytes();
        let name_field = &mut header.as_old_mut().name;
        name_field.fill(0);
        name_field[..name_bytes.len()].copy_from_slice(name_bytes);
        // Checksum must be recomputed after mutating the header in place.
        header.set_cksum();
        builder.append(&header, payload).unwrap();
    }

    /// Append a symlink entry whose target points wherever the caller wants
    /// (including outside the destination).
    fn append_symlink(builder: &mut Builder<Cursor<Vec<u8>>>, link_name: &str, target: &str) {
        let mut header = Header::new_gnu();
        header.set_entry_type(EntryType::Symlink);
        header.set_size(0);
        builder.append_link(&mut header, link_name, target).unwrap();
    }

    fn finish(builder: Builder<Cursor<Vec<u8>>>) -> WebApp {
        WebApp::from_data(b"meta".to_vec(), builder).unwrap()
    }

    #[test]
    fn unpack_rejects_parent_dir_traversal() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_raw_path_file(&mut builder, "../escape.txt", b"pwned");
        let mut web = finish(builder);

        let result = web.unpack(dst.path());

        // The escaping entry must be rejected with an error, not silently
        // skipped: a partial unpack that swallows traversal entries hides
        // the attack from the operator.
        assert!(
            result.is_err(),
            "unpack must reject an archive entry containing `..`"
        );
        // And nothing may be written outside the destination directory.
        let escaped = dst.path().parent().unwrap().join("escape.txt");
        assert!(
            !escaped.exists(),
            "path-traversal entry escaped the destination: {escaped:?}"
        );
    }

    #[test]
    fn unpack_rejects_absolute_path() {
        let dst = tempfile::tempdir().unwrap();
        // An absolute target the attacker hopes to overwrite.
        let abs_target = dst.path().parent().unwrap().join("abs_escape.txt");
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_raw_path_file(&mut builder, abs_target.to_str().unwrap(), b"pwned");
        let mut web = finish(builder);

        let result = web.unpack(dst.path());

        assert!(
            result.is_err(),
            "unpack must reject an archive entry with an absolute path"
        );
        assert!(
            !abs_target.exists(),
            "absolute-path entry escaped the destination: {abs_target:?}"
        );
    }

    #[test]
    fn unpack_rejects_escaping_symlink() {
        let dst = tempfile::tempdir().unwrap();
        // Symlink whose target points outside the destination. A follow-up
        // entry writing "through" this link is the classic zip-slip escalation;
        // rejecting the symlink itself closes the door before that can happen.
        let outside = dst.path().parent().unwrap().join("symlink_target");
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_symlink(&mut builder, "link", outside.to_str().unwrap());
        let mut web = finish(builder);

        let result = web.unpack(dst.path());

        assert!(
            result.is_err(),
            "unpack must reject symlink entries to prevent symlink-escape writes"
        );
        assert!(
            !dst.path().join("link").exists(),
            "symlink entry was created despite pointing outside the destination"
        );
    }

    #[test]
    fn unpack_accepts_legitimate_nested_entries() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(b"<html></html>".len() as u64);
        h.set_cksum();
        builder
            .append_data(&mut h, "index.html", b"<html></html>" as &[u8])
            .unwrap();
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(b"console.log(1)".len() as u64);
        h.set_cksum();
        builder
            .append_data(&mut h, "assets/app.js", b"console.log(1)" as &[u8])
            .unwrap();
        let mut web = finish(builder);

        web.unpack(dst.path())
            .expect("a well-formed web archive must still unpack");

        assert_eq!(
            std::fs::read(dst.path().join("index.html")).unwrap(),
            b"<html></html>"
        );
        assert_eq!(
            std::fs::read(dst.path().join("assets/app.js")).unwrap(),
            b"console.log(1)"
        );
    }

    // ---- resource-exhaustion limits ----------------------------------------

    /// A regular file of `len` zero bytes. xz shrinks this to a few KB, which is
    /// what makes the size limits (rather than `MAX_WEB_SIZE`) the only defence.
    fn append_zero_file(builder: &mut Builder<Cursor<Vec<u8>>>, name: &str, len: u64) {
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(len);
        h.set_cksum();
        builder
            .append_data(&mut h, name, std::io::repeat(0).take(len))
            .unwrap();
    }

    /// A GNU sparse entry: 512 bytes on the wire, `real_size` bytes on disk.
    fn append_sparse(builder: &mut Builder<Cursor<Vec<u8>>>, name: &str, real_size: u64) {
        let mut header = Header::new_gnu();
        header.set_entry_type(EntryType::GNUSparse);
        header.set_size(0);
        header.set_path(name).unwrap();
        let encoded = format!("{real_size:012o}");
        header
            .as_gnu_mut()
            .unwrap()
            .realsize
            .copy_from_slice(encoded.as_bytes());
        header.set_cksum();
        builder.append(&header, std::io::empty()).unwrap();
    }

    fn append_special(builder: &mut Builder<Cursor<Vec<u8>>>, name: &str, ty: EntryType) {
        let mut h = Header::new_gnu();
        h.set_entry_type(ty);
        h.set_size(0);
        h.set_path(name).unwrap();
        h.set_cksum();
        builder.append(&h, std::io::empty()).unwrap();
    }

    fn dir_is_empty(p: &Path) -> bool {
        std::fs::read_dir(p).unwrap().next().is_none()
    }

    #[test]
    fn unpack_rejects_gnu_sparse_entry() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_sparse(&mut builder, "huge.bin", 1 << 34);
        let mut web = finish(builder);

        assert!(
            web.unpack(dst.path()).is_err(),
            "sparse entry must be rejected"
        );
        assert!(
            !dst.path().join("huge.bin").exists(),
            "sparse entry was materialised"
        );
    }

    #[test]
    fn unpack_rejects_special_entry_types() {
        for ty in [
            EntryType::Fifo,
            EntryType::Char,
            EntryType::Block,
            EntryType::Continuous,
        ] {
            let dst = tempfile::tempdir().unwrap();
            let mut builder = Builder::new(Cursor::new(Vec::new()));
            append_special(&mut builder, "special", ty);
            let mut web = finish(builder);
            assert!(
                web.unpack(dst.path()).is_err(),
                "{ty:?} entry must be rejected"
            );
            assert!(dir_is_empty(dst.path()), "{ty:?} entry left output behind");
        }
    }

    #[test]
    fn unpack_rejects_file_over_per_file_limit() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_zero_file(&mut builder, "big.bin", MAX_UNPACKED_FILE_BYTES + 1);
        let mut web = finish(builder);
        assert!(
            (web.web.len() as u64) < 1024 * 1024,
            "fixture must be small compressed"
        );

        assert!(web.unpack(dst.path()).is_err());
        assert!(
            dir_is_empty(dst.path()),
            "oversized file left output behind"
        );
    }

    #[test]
    fn unpack_rejects_total_over_limit_with_each_file_under_per_file_limit() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let each = MAX_UNPACKED_TOTAL_BYTES / 3 + 1024;
        assert!(each <= MAX_UNPACKED_FILE_BYTES);
        append_zero_file(&mut builder, "a.bin", each);
        append_zero_file(&mut builder, "b.bin", each);
        append_zero_file(&mut builder, "c.bin", each);
        let mut web = finish(builder);

        assert!(web.unpack(dst.path()).is_err());
        assert!(
            dir_is_empty(dst.path()),
            "partial output was not cleaned up"
        );
    }

    /// A flat site of one file per page, the shape refused in #6551 (4148
    /// entries against the old 4096), unpacks at exactly the limit, into a
    /// directory that already exists as production's cache directory does.
    #[test]
    fn unpack_accepts_a_flat_site_at_the_entry_limit() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        for i in 0..MAX_ARCHIVE_ENTRIES {
            append_zero_file(&mut builder, &format!("{i:016x}.html"), 16);
        }
        let mut web = finish(builder);

        web.unpack(dst.path())
            .expect("a site at the entry limit must unpack");
        assert_eq!(
            std::fs::read_dir(dst.path()).unwrap().count(),
            MAX_ARCHIVE_ENTRIES
        );
    }

    /// An entry whose path is `e{i}/d/.../d/f.html`, `MAX_ARCHIVE_PATH_DEPTH`
    /// components deep, with no folder entries: unpack must create every
    /// folder on the way, `MAX_ARCHIVE_PATH_DEPTH - 1` of them.
    fn deep_path(i: usize) -> String {
        let mut path = format!("e{i}/");
        for _ in 0..MAX_ARCHIVE_PATH_DEPTH - 2 {
            path.push_str("d/");
        }
        path.push_str("f.html");
        path
    }

    /// Folders created for entries' paths count toward the entry limit, so
    /// the limit bounds everything unpack creates, not just what the archive
    /// lists.
    #[test]
    fn unpack_counts_created_folders_toward_the_entry_limit() {
        // Each deep entry is one file plus `MAX_ARCHIVE_PATH_DEPTH - 1` folders.
        let per_entry = MAX_ARCHIVE_PATH_DEPTH;
        const _: () = assert!(MAX_ARCHIVE_ENTRIES % MAX_ARCHIVE_PATH_DEPTH == 0);
        let fits = MAX_ARCHIVE_ENTRIES / per_entry;

        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        for i in 0..fits {
            append_zero_file(&mut builder, &deep_path(i), 1);
        }
        let mut web = finish(builder);
        web.unpack(dst.path())
            .expect("files plus created folders exactly at the limit must unpack");

        // One more entry, of any kind, is one over.
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        for i in 0..fits {
            append_zero_file(&mut builder, &deep_path(i), 1);
        }
        append_zero_file(&mut builder, "one-more.html", 1);
        let msg = refusal(builder);
        assert!(msg.contains("files and folders"), "{msg}");

        let dst = tempfile::tempdir().unwrap();
        // Over the limit partway through an entry's folder chain: one flat file
        // uses a slot, so the last deep entry has one folder too few left. It
        // is refused (as a refusal, not a storage error) and nothing is kept.
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        for i in 0..fits - 1 {
            append_zero_file(&mut builder, &deep_path(i), 1);
        }
        append_zero_file(&mut builder, "flat.html", 1);
        append_zero_file(&mut builder, &deep_path(fits - 1), 1);
        let mut web = finish(builder);
        let err = web.unpack(dst.path()).expect_err("must be refused");
        assert!(matches!(err, WebContractError::Refused(_)), "{err:?}");
        assert!(
            dir_is_empty(dst.path()),
            "partial output was not cleaned up"
        );
    }

    #[test]
    fn unpack_refuses_paths_nested_past_the_depth_limit() {
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_zero_file(&mut builder, &deep_path(0), 1);
        let dst = tempfile::tempdir().unwrap();
        finish(builder)
            .unpack(dst.path())
            .expect("a path at the depth limit must unpack");

        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_zero_file(&mut builder, &format!("extra/{}", deep_path(0)), 1);
        let msg = refusal(builder);
        assert!(
            msg.contains(&format!("more than {MAX_ARCHIVE_PATH_DEPTH} levels deep")),
            "{msg}"
        );
    }

    #[test]
    fn unpack_refuses_paths_longer_than_the_byte_limit() {
        let name = |len: usize| "p".repeat(len - 5) + ".html";
        // At the limit the path is accepted and the entry reaches the next
        // check (here the entry-type one); a single component this long would
        // be refused by the filesystem, so no file is written.
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(
            &mut builder,
            &name(MAX_ARCHIVE_PATH_BYTES),
            0,
            EntryType::Symlink,
        );
        let msg = refusal(builder);
        assert!(msg.contains("only regular files and folders"), "{msg}");

        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(
            &mut builder,
            &name(MAX_ARCHIVE_PATH_BYTES + 1),
            1,
            EntryType::Regular,
        );
        let msg = refusal(builder);
        assert!(
            msg.contains(&format!("{} bytes", MAX_ARCHIVE_PATH_BYTES + 1))
                && msg.contains(&format!("{MAX_ARCHIVE_PATH_BYTES} byte limit")),
            "{msg}"
        );
    }

    /// Folders shared between entries are created, and counted, once; a
    /// folder entry whose parent is not listed counts that parent too.
    #[test]
    fn unpack_counts_shared_and_listed_folders_once() {
        // `MAX - 3` files in `a/` (+1 for `a`), then `b/c/` (+1 for the entry,
        // +1 for `b`): exactly the limit.
        let build = |files: usize| {
            let mut builder = Builder::new(Cursor::new(Vec::new()));
            for i in 0..files {
                append_zero_file(&mut builder, &format!("a/{i:x}.html"), 1);
            }
            append_dir(&mut builder, "b/c/");
            builder
        };
        let dst = tempfile::tempdir().unwrap();
        finish(build(MAX_ARCHIVE_ENTRIES - 3))
            .unpack(dst.path())
            .expect("exactly at the limit must unpack");
        assert!(dst.path().join("b/c").is_dir());

        let msg = refusal(build(MAX_ARCHIVE_ENTRIES - 2));
        assert!(msg.contains("files and folders"), "{msg}");
    }

    #[test]
    fn unpack_rejects_too_many_entries() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        for i in 0..=MAX_ARCHIVE_ENTRIES {
            append_zero_file(&mut builder, &format!("f{i}"), 0);
        }
        let mut web = finish(builder);

        assert!(web.unpack(dst.path()).is_err());
        assert!(
            dir_is_empty(dst.path()),
            "partial output was not cleaned up"
        );
    }

    #[test]
    fn unpack_failure_removes_earlier_entries_but_keeps_preexisting_files() {
        let dst = tempfile::tempdir().unwrap();
        std::fs::write(dst.path().join("keep.txt"), b"keep").unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_zero_file(&mut builder, "ok/index.html", 10);
        append_zero_file(&mut builder, "top.js", 10);
        append_sparse(&mut builder, "huge.bin", 1 << 34);
        let mut web = finish(builder);

        assert!(web.unpack(dst.path()).is_err());
        assert!(!dst.path().join("ok").exists());
        assert!(!dst.path().join("top.js").exists());
        assert_eq!(std::fs::read(dst.path().join("keep.txt")).unwrap(), b"keep");
    }

    #[test]
    fn unpack_accepts_a_realistic_large_app() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        // Shaped like the largest app measured: ~23 MB, 14.5 MB of it one wasm.
        append_zero_file(&mut builder, "assets/app_bg.wasm", 15 * 1024 * 1024);
        append_zero_file(&mut builder, "assets/app.js", 8 * 1024 * 1024);
        append_zero_file(&mut builder, "index.html", 1024);
        let mut web = finish(builder);

        web.unpack(dst.path()).expect("a realistic app must unpack");
        assert_eq!(
            std::fs::metadata(dst.path().join("assets/app_bg.wasm"))
                .unwrap()
                .len(),
            15 * 1024 * 1024
        );
    }

    /// Regression for the 0.2.161 refusal of a published media-heavy site
    /// (contract Ch5S5guTNAontnYX2qTFLmHxAh2kLodU1xpoJjv4dx5J): 8 files totalling
    /// 53,046,895 bytes, largest 18,302,078. The 48 MiB total limit rejected it.
    #[test]
    fn unpack_accepts_the_measured_media_heavy_site() {
        const MEASURED_TOTAL: u64 = 53_046_895;
        const OLD_TOTAL_LIMIT: u64 = 48 * 1024 * 1024;
        const { assert!(MEASURED_TOTAL > OLD_TOTAL_LIMIT) };

        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let sizes = [
            18_302_078u64,
            16_033_794,
            10_664_880,
            5_000_000,
            2_000_000,
            1_000_000,
            45_000,
            1_143,
        ];
        assert_eq!(sizes.iter().sum::<u64>(), MEASURED_TOTAL);
        for (i, size) in sizes.iter().enumerate() {
            append_zero_file(&mut builder, &format!("assets/f{i}.bin"), *size);
        }
        let mut web = finish(builder);

        web.unpack(dst.path())
            .expect("the measured site must unpack");
        assert_eq!(
            std::fs::metadata(dst.path().join("assets/f0.bin"))
                .unwrap()
                .len(),
            18_302_078
        );
    }

    #[test]
    fn get_file_rejects_entry_over_per_file_limit() {
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_zero_file(&mut builder, "big.bin", MAX_UNPACKED_FILE_BYTES + 1);
        let mut web = finish(builder);
        assert!(web.get_file("big.bin").is_err());
    }

    /// Extension records are not counted as file bytes, so only the cap on the
    /// decompressed stream bounds an archive that pads itself with them.
    #[test]
    fn unpack_rejects_archive_padded_with_extension_records() {
        let dst = tempfile::tempdir().unwrap();
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let padding = "x".repeat(100_000);
        // 100 KB per record, below tar's own extension-size limit, well under
        // the entry-count limit, and over the stream cap in total.
        let records = (MAX_DECOMPRESSED_STREAM_BYTES / 100_000 + 20) as usize;
        for i in 0..records {
            builder
                .append_pax_extensions([("comment", padding.as_bytes())])
                .unwrap();
            append_zero_file(&mut builder, &format!("f{i}"), 0);
        }
        let mut web = finish(builder);

        // The stream cap trips inside the decoder, as an I/O error: it stays
        // a generic `UnpackingError`, and its decoder text must not reach the
        // 400 body the way a `Refused` reason does.
        let result = web.unpack(dst.path());
        assert!(
            matches!(result, Err(WebContractError::UnpackingError(_))),
            "{result:?}"
        );
        assert!(dir_is_empty(dst.path()));
    }

    #[test]
    fn limited_reader_errors_instead_of_truncating() {
        let mut r = LimitedReader {
            inner: std::io::repeat(7),
            remaining: 100,
        };
        let mut buf = vec![0u8; 4096];
        let mut total = 0usize;
        let err = loop {
            match r.read(&mut buf) {
                Ok(0) => panic!("limit must surface as an error, not EOF"),
                Ok(n) => total += n,
                Err(e) => break e,
            }
        };
        assert_eq!(total, 100);
        assert!(err.to_string().contains("limit"));
    }

    /// Unpack `builder`'s archive and return the [`WebContractError::Refused`]
    /// message, failing the test on success or on any other error variant.
    fn refusal(builder: Builder<Cursor<Vec<u8>>>) -> String {
        match finish(builder).unpack(tempfile::tempdir().unwrap().path()) {
            Err(WebContractError::Refused(msg)) => msg,
            other => panic!("expected a Refused error, got {other:?}"),
        }
    }

    /// An entry header claiming `size` bytes, with no data behind it. Every
    /// per-entry check runs on the header before any data is read, so this is
    /// refused exactly as a real file would be, from a few hundred bytes of
    /// fixture whatever the limits are. Long names get a GNU long-name record.
    fn append_header_only(
        builder: &mut Builder<Cursor<Vec<u8>>>,
        name: &str,
        size: u64,
        ty: EntryType,
    ) {
        let mut h = Header::new_gnu();
        h.set_entry_type(ty);
        h.set_size(size);
        h.set_mode(0o644);
        builder.append_data(&mut h, name, std::io::empty()).unwrap();
    }

    /// A directory entry, with no entries listed for its parents.
    fn append_dir(builder: &mut Builder<Cursor<Vec<u8>>>, name: &str) {
        append_header_only(builder, name, 0, EntryType::Directory);
    }

    /// Every unpack-limit refusal is a [`WebContractError::Refused`], the
    /// variant whose text reaches the person who requested the site, and says
    /// what was wrong.
    #[test]
    fn every_unpack_refusal_is_a_refused_error_that_says_why() {
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(
            &mut builder,
            "big.bin",
            MAX_UNPACKED_FILE_BYTES + 1,
            EntryType::Regular,
        );
        let msg = refusal(builder);
        // A short path is quoted whole: no cut marker after the quote.
        assert!(msg.contains("file \"big.bin\" is "), "{msg}");
        assert!(!msg.contains("..."), "{msg}");
        assert!(msg.contains("limit for one file"), "{msg}");

        // A quote in the name is escaped, so it cannot end the quoting early.
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(
            &mut builder,
            "a\"b.bin",
            MAX_UNPACKED_FILE_BYTES + 1,
            EntryType::Regular,
        );
        let msg = refusal(builder);
        assert!(msg.contains(r#"file "a\"b.bin" is "#), "{msg}");

        let mut builder = Builder::new(Cursor::new(Vec::new()));
        for i in 0..=MAX_ARCHIVE_ENTRIES {
            append_zero_file(&mut builder, &format!("f{i}"), 0);
        }
        let msg = refusal(builder);
        assert!(msg.contains(&MAX_ARCHIVE_ENTRIES.to_string()), "{msg}");

        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_symlink(&mut builder, "link", "/etc/passwd");
        let msg = refusal(builder);
        assert!(msg.contains("\"link\"") && msg.contains("Symlink"), "{msg}");
        assert!(msg.contains("only regular files and folders"), "{msg}");

        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_raw_path_file(&mut builder, "../escape.txt", b"x");
        let msg = refusal(builder);
        assert!(msg.contains("\"../escape.txt\""), "{msg}");
        assert!(msg.contains("points outside the website"), "{msg}");
    }

    /// A GNU long-name record carrying `raw` verbatim, which applies to the
    /// next entry. `Builder` refuses to write a `..` path itself, and a raw
    /// header name holds only 100 bytes, so a long traversal path needs this.
    fn append_gnu_long_name(builder: &mut Builder<Cursor<Vec<u8>>>, raw: &[u8]) {
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::GNULongName);
        h.as_gnu_mut().unwrap().name[..13].copy_from_slice(b"././@LongLink");
        h.set_size(raw.len() as u64 + 1);
        h.set_cksum();
        let mut data = raw.to_vec();
        data.push(0);
        builder.append(&h, data.as_slice()).unwrap();
    }

    /// The traversal arm also quotes the path, and a long-name record makes
    /// it as long as the path limit allows; it must be cut like the others.
    #[test]
    fn a_long_traversal_path_is_quoted_bounded() {
        let raw = format!("../{}", "a".repeat(MAX_ARCHIVE_PATH_BYTES - 3));
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_gnu_long_name(&mut builder, raw.as_bytes());
        append_header_only(&mut builder, "x", 0, EntryType::Regular);
        let msg = refusal(builder);
        assert!(msg.contains("points outside the website"), "{msg}");
        assert!(msg.contains("\"../aaa"), "{msg}");
        assert!(msg.len() < 1024, "message is {} bytes", msg.len());
    }

    /// Escaping expands a bidi override to eight characters (`\u{202e}`). The
    /// cut counts the escaped output, so a name made of them stays inside the
    /// budget, is cut at a whole escape, and keeps its closing quote and the
    /// rest of the sentence.
    #[test]
    fn an_escape_heavy_path_is_cut_after_escaping() {
        // Three UTF-8 bytes each: as many as fit the path limit.
        let rlo = "\u{202e}".repeat(MAX_ARCHIVE_PATH_BYTES / 3);
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(&mut builder, &rlo, 0, EntryType::Symlink);
        let msg = refusal(builder);
        assert!(
            !msg.contains('\u{202e}'),
            "raw bidi override survived: {msg}"
        );
        let quoted = msg
            .split_once('"')
            .and_then(|(_, rest)| rest.split_once('"'))
            .map(|(inside, _)| inside)
            .expect("the path is quoted");
        assert!(quoted.chars().count() <= SHOWN_PATH_MAX_CHARS, "{quoted}");
        assert_eq!(
            quoted.matches("\\u{202e}").count() * 8,
            quoted.len(),
            "{quoted}"
        );
        assert!(msg.ends_with("only regular files and folders."), "{msg}");
    }

    /// The total-size refusal. Entries before the one that crosses the total
    /// are unpacked, so they need real data; the crossing entry is refused on
    /// its header and needs none. So: real files (each within the per-file
    /// limit) adding up to `total - file + 1` bytes, then a header-only entry
    /// of exactly `file` bytes, the least real data that can cross the total.
    /// The archive streams straight into the xz encoder, so the uncompressed
    /// tar is never held in memory.
    #[test]
    fn the_total_size_refusal_says_how_much_was_counted() {
        const _: () = assert!(MAX_UNPACKED_FILE_BYTES < MAX_UNPACKED_TOTAL_BYTES);
        let mut builder = Builder::new(xz2::write::XzEncoder::new(Vec::new(), 1));
        let mut remaining = MAX_UNPACKED_TOTAL_BYTES - MAX_UNPACKED_FILE_BYTES + 1;
        let mut i = 0;
        while remaining > 0 {
            let len = remaining.min(MAX_UNPACKED_FILE_BYTES);
            let mut h = Header::new_gnu();
            h.set_entry_type(EntryType::Regular);
            h.set_size(len);
            h.set_mode(0o644);
            builder
                .append_data(&mut h, format!("f{i}.bin"), std::io::repeat(0).take(len))
                .unwrap();
            remaining -= len;
            i += 1;
        }
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(MAX_UNPACKED_FILE_BYTES);
        h.set_mode(0o644);
        builder
            .append_data(&mut h, "last.bin", std::io::empty())
            .unwrap();
        let compressed = builder.into_inner().unwrap().finish().unwrap();
        let mut web = WebApp::from_compressed(b"meta".to_vec(), compressed).unwrap();
        let dst = tempfile::tempdir().unwrap();
        let msg = match web.unpack(dst.path()) {
            Err(WebContractError::Refused(msg)) => msg,
            other => panic!("expected a Refused error, got {other:?}"),
        };
        assert!(
            dir_is_empty(dst.path()),
            "partial output was not cleaned up"
        );
        let (counted, limit) =
            size_and_limit(MAX_UNPACKED_TOTAL_BYTES + 1, MAX_UNPACKED_TOTAL_BYTES);
        assert!(
            msg.contains(&format!(
                "at least {counted}, over this node's {limit} limit"
            )),
            "{msg}"
        );
        assert!(msg.contains("hosted separately"), "{msg}");
    }

    /// "32.0 MiB, over this node's 32.0 MiB limit" reads as a contradiction:
    /// when the two round alike, both are in bytes.
    #[test]
    fn a_size_just_over_the_limit_does_not_read_as_equal_to_it() {
        let limit = MAX_UNPACKED_FILE_BYTES;
        assert_eq!(
            size_and_limit(limit + 1, limit),
            (format!("{} bytes", limit + 1), format!("{limit} byte"))
        );
        // Far enough over to differ in MiB: stays in MiB.
        assert_eq!(
            size_and_limit(limit + limit / 2, limit),
            (mib(limit + limit / 2), mib(limit))
        );

        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(&mut builder, "big.bin", limit + 1, EntryType::Regular);
        let msg = refusal(builder);
        assert!(
            msg.contains(&format!(
                "is {} bytes, over this node's {limit} byte limit",
                limit + 1
            )),
            "{msg}"
        );
    }

    /// An entry path is archive-controlled and may be up to
    /// `MAX_ARCHIVE_PATH_BYTES` long. The refusal message is served on every
    /// request and kept in the node's negative cache, so the quoted path must
    /// be cut short on every arm that quotes one. The non-ASCII name catches a
    /// cut by bytes, which would split a character.
    #[test]
    fn a_refusal_quotes_at_most_a_bounded_prefix_of_a_long_path() {
        let ascii = "a".repeat(MAX_ARCHIVE_PATH_BYTES);
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(
            &mut builder,
            &ascii,
            MAX_UNPACKED_FILE_BYTES + 1,
            EntryType::Regular,
        );
        let msg = refusal(builder);
        assert!(msg.len() < 1024, "message is {} bytes", msg.len());
        assert!(
            msg.contains(&format!("\"{}\"...", "a".repeat(SHOWN_PATH_MAX_CHARS))),
            "{msg}"
        );
        // The backstop in path_handlers (512 chars) must not cut the hint.
        assert!(msg.ends_with("linked to."), "{msg}");

        let cjk = "\u{5b57}".repeat(MAX_ARCHIVE_PATH_BYTES / 3);
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        append_header_only(&mut builder, &cjk, 0, EntryType::Symlink);
        let msg = refusal(builder);
        assert!(
            msg.chars().count() < 512,
            "message is {} chars",
            msg.chars().count()
        );
        assert!(
            msg.contains(&format!(
                "\"{}\"...",
                "\u{5b57}".repeat(SHOWN_PATH_MAX_CHARS)
            )),
            "{msg}"
        );
    }

    fn crc32_ieee(data: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &byte in data {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
            }
        }
        !crc
    }

    /// Build a minimal valid `.xz` stream decompressing to 0 bytes whose LZMA2
    /// block header declares the dictionary size encoded by `dict_prop`
    /// (per XZ spec 5.3.1: even `p` gives `2 << (p / 2 + 11)`, e.g. `0x1C` =
    /// 64 MiB, `0x20` = 256 MiB, `0x26` = 2 GiB).
    fn xz_empty_stream_with_dict_prop(dict_prop: u8) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        // Stream Header (12 bytes): magic + flags (CRC32) + CRC32(flags).
        out.extend_from_slice(&[0xFD, 0x37, 0x7A, 0x58, 0x5A, 0x00]);
        let flags = [0x00u8, 0x01];
        out.extend_from_slice(&flags);
        out.extend_from_slice(&crc32_ieee(&flags).to_le_bytes());

        // Block Header (12 bytes): encoded_size=2 ((2+1)*4=12), 1 filter,
        // LZMA2 (0x21), prop_len=1, dict_prop, 3 bytes padding, CRC32.
        let blk_hdr = [0x02u8, 0x00, 0x21, 0x01, dict_prop, 0x00, 0x00, 0x00];
        out.extend_from_slice(&blk_hdr);
        out.extend_from_slice(&crc32_ieee(&blk_hdr).to_le_bytes());

        // Block body: LZMA2 end-of-payload (0x00), 3 bytes padding, CRC32(empty)=0.
        out.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]);
        out.extend_from_slice(&0u32.to_le_bytes());

        // Index (8 bytes): indicator=0, records=1, unpadded=17, uncompressed=0, CRC32.
        let index_body = [0x00u8, 0x01, 17, 0x00];
        out.extend_from_slice(&index_body);
        out.extend_from_slice(&crc32_ieee(&index_body).to_le_bytes());

        // Stream Footer (12 bytes): CRC32(backward_size || flags), backward_size=1, flags, "YZ".
        let mut footer_body = [0u8; 6];
        footer_body[..4].copy_from_slice(&1u32.to_le_bytes());
        footer_body[4..6].copy_from_slice(&flags);
        out.extend_from_slice(&crc32_ieee(&footer_body).to_le_bytes());
        out.extend_from_slice(&footer_body);
        out.extend_from_slice(&[0x59, 0x5A]);
        out
    }

    #[test]
    fn xz_decoder_rejects_oversize_dictionary_and_admits_preset_9() {
        // Preset 9 uses a 64 MiB dictionary (dict_prop = 0x1C), which must unpack cleanly.
        let ok_xz = xz_empty_stream_with_dict_prop(0x1C);
        let mut ok_app = WebApp::from_compressed(b"meta".to_vec(), ok_xz).unwrap();
        let ok_dst = tempfile::tempdir().unwrap();
        ok_app
            .unpack(ok_dst.path())
            .expect("64 MiB dictionary (xz -9) must remain accepted");
        assert!(
            matches!(
                ok_app.get_file("index.html"),
                Err(WebContractError::FileNotFound(_))
            ),
            "get_file must decode a 64 MiB dictionary cleanly before reporting FileNotFound"
        );

        // Dictionaries exceeding MAX_XZ_DECODER_MEM_BYTES (96 MiB): 96 MiB dict
        // (0x1D, ~96.07 MiB total decoder mem), 128 MiB (0x1E), 256 MiB (0x20),
        // and 2 GiB (0x26) must fail specifically with liblzma's memory limit error.
        for (dict_prop, label) in [
            (0x1D, "96 MiB"),
            (0x1E, "128 MiB"),
            (0x20, "256 MiB"),
            (0x26, "2 GiB"),
        ] {
            let huge_xz = xz_empty_stream_with_dict_prop(dict_prop);
            let mut huge_app = WebApp::from_compressed(b"meta".to_vec(), huge_xz).unwrap();
            let huge_dst = tempfile::tempdir().unwrap();
            let unpack_res = huge_app.unpack(huge_dst.path());
            let Err(WebContractError::UnpackingError(err)) = unpack_res else {
                panic!("{label} dictionary expected UnpackingError, got {unpack_res:?}");
            };
            assert!(
                err.to_string().contains("memory limit reached"),
                "{label} unpack error must come from liblzma memlimit, got: {err}"
            );
            let get_res = huge_app.get_file("index.html");
            let Err(WebContractError::UnpackingError(err)) = get_res else {
                panic!("{label} get_file expected UnpackingError, got {get_res:?}");
            };
            assert!(
                err.to_string().contains("memory limit reached"),
                "{label} get_file error must come from liblzma memlimit, got: {err}"
            );
        }
    }

    #[test]
    fn try_from_rejects_truncated_headers_before_allocating() {
        // Valid round-trip still works.
        let packed = WebApp::from_compressed(b"meta".to_vec(), b"body".to_vec())
            .unwrap()
            .pack()
            .unwrap();
        let unpacked = WebApp::try_from(packed.as_slice()).expect("valid packed state decodes");
        assert_eq!(unpacked.metadata, b"meta");
        assert_eq!(unpacked.web, b"body");

        // Off-by-one web truncation after a non-zero metadata prefix.
        let mut off_by_one = Vec::new();
        off_by_one.extend_from_slice(&4u64.to_be_bytes());
        off_by_one.extend_from_slice(b"meta");
        off_by_one.extend_from_slice(&5u64.to_be_bytes());
        off_by_one.extend_from_slice(b"body"); // only 4 bytes remain, header claims 5
        let err = WebApp::try_from(off_by_one.as_slice())
            .err()
            .expect("off-by-one truncated web payload must be rejected");
        assert!(
            err.to_string().contains("Truncated web archive"),
            "expected pre-allocation truncation check, got: {err}"
        );

        // 16-byte state declaring 0-byte metadata and 100 MiB web payload.
        let mut truncated_web = Vec::new();
        truncated_web.extend_from_slice(&0u64.to_be_bytes());
        truncated_web.extend_from_slice(&MAX_WEB_SIZE.to_be_bytes());
        let err = WebApp::try_from(truncated_web.as_slice())
            .err()
            .expect("truncated web payload must be rejected");
        assert!(
            err.to_string().contains("Truncated web archive"),
            "expected pre-allocation truncation check, got: {err}"
        );

        // 8-byte state declaring 1024-byte metadata with 0 bytes remaining.
        let truncated_meta = 1024u64.to_be_bytes();
        let err = WebApp::try_from(truncated_meta.as_slice())
            .err()
            .expect("truncated metadata must be rejected");
        assert!(
            err.to_string().contains("Truncated metadata"),
            "expected pre-allocation truncation check, got: {err}"
        );
    }

    /// Packed state: `[u64 BE metadata len][metadata][u64 BE web len][web]`.
    fn packed_state_with_metadata(metadata_len: usize) -> Vec<u8> {
        let mut state = Vec::new();
        state.extend_from_slice(&(metadata_len as u64).to_be_bytes());
        state.resize(state.len() + metadata_len, 0xAB);
        state.extend_from_slice(&0u64.to_be_bytes());
        state
    }

    #[test]
    fn metadata_of_32_kib_unpacks() {
        let state = packed_state_with_metadata(32 * 1024);
        let app = WebApp::try_from(state.as_slice()).expect("32 KiB metadata must be accepted");
        assert_eq!(app.metadata.len(), 32 * 1024);
    }

    #[test]
    fn metadata_of_exactly_64_kib_unpacks() {
        let state = packed_state_with_metadata(64 * 1024);
        let app = WebApp::try_from(state.as_slice()).expect("64 KiB metadata must be accepted");
        assert_eq!(app.metadata.len(), 64 * 1024);
    }

    #[test]
    fn metadata_over_64_kib_is_rejected() {
        let state = packed_state_with_metadata(64 * 1024 + 1);
        let err = WebApp::try_from(state.as_slice())
            .err()
            .expect("metadata over 64 KiB must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("Exceeded metadata size"), "got: {msg}");
        assert!(
            msg.contains(&MAX_METADATA_SIZE.to_string()),
            "message must state the limit: {msg}"
        );
    }

    #[test]
    fn packing_metadata_over_limit_is_refused() {
        let too_big = vec![0u8; MAX_METADATA_SIZE as usize + 1];
        assert!(WebApp::from_compressed(too_big.clone(), vec![]).is_err());
        let ok = vec![0u8; MAX_METADATA_SIZE as usize];
        assert!(WebApp::from_compressed(ok, vec![]).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn unpack_normalizes_read_only_zero_and_executable_modes() {
        use std::os::unix::fs::PermissionsExt;

        let mut builder = Builder::new(Cursor::new(Vec::new()));

        // File inside a dir, followed by a 0o500 dir entry (the exact order
        // that used to lock the unpacked tree against remove_dir_all).
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(5);
        h.set_mode(0o000);
        builder
            .append_data(&mut h, "ro_dir/inner.txt", &b"hello"[..])
            .unwrap();

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o500);
        builder
            .append_data(&mut h, "ro_dir/", std::io::empty())
            .unwrap();

        // 0o000 dir BEFORE its child file.
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o000);
        builder
            .append_data(&mut h, "zero_dir/", std::io::empty())
            .unwrap();

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(5);
        h.set_mode(0o444);
        builder
            .append_data(&mut h, "zero_dir/inside.txt", &b"world"[..])
            .unwrap();

        // Executable and special-bit static assets (0o777, 0o4777) and
        // world-writable/sticky directories (0o7777) must not land with
        // execute, group/world-write, or special bits.
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(15);
        h.set_mode(0o777);
        builder
            .append_data(&mut h, "exec.js", &b"console.log(1);"[..])
            .unwrap();

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(4);
        h.set_mode(0o4777);
        builder
            .append_data(&mut h, "suid.txt", &b"suid"[..])
            .unwrap();

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o7777);
        builder
            .append_data(&mut h, "sticky_dir/", std::io::empty())
            .unwrap();

        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        web.unpack(dst.path())
            .expect("archive with restrictive/executable tar modes must unpack cleanly");

        for dir in ["ro_dir", "zero_dir", "sticky_dir"] {
            let mode = std::fs::metadata(dst.path().join(dir))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(
                mode & 0o700,
                0o700,
                "directory {dir} must keep owner rwx, got mode {mode:o}"
            );
            assert_eq!(
                mode & 0o7022,
                0,
                "directory {dir} must not keep special or group/world-write bits, got mode {mode:o}"
            );
        }
        for file in [
            "ro_dir/inner.txt",
            "zero_dir/inside.txt",
            "exec.js",
            "suid.txt",
        ] {
            let mode = std::fs::metadata(dst.path().join(file))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(
                mode & 0o600,
                0o600,
                "file {file} must keep owner rw, got mode {mode:o}"
            );
            assert_eq!(
                mode & 0o111,
                0,
                "static web asset {file} must not be executable, got mode {mode:o}"
            );
            assert_eq!(
                mode & 0o7022,
                0,
                "static web asset {file} must not keep special or group/world-write bits, got mode {mode:o}"
            );
        }
        assert_eq!(
            std::fs::read_to_string(dst.path().join("ro_dir/inner.txt")).unwrap(),
            "hello"
        );
        assert_eq!(
            std::fs::read_to_string(dst.path().join("zero_dir/inside.txt")).unwrap(),
            "world"
        );
        std::fs::remove_dir_all(dst.path().join("ro_dir"))
            .expect("ro_dir must be removable with standard remove_dir_all");
        std::fs::remove_dir_all(dst.path().join("zero_dir"))
            .expect("zero_dir must be removable with standard remove_dir_all");
    }

    #[test]
    fn unpack_readonly_tar_modes_are_writable_and_removable_cross_platform() {
        let mut builder = Builder::new(Cursor::new(Vec::new()));

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o000);
        builder
            .append_data(&mut h, "sub/", std::io::empty())
            .unwrap();

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(4);
        h.set_mode(0o444);
        builder
            .append_data(&mut h, "sub/ro.txt", &b"data"[..])
            .unwrap();

        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        web.unpack(dst.path())
            .expect("restrictive tar modes must unpack cleanly on all platforms");

        let meta = std::fs::metadata(dst.path().join("sub/ro.txt")).unwrap();
        assert!(
            !meta.permissions().readonly(),
            "extracted file must not be marked readonly"
        );
        std::fs::remove_dir_all(dst.path().join("sub"))
            .expect("extracted tree must be removable with standard remove_dir_all");
    }

    #[test]
    fn remove_permissive_helpers_delete_readonly_entries_and_ignore_not_found() {
        let parent = tempfile::tempdir().unwrap();

        // Non-existent paths succeed idempotently.
        remove_dir_all_permissive(&parent.path().join("does_not_exist"))
            .expect("NotFound dir must be Ok(())");
        remove_file_permissive(&parent.path().join("no_such_file.txt"))
            .expect("NotFound file must be Ok(())");

        // Read-only file inside a directory tree (exercises Windows
        // FILE_ATTRIBUTE_READONLY clearing on non-Unix and standard removal on Unix).
        let tree = parent.path().join("ro_tree");
        std::fs::create_dir_all(tree.join("sub")).unwrap();
        let ro_nested = tree.join("sub").join("locked.txt");
        std::fs::write(&ro_nested, b"readonly").unwrap();
        let mut perms = std::fs::metadata(&ro_nested).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&ro_nested, perms).unwrap();

        remove_dir_all_permissive(&tree)
            .expect("remove_dir_all_permissive must delete tree with readonly file");
        assert!(!tree.exists(), "tree with readonly file must be removed");

        // Standalone read-only file via remove_file_permissive.
        let standalone = parent.path().join("standalone_ro.txt");
        std::fs::write(&standalone, b"readonly").unwrap();
        let mut perms = std::fs::metadata(&standalone).unwrap().permissions();
        perms.set_readonly(true);
        std::fs::set_permissions(&standalone, perms).unwrap();

        remove_file_permissive(&standalone)
            .expect("remove_file_permissive must delete standalone readonly file");
        assert!(
            !standalone.exists(),
            "standalone readonly file must be gone"
        );
    }

    #[test]
    fn unpack_handles_dot_entries_bsd_dirs_and_nonexistent_dst_rollback() {
        // 1. Archive with `.`, `./index.html`, and an old-format BSD-tar
        //    trailing-slash directory unpacking into a non-existent `dst`.
        let mut builder = Builder::new(Cursor::new(Vec::new()));

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o755);
        builder.append_data(&mut h, ".", std::io::empty()).unwrap();

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(2);
        h.set_mode(0o644);
        builder
            .append_data(&mut h, "./index.html", &b"ok"[..])
            .unwrap();

        let mut old_dir = Header::new_old();
        old_dir.set_entry_type(EntryType::Regular);
        old_dir.set_size(0);
        old_dir.set_mode(0o755);
        builder
            .append_data(&mut old_dir, "bsd_dir/", std::io::empty())
            .unwrap();

        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let parent = tempfile::tempdir().unwrap();
        let new_dst = parent.path().join("fresh_dst");
        assert!(!new_dst.exists());
        web.unpack(&new_dst)
            .expect("archive with `.`, `./`, and old BSD dir must unpack into nonexistent dst");
        assert_eq!(
            std::fs::read_to_string(new_dst.join("index.html")).unwrap(),
            "ok"
        );
        assert!(
            new_dst.join("bsd_dir").is_dir(),
            "old-format trailing-slash entry must unpack as a directory"
        );

        // 2. Failing unpack into a non-existent `dst` cleans up the newly created `dst`.
        let mut failing = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(2);
        h.set_mode(0o644);
        failing.append_data(&mut h, "ok.txt", &b"hi"[..]).unwrap();
        let mut sym = Header::new_gnu();
        sym.set_entry_type(EntryType::Symlink);
        sym.set_size(0);
        sym.set_mode(0o777);
        failing.append_link(&mut sym, "bad", "/etc/passwd").unwrap();

        let mut web = WebApp::from_data(b"meta".to_vec(), failing).unwrap();
        let rollback_dst = parent.path().join("should_be_removed");
        assert!(web.unpack(&rollback_dst).is_err());
        assert!(
            !rollback_dst.exists(),
            "newly created dst must be removed when unpack fails"
        );
    }

    #[test]
    fn unpack_rejects_truncated_file_collisions_and_trailing_slash_regular_files() {
        // 1. Mid-entry truncated tar stream (header claims 64 bytes, only 10 present).
        let mut raw_tar = Vec::new();
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_path("partial.bin").unwrap();
        h.set_size(64);
        h.set_mode(0o644);
        h.set_cksum();
        raw_tar.extend_from_slice(h.as_bytes());
        raw_tar.extend_from_slice(&[0xAA; 10]); // truncated before 64 bytes

        let mut encoder = XzEncoder::new(Cursor::new(raw_tar), 1);
        let mut compressed = Vec::new();
        encoder.read_to_end(&mut compressed).unwrap();
        let mut web = WebApp::from_compressed(b"meta".to_vec(), compressed).unwrap();
        let dst = tempfile::tempdir().unwrap();
        let err = web
            .unpack(dst.path())
            .expect_err("truncated tar entry must fail");
        assert!(
            matches!(err, WebContractError::UnpackingError(_)),
            "expected UnpackingError on truncated entry, got: {err:?}"
        );
        assert!(
            dir_is_empty(dst.path()),
            "partial file from truncated entry must be rolled back"
        );

        // 2. File-as-parent collision ("a" file, then "a/b.txt").
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(1);
        h.set_mode(0o644);
        builder.append_data(&mut h, "a", &b"x"[..]).unwrap();
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(1);
        h.set_mode(0o644);
        builder.append_data(&mut h, "a/b.txt", &b"y"[..]).unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        assert!(matches!(
            web.unpack(dst.path()),
            Err(WebContractError::UnpackingError(_))
        ));
        assert!(dir_is_empty(dst.path()));

        // 3. Dir-over-file collision ("a" file, then "a/" dir).
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(1);
        h.set_mode(0o644);
        builder.append_data(&mut h, "a", &b"x"[..]).unwrap();
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o755);
        builder.append_data(&mut h, "a/", std::io::empty()).unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        assert!(matches!(
            web.unpack(dst.path()),
            Err(WebContractError::UnpackingError(_))
        ));
        assert!(dir_is_empty(dst.path()));

        // 4. File-over-dir collision ("a/" dir, then "a" file).
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o755);
        builder.append_data(&mut h, "a/", std::io::empty()).unwrap();
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(1);
        h.set_mode(0o644);
        builder.append_data(&mut h, "a", &b"x"[..]).unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        assert!(matches!(
            web.unpack(dst.path()),
            Err(WebContractError::UnpackingError(_))
        ));
        assert!(dir_is_empty(dst.path()));

        // 5. Regular file with trailing slash and non-zero size must be rejected.
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(3);
        h.set_mode(0o644);
        builder.append_data(&mut h, "ambig/", &b"abc"[..]).unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        assert!(matches!(
            web.unpack(dst.path()),
            Err(WebContractError::UnpackingError(_))
        ));
        assert!(dir_is_empty(dst.path()));

        // 6. Regular file whose normalized path is `.` must be rejected.
        let mut builder = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(1);
        h.set_mode(0o644);
        builder.append_data(&mut h, ".", &b"x"[..]).unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        assert!(matches!(
            web.unpack(dst.path()),
            Err(WebContractError::UnpackingError(_))
        ));
        assert!(dir_is_empty(dst.path()));
    }

    #[cfg(unix)]
    #[test]
    fn unpack_rejects_preexisting_symlinks_without_deleting_dangling_symlink() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let outside = parent.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let dst = parent.path().join("dst");
        std::fs::create_dir(&dst).unwrap();

        // Pre-create symlinks inside `dst`: directory symlink, file symlink,
        // and a dangling symlink.
        let sym_dir = dst.join("sym_dir");
        symlink(&outside, &sym_dir).unwrap();
        let outside_file = outside.join("secret.txt");
        std::fs::write(&outside_file, b"untouched").unwrap();
        let sym_file = dst.join("sym_file");
        symlink(&outside_file, &sym_file).unwrap();
        let dangling = dst.join("dangling");
        symlink(outside.join("nonexistent"), &dangling).unwrap();

        // 1. Symlink parent traversal must be refused.
        let mut b1 = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(4);
        h.set_mode(0o644);
        b1.append_data(&mut h, "sym_dir/evil.txt", &b"evil"[..])
            .unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), b1).unwrap();
        assert!(matches!(
            web.unpack(&dst),
            Err(WebContractError::StoringError(_))
        ));
        assert!(!outside.join("evil.txt").exists());

        // 2. Directory entry targeting an existing symlink must be refused.
        let mut b2 = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o755);
        b2.append_data(&mut h, "sym_dir/", std::io::empty())
            .unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), b2).unwrap();
        assert!(matches!(
            web.unpack(&dst),
            Err(WebContractError::StoringError(_))
        ));

        // 3. Regular file targeting an existing symlink must be refused.
        let mut b3 = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(4);
        h.set_mode(0o644);
        b3.append_data(&mut h, "sym_file", &b"evil"[..]).unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), b3).unwrap();
        assert!(matches!(
            web.unpack(&dst),
            Err(WebContractError::StoringError(_))
        ));
        assert_eq!(std::fs::read(&outside_file).unwrap(), b"untouched");

        // 4. Entry colliding with a pre-existing dangling symlink must be
        //    refused AND rollback must NOT delete the pre-existing dangling symlink.
        let mut b4 = Builder::new(Cursor::new(Vec::new()));
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(4);
        h.set_mode(0o644);
        b4.append_data(&mut h, "dangling", &b"evil"[..]).unwrap();
        let mut web = WebApp::from_data(b"meta".to_vec(), b4).unwrap();
        assert!(matches!(
            web.unpack(&dst),
            Err(WebContractError::StoringError(_))
        ));
        assert!(
            std::fs::symlink_metadata(&dangling)
                .map(|m| m.file_type().is_symlink())
                .unwrap_or(false),
            "rollback must not delete a pre-existing dangling symlink"
        );
    }

    #[cfg(unix)]
    #[test]
    fn unpack_failure_rolls_back_read_only_directory_entries() {
        let mut builder = Builder::new(Cursor::new(Vec::new()));

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Regular);
        h.set_size(1024);
        h.set_mode(0o644);
        builder
            .append_data(&mut h, "locked/payload.bin", &vec![0xAB; 1024][..])
            .unwrap();

        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Directory);
        h.set_size(0);
        h.set_mode(0o500);
        builder
            .append_data(&mut h, "locked/", std::io::empty())
            .unwrap();

        // Trigger a refusal after the read-only directory was emitted.
        let mut h = Header::new_gnu();
        h.set_entry_type(EntryType::Symlink);
        h.set_size(0);
        h.set_mode(0o777);
        builder
            .append_link(&mut h, "escape", "/etc/passwd")
            .unwrap();

        let mut web = WebApp::from_data(b"meta".to_vec(), builder).unwrap();
        let dst = tempfile::tempdir().unwrap();
        let err = web
            .unpack(dst.path())
            .expect_err("symlink entry must fail unpack");
        assert!(matches!(err, WebContractError::Refused(_)), "got: {err:?}");
        assert!(
            dir_is_empty(dst.path()),
            "partial output with 0o500 directory must be cleaned up on failure"
        );
    }

    #[cfg(unix)]
    #[test]
    fn remove_dir_all_permissive_deletes_read_only_tree_without_following_symlinks() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let parent = tempfile::tempdir().unwrap();
        let outside_dir = parent.path().join("outside_dir");
        std::fs::create_dir(&outside_dir).unwrap();
        let outside_file = outside_dir.join("keep.txt");
        std::fs::write(&outside_file, b"keep").unwrap();
        std::fs::set_permissions(&outside_file, std::fs::Permissions::from_mode(0o444)).unwrap();
        std::fs::set_permissions(&outside_dir, std::fs::Permissions::from_mode(0o500)).unwrap();

        let tree = parent.path().join("cache_entry");
        let nested = tree.join("outer").join("inner");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(nested.join("payload.bin"), b"data").unwrap();
        symlink(&outside_dir, tree.join("outer").join("link_to_outside")).unwrap();

        // Lock inner (0o000) and outer (0o500) so plain remove_dir_all fails with EACCES.
        std::fs::set_permissions(&nested, std::fs::Permissions::from_mode(0o000)).unwrap();
        std::fs::set_permissions(tree.join("outer"), std::fs::Permissions::from_mode(0o500))
            .unwrap();

        // SAFETY: `geteuid` is an infallible POSIX syscall with no preconditions.
        let is_non_root = unsafe { libc::geteuid() != 0 };
        if is_non_root {
            assert!(
                std::fs::remove_dir_all(&tree).is_err(),
                "premise: plain remove_dir_all fails on 0o500/0o000 tree"
            );
        }

        remove_dir_all_permissive(&tree).expect("permissive cleanup must remove locked tree");
        assert!(!tree.exists(), "locked tree must be gone");

        // Also cover a 0o000 root directory itself and a top-level symlink.
        let locked_root = parent.path().join("locked_root");
        std::fs::create_dir(&locked_root).unwrap();
        std::fs::write(locked_root.join("child.txt"), b"x").unwrap();
        std::fs::set_permissions(&locked_root, std::fs::Permissions::from_mode(0o000)).unwrap();
        remove_dir_all_permissive(&locked_root)
            .expect("permissive cleanup must remove a 0o000 root directory");
        assert!(!locked_root.exists(), "0o000 root directory must be gone");

        let top_symlink = parent.path().join("top_link");
        symlink(&outside_dir, &top_symlink).unwrap();
        remove_dir_all_permissive(&top_symlink)
            .expect("permissive cleanup must unlink top-level symlink without following it");
        assert!(
            std::fs::symlink_metadata(&top_symlink).is_err(),
            "top-level symlink itself must be removed"
        );

        // Symlink target outside `tree` must remain intact with unchanged permissions.
        let outside_dir_mode = std::fs::symlink_metadata(&outside_dir)
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            outside_dir_mode, 0o500,
            "permissive cleanup must never chmod symlink targets outside the tree"
        );
        assert!(outside_file.exists(), "external target file must survive");

        // Restore permissions so TempDir cleanup succeeds cleanly.
        std::fs::set_permissions(&outside_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&outside_file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}
