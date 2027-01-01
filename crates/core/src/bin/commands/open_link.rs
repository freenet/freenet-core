//! `freenet open`: the `freenet://` URL scheme handler (#5726).
//!
//! A `freenet://<contract-id><rest>` link is what the "Open in Freenet" button on
//! <https://freenet.org/open> produces. The OS hands it to this handler, which
//! opens the user's browser at the local peer:
//! `http://127.0.0.1:<port>/v1/contract/web/<contract-id><rest>` (or `[::1]` /
//! the configured `ws-api-address`).
//!
//! Any website can fire a `freenet://` link, so everything here treats the input
//! as hostile:
//!
//! * Validation reproduces the /open page's JS exactly (freenet/web,
//!   `hugo-site/themes/freenet/layouts/shortcodes/open-link.html`). The rules
//!   are pinned by `tests/data/share-link-vectors.json`: this crate's tests run
//!   every vector, the page's JS was checked against the same file when the
//!   handler was written, and freenet/web carries a CI check over a copy of it
//!   (#5726 follow-up). Change a rule on both sides together with the file.
//! * The output URL is a fixed `http://<answering-addr>/v1/contract/web/` prefix
//!   from the node's own configured endpoint plus the validated id and rest.
//!   Nothing in the input can choose the scheme, host, port or contract. A
//!   configured `ws-api-address` other than `::1`, `127.0.0.1` or a wildcard is
//!   the only address probed and opened, and only while this machine holds it.
//! * The URL is handed to the browser opener as a single argument (`xdg-open`,
//!   `open`) or wide string (`ShellExecuteW`), never through a shell.
//! * The OS registrations put the link after a literal `--`
//!   (`open -- %u` / `open -- "%1"`), and exactly one positional is accepted, so
//!   argument injection cannot smuggle in a flag or a second argument.
//!
//! Two link forms are accepted: the authority-less `freenet:<id><rest>`, which
//! freenet.org/open emits (freenet/web#186), and `freenet://<id><rest>`, which
//! it emitted before and links already shared may use. In the first, the id must follow
//! the colon directly; `freenet:/<id>` is refused, and `freenet:///<id>` is
//! the authority form with an empty id, so it is refused too. The
//! authority-less form exists because some desktops re-parse the link before
//! handing it over and lowercase a URL's host, which in the `//` form is the
//! case-sensitive contract id (Qt's `QUrl`, used by KDE's `kde-open`, does
//! this). The authority-less form has no host to lowercase.
//!
//! The handler itself never starts a stopped node: that would interact with
//! the service supervisors (systemd's start limit, a wrapper mid-update). When
//! the node is not reachable it opens a local page that says so instead of
//! failing silently. On macOS, LaunchServices launches `Freenet.app` to
//! deliver a link if it is not running, exactly as a double-click would; the
//! in-app handler then waits for the node it just started.
//!
//! The endpoint comes from `ws-api-address` (default `::1`) and `ws-api-port`
//! (default `7509`) in the node's config (`--config-dir` / `CONFIG_DIR` if
//! given, else the default config directory). Wildcards map to their family's
//! loopback and dual-stack loopback/wildcard configs include the other-family
//! companion. A link opens only once the configured primary answers, with either
//! a verified (`x-freenet-node: true`) or a legacy `/v1/version` reply.
//! IPv4 loopback is opened in place of an IPv6 primary when both report the same
//! `x-freenet-instance` id, because browsers reject `[::1]` in CSP sources.

use anyhow::{Context, Result, bail};
use clap::Args;
use std::ffi::OsString;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Default HTTP/WebSocket API address, used when the user's config does not set
/// `ws-api-address`.
pub const DEFAULT_ADDRESS: IpAddr = freenet::config::default_local_address();

/// Default HTTP/WebSocket API port, used when the user's config does not set
/// `ws-api-port`. Mirrors `default_ws_api_port()` in the library config.
pub const DEFAULT_PORT: u16 = 7509;

/// When set (to anything non-empty), the handler prints the URL it would open
/// instead of launching a browser. Used by CI to run the exact registered
/// command line. It can only suppress a browser launch, so it adds no attack
/// surface.
pub const DRY_RUN_ENV_VAR: &str = "FREENET_OPEN_DRY_RUN";

/// How long the macOS in-app handler waits for the node: LaunchServices may
/// have just launched `Freenet.app` in order to deliver the link, so the node
/// can still be starting.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
pub const APP_LAUNCH_NODE_WAIT: Duration = Duration::from_secs(30);

/// How long the OS-launched CLI handler polls for the node before showing the
/// "not running" page.
const CLI_NODE_WAIT: Duration = Duration::from_secs(3);

/// Exit code for a link that failed validation.
pub const EXIT_CODE_INVALID_LINK: i32 = 2;

// ── Validation (must match freenet.org/open) ────────────────────────────────

/// Longest contract-id candidate accepted before decoding. A 32-byte id is at
/// most 44 base58 characters; the page uses the same generous ceiling.
const MAX_CANDIDATE_ID_LEN: usize = 64;
/// Longest accepted path/query/app-fragment after the id.
const MAX_REST_LEN: usize = 2000;
/// Contract ids are 32 bytes.
const CONTRACT_KEY_BYTES: usize = 32;

/// A validated share-link target: the contract id plus everything after it,
/// both exactly as they appeared in the link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareTarget {
    contract_id: String,
    rest: String,
}

impl ShareTarget {
    /// The local gateway path: `/v1/contract/web/<id><rest>`.
    pub fn local_path(&self) -> String {
        format!("/v1/contract/web/{}{}", self.contract_id, self.rest)
    }

    /// The URL to open: `http://<addr>/v1/contract/web/<id><rest>`.
    /// `SocketAddr`'s `Display` brackets IPv6 addresses automatically.
    pub fn local_url(&self, addr: SocketAddr) -> String {
        format!("http://{addr}{}", self.local_path())
    }
}

/// Why a link was refused. Deliberately carries no attacker-controlled text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkError {
    NotFreenetScheme,
    InvalidContractId,
    InvalidRest,
}

impl std::fmt::Display for LinkError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            LinkError::NotFreenetScheme => "not a freenet:// link",
            LinkError::InvalidContractId => "the link does not name a valid contract id",
            LinkError::InvalidRest => "the link's path, query or fragment is not allowed",
        })
    }
}

/// Parse a full link: `freenet://<id><rest>` or `freenet:<id><rest>`. The
/// scheme is matched case-insensitively (RFC 3986). In the authority-less
/// form the id must follow the colon directly, so `freenet:/x` and
/// `freenet:///x` are refused rather than guessed at.
pub fn parse_freenet_link(link: &str) -> Result<ShareTarget, LinkError> {
    let scheme = "freenet:";
    let rest = match link.get(..scheme.len()) {
        Some(p) if p.eq_ignore_ascii_case(scheme) => &link[scheme.len()..],
        _ => return Err(LinkError::NotFreenetScheme),
    };
    match rest.strip_prefix("//") {
        Some(authority_form) => {
            let target = parse_share_fragment(authority_form)?;
            // In this form the id is the URL's host, and some desktops
            // lowercase hosts (KDE via Qt's QUrl). About a quarter of
            // lowercased ids still decode to a valid, DIFFERENT id, so the
            // round trip alone would open the wrong contract. A real id with
            // no uppercase letter is vanishingly unlikely (about 1 in 10^10
            // for 44 characters), so treat one as a lowercased link.
            if !target.contract_id.bytes().any(|b| b.is_ascii_uppercase()) {
                return Err(LinkError::InvalidContractId);
            }
            Ok(target)
        }
        None if rest.starts_with('/') => Err(LinkError::NotFreenetScheme),
        None => parse_share_fragment(rest),
    }
}

/// Validate `<contract-id><rest>`, the part of a share link after
/// `https://freenet.org/open#` or `freenet://`. Port of the page's
/// `splitFragment` + `parseContractId` + `validateRest`.
pub fn parse_share_fragment(raw: &str) -> Result<ShareTarget, LinkError> {
    if raw.is_empty() {
        return Err(LinkError::InvalidContractId);
    }
    let split = raw.find(['/', '?', '#']).unwrap_or(raw.len());
    let (id, rest) = raw.split_at(split);
    if !is_valid_contract_id(id) {
        return Err(LinkError::InvalidContractId);
    }
    if !is_valid_rest(rest) {
        return Err(LinkError::InvalidRest);
    }
    Ok(ShareTarget {
        contract_id: id.to_string(),
        rest: rest.to_string(),
    })
}

/// Strict, round-trip validation of a base58 contract id.
///
/// `ContractInstanceId::from_base58` zero-pads short input rather than
/// rejecting it, so a length/charset check is not enough: the decoded bytes
/// must re-encode to the identical text.
///
/// An id made only of `'1'`s is refused. The page's decoder turns 32 `'1'`s
/// into 33 bytes and rejects it, while `bs58` yields the all-zero id; refusing
/// it here keeps the two sides identical (and no real contract hashes to zero).
fn is_valid_contract_id(candidate: &str) -> bool {
    if candidate.is_empty() || candidate.len() > MAX_CANDIDATE_ID_LEN {
        return false;
    }
    // Bitcoin base58 alphabet: no 0, O, I, l.
    if !candidate.bytes().all(|b| {
        matches!(b, b'1'..=b'9' | b'A'..=b'H' | b'J'..=b'N' | b'P'..=b'Z' | b'a'..=b'k' | b'm'..=b'z')
    }) {
        return false;
    }
    if candidate.bytes().all(|b| b == b'1') {
        return false;
    }
    let Ok(decoded) = bs58::decode(candidate)
        .with_alphabet(bs58::Alphabet::BITCOIN)
        .into_vec()
    else {
        return false;
    };
    if decoded.len() != CONTRACT_KEY_BYTES {
        return false;
    }
    bs58::encode(&decoded)
        .with_alphabet(bs58::Alphabet::BITCOIN)
        .into_string()
        == candidate
}

/// Characters allowed after the id: RFC 3986 unreserved + reserved + `%`, plus
/// `{}|^` (left unencoded by browsers in `location.hash`). Mirrors the page's
/// `REST_ALLOWED` regex.
fn is_allowed_rest_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'-' | b'.'
                | b'_'
                | b'~'
                | b':'
                | b'/'
                | b'?'
                | b'#'
                | b'['
                | b']'
                | b'@'
                | b'!'
                | b'$'
                | b'&'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b'+'
                | b','
                | b';'
                | b'='
                | b'%'
                | b'{'
                | b'}'
                | b'|'
                | b'^'
        )
}

fn is_valid_rest(rest: &str) -> bool {
    if rest.len() > MAX_REST_LEN {
        return false;
    }
    let bytes = rest.as_bytes();
    if !bytes.iter().copied().all(is_allowed_rest_byte) {
        return false;
    }
    // A "//host" path could be read as a new authority by some parsers.
    if rest.starts_with("//") {
        return false;
    }
    // Every '%' must start a well-formed escape that does not encode a control
    // character. Like the page, each '%' is checked in place (no skipping).
    for (i, &b) in bytes.iter().enumerate() {
        if b != b'%' {
            continue;
        }
        let Some(hex) = rest.get(i + 1..i + 3) else {
            return false;
        };
        // Check the digits first: `from_str_radix` would accept a leading '+',
        // which the page's /^[0-9A-Fa-f]{2}$/ does not.
        if !hex.bytes().all(|h| h.is_ascii_hexdigit()) {
            return false;
        }
        let Ok(code) = u8::from_str_radix(hex, 16) else {
            return false;
        };
        if code <= 0x1f || code == 0x7f {
            return false;
        }
    }
    // No '.' / '..' path segment, literal or percent-encoded, before the first
    // '?' or '#'. Left unchecked, `%2e%2e/<other-id>/` resolves in the browser
    // to a DIFFERENT contract than the link names.
    let path_part = rest.split(['?', '#']).next().unwrap_or("");
    !path_part.split('/').any(is_dot_segment)
}

fn is_dot_segment(segment: &str) -> bool {
    let s = segment.to_ascii_lowercase();
    matches!(s.as_str(), "." | "%2e" | ".." | ".%2e" | "%2e." | "%2e%2e")
}

// ── Local node discovery ────────────────────────────────────────────────────

/// The node's default config directory, resolved read-only.
///
/// Mirrors `ConfigPathsArgs::default_dirs` in the library (same `ProjectDirs`
/// constants in release builds, the temp dir in debug builds) without calling
/// it: that function creates and removes directories, and `ConfigArgs::build()`
/// fetches gateways over the network. A URL handler must do neither.
///
/// Debug builds only: a node started with `--id` keeps its config under
/// `<temp>/freenet-<id>`, which this does not know; pass `--config-dir`.
pub(crate) fn default_config_dir() -> Option<PathBuf> {
    // `CONFIG_DIR` is the node's own override (ConfigPathsArgs), honoured
    // here too so the in-app macOS handler, which has no command line,
    // agrees with a node started with it.
    if let Some(dir) = std::env::var_os("CONFIG_DIR").filter(|d| !d.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    if cfg!(debug_assertions) {
        Some(std::env::temp_dir().join("freenet"))
    } else {
        // `config_local_dir`, as `ConfigArgs::build` uses: on Windows that is
        // Local AppData, not the Roaming `config_dir`.
        directories::ProjectDirs::from("", "The Freenet Project Inc", "Freenet")
            .map(|d| d.config_local_dir().to_path_buf())
    }
}

/// Whether a `config.toml` body says `mode = "local"`.
fn mode_is_local(content: &str) -> bool {
    toml::from_str::<toml::Value>(content)
        .ok()
        .and_then(|v| v.get("mode").and_then(|m| m.as_str().map(|m| m == "local")))
        .unwrap_or(false)
}

/// `ws-api-address` from a `config.toml` body, if present and a valid IP.
fn address_from_config_toml(content: &str) -> Option<IpAddr> {
    let value: toml::Value = toml::from_str(content).ok()?;
    value.get("ws-api-address")?.as_str()?.trim().parse().ok()
}

/// `ws-api-port` from a `config.toml` body, if present and valid.
fn port_from_config_toml(content: &str) -> Option<u16> {
    let value: toml::Value = toml::from_str(content).ok()?;
    let port = value.get("ws-api-port")?.as_integer()?;
    u16::try_from(port).ok().filter(|p| *p != 0)
}

/// The `(address, port)` the local node serves its HTTP API on: `ws-api-address`
/// and `ws-api-port` from the config in `config_dir` (or the default config
/// directory, see [`node_config_content`]), else `([`DEFAULT_ADDRESS`], [`DEFAULT_PORT`])`.
pub fn configured_endpoint(config_dir: Option<&Path>) -> (IpAddr, u16) {
    let Some(dir) = config_dir
        .map(Path::to_path_buf)
        .or_else(default_config_dir)
    else {
        return (DEFAULT_ADDRESS, DEFAULT_PORT);
    };
    let Some(content) = node_config_content(&dir) else {
        return (DEFAULT_ADDRESS, DEFAULT_PORT);
    };
    (
        address_from_config_toml(&content).unwrap_or(DEFAULT_ADDRESS),
        port_from_config_toml(&content).unwrap_or(DEFAULT_PORT),
    )
}

/// The port the local node serves its HTTP API on: `ws-api-port` from the
/// config in `config_dir` (or the default config directory, see
/// [`node_config_content`]), else [`DEFAULT_PORT`].
#[cfg(test)]
pub fn configured_port(config_dir: Option<&Path>) -> u16 {
    configured_endpoint(config_dir).1
}

/// The `config.toml` of the node running on this machine, from config
/// directory `dir`. The shared `config.toml` is the installed service's. The
/// local node's own file (#6779) is read instead when there is no shared
/// file, or when the shared one is a `mode = "local"` file an older
/// `freenet local` left behind (no service has written it). `None` when
/// neither can be read.
pub fn node_config_content(dir: &Path) -> Option<String> {
    let local_file = dir
        .join(freenet::config::LOCAL_CONFIG_SUBDIR)
        .join("config.toml");
    match std::fs::read_to_string(dir.join("config.toml")) {
        Ok(content) if mode_is_local(&content) => {
            std::fs::read_to_string(&local_file).ok().or(Some(content))
        }
        Ok(content) => Some(content),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            std::fs::read_to_string(&local_file).ok()
        }
        Err(_) => None,
    }
}

const VERSION_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
const VERSION_PROBE_MAX_BYTES: usize = 8192;

fn connectable_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) if v4.is_unspecified() => IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(v6) if v6.is_unspecified() => IpAddr::V6(Ipv6Addr::LOCALHOST),
        IpAddr::V4(v4) => IpAddr::V4(v4),
        IpAddr::V6(v6) => IpAddr::V6(v6),
    }
}

/// Ordered candidate socket addresses for the local node: maps wildcards to
/// their family's loopback and includes the dual-stack companion when
/// `server::companion_bind_addr` adds one. The configured primary comes first;
/// [`select_answering_addr_with`] relies on that. Never returns an empty `Vec`.
pub(crate) fn candidate_addrs(address: IpAddr, port: u16) -> Vec<SocketAddr> {
    let primary = SocketAddr::new(connectable_ip(address), port);
    let mut addrs = vec![primary];
    if let Some(companion) = freenet::server::companion_bind_addr(address) {
        let companion_addr = SocketAddr::new(connectable_ip(companion), port);
        if companion_addr != primary {
            addrs.push(companion_addr);
        }
    }
    addrs
}

/// Probe `addrs` until [`select_answering_addr_with`] picks one or `wait` has
/// elapsed (at least one attempt is always made).
pub fn find_answering_addr(addrs: &[SocketAddr], wait: Duration) -> Option<SocketAddr> {
    find_answering_addr_with(addrs, wait, is_local_ip, probe_version_on)
}

fn find_answering_addr_with(
    addrs: &[SocketAddr],
    wait: Duration,
    is_local: impl Fn(IpAddr) -> bool,
    mut probe: impl FnMut(SocketAddr) -> FreenetVersionMatch,
) -> Option<SocketAddr> {
    poll_until_some(wait, Duration::from_millis(500), || {
        // A configured address this machine no longer holds (a laptop that
        // changed networks) may now be another host.
        if !addrs.first().is_some_and(|a| is_local(a.ip())) {
            return None;
        }
        select_answering_addr_with(addrs, &mut probe)
    })
}

fn is_local_ip(ip: IpAddr) -> bool {
    std::net::UdpSocket::bind((ip, 0)).is_ok()
}

/// Pick the address to open from `addrs` (configured primary first), or `None`
/// while the primary does not answer as Freenet.
///
/// A running node always holds its configured primary (a failed bind is fatal)
/// but only best-effort its other-family companion, so whatever answers on the
/// companion alone may be another node, e.g. an `ssh -L` forward.
///
/// Not covered: a forward holding the primary itself while the local node is
/// stopped; for a wildcard primary on macOS or Windows, a bind of the specific
/// loopback address (on Windows, even one made before the node started); and
/// Linux with `ip_nonlocal_bind=1`, where [`is_local_ip`] accepts any address.
fn select_answering_addr_with(
    addrs: &[SocketAddr],
    mut probe: impl FnMut(SocketAddr) -> FreenetVersionMatch,
) -> Option<SocketAddr> {
    let (&primary, companions) = addrs.split_first()?;
    let instance = match probe(primary) {
        FreenetVersionMatch::Verified { instance } => instance,
        FreenetVersionMatch::Legacy => return Some(primary),
        FreenetVersionMatch::NoMatch => return None,
    };
    // Browsers reject `[::1]` in CSP sources, so open IPv4 instead, but only
    // when it proves to be the same node by reporting the same instance id.
    let same_node_ipv4 = instance.and_then(|id| {
        let same = FreenetVersionMatch::Verified { instance: Some(id) };
        companions
            .iter()
            .copied()
            .find(|&addr| addr.is_ipv4() && probe(addr) == same)
    });
    Some(same_node_ipv4.unwrap_or(primary))
}

/// Call `probe` until it returns `Some` or `wait` has elapsed, sleeping
/// `interval` between attempts. At least one attempt is always made.
fn poll_until_some<T>(
    wait: Duration,
    interval: Duration,
    mut probe: impl FnMut() -> Option<T>,
) -> Option<T> {
    let deadline = Instant::now() + wait;
    loop {
        if let Some(found) = probe() {
            return Some(found);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(interval);
    }
}

/// Whether a partial non-EOF response is already a complete non-Freenet reply,
/// so the probe can return without waiting for EOF.
fn is_definitive_non_freenet(response: &[u8]) -> bool {
    let text = String::from_utf8_lossy(response);
    if text.starts_with("HTTP/") {
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            return false;
        };
        let status_code = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse::<u16>().ok());
        return match status_code {
            Some(200) => {
                http_body_framing(head) == HttpBodyFraming::Invalid
                    || complete_http_body_with_eof(head, body, false).is_some()
            }
            Some(_) | None => true,
        };
    }
    !"HTTP/".starts_with(text.as_ref())
}

/// Outcome of a bounded `GET /v1/version` TCP probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VersionProbeOutcome<T> {
    Refused,
    Inconclusive,
    Classified(T),
}

/// Shared bounded TCP transport for `GET /v1/version` probes (`open_link` and
/// startup port-conflict classification in `bin/freenet.rs`). Enforces a single
/// overall wall-clock `timeout` across connect, write, and reads, caps response
/// bytes at `max_bytes`, and exits as soon as `classify(bytes, saw_eof, hit_cap)`
/// returns `Some`.
pub(crate) fn probe_version_tcp<T>(
    addr: SocketAddr,
    timeout: Duration,
    max_bytes: usize,
    mut classify: impl FnMut(&[u8], bool, bool) -> Option<T>,
) -> VersionProbeOutcome<T> {
    use std::io::{ErrorKind, Read, Write};

    let deadline = Instant::now() + timeout;
    let mut stream = match TcpStream::connect_timeout(&addr, timeout) {
        Ok(s) => s,
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionRefused | ErrorKind::AddrNotAvailable
            ) =>
        {
            return VersionProbeOutcome::Refused;
        }
        Err(_) => return VersionProbeOutcome::Inconclusive,
    };
    let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
        return VersionProbeOutcome::Inconclusive;
    };
    if remaining.is_zero() || stream.set_write_timeout(Some(remaining)).is_err() {
        return VersionProbeOutcome::Inconclusive;
    }
    let request = build_version_probe_request(addr);
    if stream.write_all(request.as_bytes()).is_err() {
        return VersionProbeOutcome::Inconclusive;
    }

    let mut response = Vec::new();
    let mut chunk = [0u8; 1024];
    let mut saw_eof = false;
    let mut timed_out = false;
    // The node's reply is ~150 bytes; cap what a stranger can make us read.
    while response.len() < max_bytes {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            timed_out = true;
            break;
        };
        if remaining.is_zero() || stream.set_read_timeout(Some(remaining)).is_err() {
            timed_out = true;
            break;
        }
        let max_read = chunk.len().min(max_bytes - response.len());
        match stream.read(&mut chunk[..max_read]) {
            Ok(0) => {
                saw_eof = true;
                break;
            }
            Ok(n) => {
                response.extend_from_slice(&chunk[..n]);
                if let Some(result) = classify(&response, false, false) {
                    return VersionProbeOutcome::Classified(result);
                }
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(_) => {
                timed_out = true;
                break;
            }
        }
    }

    let hit_cap = !saw_eof && !timed_out && response.len() >= max_bytes;
    match classify(&response, saw_eof, hit_cap) {
        Some(result) => VersionProbeOutcome::Classified(result),
        None => VersionProbeOutcome::Inconclusive,
    }
}

/// Probe `GET /v1/version` on `addr` to determine whether a Freenet node
/// answers there, not merely whether something accepts connections. With
/// Freenet stopped (or a non-Freenet process squatting on one family), an
/// unrelated local service would otherwise receive the link, and with it any
/// secret in its path or query.
pub(crate) fn probe_version_on(addr: SocketAddr) -> FreenetVersionMatch {
    probe_version_on_with_timeout(addr, VERSION_PROBE_TIMEOUT)
}

fn probe_version_on_with_timeout(addr: SocketAddr, timeout: Duration) -> FreenetVersionMatch {
    let outcome = probe_version_tcp(
        addr,
        timeout,
        VERSION_PROBE_MAX_BYTES,
        |bytes, saw_eof, hit_cap| {
            let m = classify_freenet_version_response(&String::from_utf8_lossy(bytes), saw_eof);
            if m != FreenetVersionMatch::NoMatch {
                return Some(m);
            }
            if saw_eof || hit_cap || is_definitive_non_freenet(bytes) {
                return Some(FreenetVersionMatch::NoMatch);
            }
            None
        },
    );
    match outcome {
        VersionProbeOutcome::Classified(m) => m,
        VersionProbeOutcome::Refused | VersionProbeOutcome::Inconclusive => {
            FreenetVersionMatch::NoMatch
        }
    }
}

/// Build the raw HTTP/1.1 `GET /v1/version` probe request for `host`.
///
/// Shared between `open_link` and startup port-conflict classification
/// (`bin/freenet.rs`) so both emit the exact same RFC-valid request bytes
/// without risk of whitespace or header drift.
pub(crate) fn build_version_probe_request(host: impl std::fmt::Display) -> String {
    format!(
        "GET /v1/version HTTP/1.1\r\nHost: {host}\r\nAccept: application/json\r\nConnection: close\r\n\r\n"
    )
}

/// Framing mode declared by an HTTP/1.x response header block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HttpBodyFraming {
    Chunked,
    ContentLength(usize),
    CloseDelimited,
    /// Malformed or conflicting `Content-Length` header(s).
    Invalid,
}

/// Whether raw HTTP response headers declare `Transfer-Encoding: chunked`.
pub(crate) fn is_http_chunked(head: &str) -> bool {
    head.lines().skip(1).any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.trim().eq_ignore_ascii_case("transfer-encoding")
                && value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("chunked"))
        })
    })
}

/// Determine the response body framing from raw HTTP headers.
///
/// Distinguishes valid `Content-Length`, `Transfer-Encoding: chunked`,
/// close-delimited responses (no framing header), and invalid/conflicting
/// `Content-Length` headers so malformed values are never silently treated as
/// close-delimited.
pub(crate) fn http_body_framing(head: &str) -> HttpBodyFraming {
    if is_http_chunked(head) {
        return HttpBodyFraming::Chunked;
    }
    let mut parsed_len: Option<usize> = None;
    for line in head.lines().skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if !name.trim().eq_ignore_ascii_case("content-length") {
            continue;
        }
        for part in value.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
                return HttpBodyFraming::Invalid;
            }
            let Ok(len) = trimmed.parse::<usize>() else {
                return HttpBodyFraming::Invalid;
            };
            match parsed_len {
                None => parsed_len = Some(len),
                Some(prev) if prev == len => {}
                Some(_) => return HttpBodyFraming::Invalid,
            }
        }
    }
    match parsed_len {
        Some(len) => HttpBodyFraming::ContentLength(len),
        None => HttpBodyFraming::CloseDelimited,
    }
}

/// Decode a complete HTTP/1.1 chunked response body. Returns `None` if the
/// chunk framing is incomplete, overflows `usize`, or is malformed.
pub(crate) fn decode_complete_chunked_body(mut rest: &str) -> Option<String> {
    let mut out = String::new();
    loop {
        let (size_line, after_size) = rest.split_once("\r\n")?;
        let size_hex = size_line.split(';').next()?.trim();
        let size = usize::from_str_radix(size_hex, 16).ok()?;
        if size == 0 {
            if after_size.starts_with("\r\n") || after_size.contains("\r\n\r\n") {
                return Some(out);
            }
            return None;
        }
        let next_offset = size.checked_add(2)?;
        if after_size.len() < next_offset {
            return None;
        }
        let chunk = after_size.get(..size)?;
        if after_size.get(size..next_offset) != Some("\r\n") {
            return None;
        }
        out.push_str(chunk);
        rest = after_size.get(next_offset..)?;
    }
}

/// Extract the complete decoded body of a raw HTTP response if its framing
/// (`Content-Length`, `Transfer-Encoding: chunked`, or close-delimited at EOF)
/// is complete. Returns `None` if the framed body is incomplete, invalid, or
/// close-delimited without `eof == true`.
pub(crate) fn complete_http_body_with_eof<'a>(
    head: &str,
    body: &'a str,
    eof: bool,
) -> Option<std::borrow::Cow<'a, str>> {
    match http_body_framing(head) {
        HttpBodyFraming::Chunked => decode_complete_chunked_body(body).map(std::borrow::Cow::Owned),
        HttpBodyFraming::ContentLength(expected_len) => {
            if body.len() < expected_len {
                return None;
            }
            Some(std::borrow::Cow::Borrowed(body.get(..expected_len)?))
        }
        HttpBodyFraming::CloseDelimited => {
            if eof {
                Some(std::borrow::Cow::Borrowed(body))
            } else {
                None
            }
        }
        HttpBodyFraming::Invalid => None,
    }
}

/// Strength of a `/v1/version` HTTP response match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FreenetVersionMatch {
    /// HTTP 200 with a complete `{"version": "<non-empty>"}` JSON body AND
    /// the product-specific `x-freenet-node: true` response header.
    /// `instance` is the node's per-process `x-freenet-instance` id, if sent.
    Verified { instance: Option<u64> },
    /// HTTP 200 with a complete `{"version": "<non-empty>"}` JSON body,
    /// without `x-freenet-node: true` (older Freenet builds prior to the
    /// identity header, or an unrelated server with a generic `/v1/version`).
    Legacy,
    /// Not a complete Freenet `/v1/version` response.
    NoMatch,
}

fn has_freenet_node_header(head: &str) -> bool {
    head.lines().skip(1).any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.trim()
                .eq_ignore_ascii_case(freenet::server::FREENET_NODE_HEADER)
                && value.trim().eq_ignore_ascii_case("true")
        })
    })
}

fn freenet_instance_id(head: &str) -> Option<u64> {
    head.lines().skip(1).find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if !name
            .trim()
            .eq_ignore_ascii_case(freenet::server::FREENET_INSTANCE_HEADER)
        {
            return None;
        }
        u64::from_str_radix(value.trim(), 16).ok()
    })
}

/// Classify a raw HTTP response to `GET /v1/version`, distinguishing a
/// product-verified Freenet response (`x-freenet-node: true`) from a legacy
/// `{"version": "..."}` response (older Freenet nodes).
pub(crate) fn classify_freenet_version_response(response: &str, eof: bool) -> FreenetVersionMatch {
    let Some((head, body)) = response.split_once("\r\n\r\n") else {
        return FreenetVersionMatch::NoMatch;
    };
    let status_ok = head.lines().next().is_some_and(|l| {
        let mut parts = l.split_whitespace();
        matches!(parts.next(), Some("HTTP/1.1" | "HTTP/1.0")) && parts.next() == Some("200")
    });
    if !status_ok {
        return FreenetVersionMatch::NoMatch;
    }
    let Some(complete_body) = complete_http_body_with_eof(head, body, eof) else {
        return FreenetVersionMatch::NoMatch;
    };
    let has_version = serde_json::from_str::<serde_json::Value>(complete_body.trim())
        .ok()
        .and_then(|v| v.get("version")?.as_str().map(str::to_owned))
        .is_some_and(|v| !v.is_empty());
    if !has_version {
        return FreenetVersionMatch::NoMatch;
    }
    if has_freenet_node_header(head) {
        FreenetVersionMatch::Verified {
            instance: freenet_instance_id(head),
        }
    } else {
        FreenetVersionMatch::Legacy
    }
}

/// Pure check of a raw HTTP response to `GET /v1/version` (assuming the read
/// reached EOF or complete framing).
#[cfg(test)]
pub(crate) fn looks_like_freenet_version_response(response: &str) -> bool {
    !matches!(
        classify_freenet_version_response(response, true),
        FreenetVersionMatch::NoMatch
    )
}

// ── Opening things ──────────────────────────────────────────────────────────

fn dry_run() -> bool {
    std::env::var_os(DRY_RUN_ENV_VAR).is_some_and(|v| !v.is_empty())
}

/// Open `target` (a local Freenet URL or a local file path) in the
/// default browser. The target is always a single argument; no shell.
fn launch(target: &str) -> Result<()> {
    if dry_run() {
        println!("{target}");
        return Ok(());
    }
    #[cfg(target_os = "windows")]
    {
        use std::ffi::OsStr;
        use std::os::windows::ffi::OsStrExt;
        let operation: Vec<u16> = OsStr::new("open").encode_wide().chain(Some(0)).collect();
        let target_wide: Vec<u16> = OsStr::new(target).encode_wide().chain(Some(0)).collect();
        // SAFETY: both buffers are NUL-terminated UTF-16 strings that outlive
        // the call; the remaining pointer arguments are documented as optional.
        let result = unsafe {
            winapi::um::shellapi::ShellExecuteW(
                std::ptr::null_mut(),
                operation.as_ptr(),
                target_wide.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                winapi::um::winuser::SW_SHOWNORMAL,
            )
        };
        // ShellExecuteW returns a value greater than 32 on success.
        if result as usize <= 32 {
            bail!("ShellExecuteW failed ({})", result as usize);
        }
        Ok(())
    }
    #[cfg(not(target_os = "windows"))]
    {
        let opener = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        };
        let mut cmd = std::process::Command::new(opener);
        cmd.arg(target)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null());
        if cfg!(target_os = "macos") {
            // `open` hands off and returns at once. Waiting reaps it, which
            // matters inside the long-lived menu-bar wrapper.
            let status = cmd
                .status()
                .with_context(|| format!("failed to run {opener}"))?;
            if !status.success() {
                bail!("{opener} exited with {status}");
            }
        } else {
            // Not waited on: some xdg-open backends block until the browser
            // exits. This is a short-lived process, so nothing is left behind.
            cmd.spawn()
                .with_context(|| format!("failed to run {opener}"))?;
        }
        Ok(())
    }
}

/// What the local fallback page reports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FallbackPage {
    /// The link was valid but no Freenet node answered on the port. Carries no
    /// part of the link: it can hold a secret (e.g. a River invite), and this
    /// page is a file on disk. The user goes back and clicks the link again,
    /// which re-runs the handler, probe included.
    NotRunning { port: u16 },
    /// The link failed validation. Carries no attacker-controlled text.
    InvalidLink,
}

fn start_instructions() -> &'static str {
    if cfg!(target_os = "macos") {
        "Open Freenet from your Applications folder."
    } else if cfg!(target_os = "windows") {
        "Start Freenet by running <code>freenet.exe</code>, or run \
         <code>freenet service start</code> in a terminal."
    } else {
        "Start it with <code>freenet service start</code> (or \
         <code>systemctl --user start freenet</code>)."
    }
}

/// Render the fallback page. Pure, so it is unit-tested. It interpolates
/// nothing from the link (only the port number), so there is nothing to
/// escape.
pub fn render_fallback_page(page: &FallbackPage) -> String {
    let (title, body) = match page {
        FallbackPage::NotRunning { port } => (
            "Freenet isn't running",
            format!(
                "<p>This link opens a Freenet site on your own computer, but no Freenet \
                 peer answered on port {port}.</p>\n<p>{}</p>\n\
                 <p>Then go back and click the link again.</p>",
                start_instructions(),
            ),
        ),
        FallbackPage::InvalidLink => (
            "This Freenet link isn't valid",
            "<p>The <code>freenet://</code> link you followed is malformed, so it was \
             not opened. Ask whoever shared it for a new link.</p>"
                .to_string(),
        ),
    };
    format!(
        "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <title>{title}</title>\n<style>\n\
         body{{font-family:system-ui,sans-serif;max-width:36rem;margin:4rem auto;padding:0 1rem;\
         line-height:1.5;color:#1a1a1a;background:#fff}}\n\
         @media (prefers-color-scheme:dark){{body{{color:#e6e6e6;background:#141414}}a{{color:#8ab4f8}}}}\n\
         code{{font-size:.95em}}\n.button{{display:inline-block;padding:.5rem 1rem;border:1px solid;\
         border-radius:.4rem;text-decoration:none}}\n</style>\n</head>\n<body>\n<h1>{title}</h1>\n\
         {body}\n<p>Don't have Freenet? <a href=\"https://freenet.org/quickstart/\">Get Freenet</a>.</p>\n\
         </body>\n</html>\n"
    )
}

/// A one-line desktop notification for the fallback cases on Linux. Sandboxed
/// browsers (Ubuntu's snap Firefox and Chromium) cannot read files under a
/// hidden directory such as `~/.cache`, so the page alone may not be seen.
/// Best effort, static text only (never the link).
#[cfg(target_os = "linux")]
fn notify_desktop(page: &FallbackPage) {
    if dry_run() {
        return;
    }
    let body = match page {
        FallbackPage::NotRunning { .. } => {
            "Freenet isn't running. Start it with `freenet service start`, then open the link again."
        }
        FallbackPage::InvalidLink => "That freenet:// link isn't valid, so it was not opened.",
    };
    drop(
        std::process::Command::new("notify-send")
            .args(["--app-name=Freenet", "Freenet", body])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn(),
    );
}

/// Write the fallback page to the user's cache dir and open it.
fn show_fallback_page(page: &FallbackPage) -> Result<()> {
    #[cfg(target_os = "linux")]
    notify_desktop(page);
    let dir = fallback_page_dir().context("no cache directory")?;
    write_and_open_fallback_page(page, &dir, launch)
}

/// Write the page into `dir` and hand it to `open`; a page whose launch
/// fails is removed at once. Split out so the failure path is testable.
fn write_and_open_fallback_page(
    page: &FallbackPage,
    dir: &Path,
    open: impl FnOnce(&str) -> Result<()>,
) -> Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    sweep_stale_fallback_pages_in(dir, FALLBACK_PAGE_LIFETIME);
    // One file per invocation, so concurrent handlers cannot overwrite each
    // other's page. Owner-only (0600 on Unix, via tempfile).
    let file = tempfile::Builder::new()
        .prefix(FALLBACK_PAGE_PREFIX)
        .suffix(".html")
        .tempfile_in(dir)
        .with_context(|| format!("creating a page in {}", dir.display()))?;
    std::io::Write::write_all(&mut file.as_file(), render_fallback_page(page).as_bytes())?;
    let (_, path) = file
        .keep()
        .map_err(|e| anyhow::anyhow!("keeping the page: {e}"))?;
    if let Err(e) = open(&path.to_string_lossy()) {
        drop(std::fs::remove_file(&path));
        return Err(e);
    }
    Ok(())
}

/// Where fallback pages are written: `open-link/` in the node's own
/// ProjectDirs cache directory, which `uninstall --purge` removes. (Not
/// `<cache>/freenet`: on case-insensitive filesystems that is the same folder
/// as macOS's `~/Library/Caches/Freenet`, with the wrapper lock and updater
/// staging, and Windows' `%LOCALAPPDATA%\Freenet`, the install root.)
fn fallback_page_dir() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "The Freenet Project Inc", "Freenet")
        .map(|d| d.cache_dir().join("open-link"))
}

const FALLBACK_PAGE_PREFIX: &str = "open-link-";

/// How long a fallback page is kept. The pages carry no part of the link, so
/// this is only tidiness: the browser must have loaded the page first, and a
/// cold browser start can be slow. Nothing sleeps for this: stale pages are
/// swept by the next fallback page and whenever the node starts
/// ([`sweep_stale_fallback_pages`]).
const FALLBACK_PAGE_LIFETIME: Duration = Duration::from_secs(10 * 60);

/// Delete fallback pages in `dir` older than `max_age`. Best effort.
fn sweep_stale_fallback_pages_in(dir: &Path, max_age: Duration) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !(name.starts_with(FALLBACK_PAGE_PREFIX) && name.ends_with(".html")) {
            continue;
        }
        let stale = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age >= max_age);
        if stale {
            drop(std::fs::remove_file(entry.path()));
        }
    }
}

/// Delete stale fallback pages in the default location. Called when the node
/// starts, so a page is not kept forever when no further link is opened.
pub fn sweep_stale_fallback_pages() {
    if let Some(dir) = fallback_page_dir() {
        sweep_stale_fallback_pages_in(&dir, FALLBACK_PAGE_LIFETIME);
    }
}

#[cfg(target_os = "linux")]
/// Write `contents` to `path` via a temp file in the same directory + rename,
/// so a concurrent reader never sees a partial file.
pub(crate) fn write_atomically(path: &Path, contents: &[u8]) -> Result<()> {
    let dir = path.parent().context("path has no parent")?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)
        .with_context(|| format!("creating a temp file in {}", dir.display()))?;
    std::io::Write::write_all(&mut tmp, contents)?;
    tmp.persist(path)
        .with_context(|| format!("writing {}", path.display()))?;
    Ok(())
}

/// Result of handling one link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandleOutcome {
    OpenedLocal(String),
    /// The node answered but the browser could not be launched.
    OpenFailed(String),
    NodeNotRunning(String),
    Invalid(LinkError),
}

impl HandleOutcome {
    /// A short label for logs, carrying no part of the link.
    #[cfg_attr(not(target_os = "macos"), allow(dead_code))]
    pub fn kind(&self) -> &'static str {
        match self {
            HandleOutcome::OpenedLocal(_) => "opened",
            HandleOutcome::OpenFailed(_) => "browser-launch-failed",
            HandleOutcome::NodeNotRunning(_) => "node-not-running",
            HandleOutcome::Invalid(_) => "invalid-link",
        }
    }
}

/// Handle one link end to end: validate, find the node, open the browser (or
/// the fallback page). `wait` is how long to poll for the node to come up.
pub fn handle_link(link: &str, wait: Duration, config_dir: Option<&Path>) -> HandleOutcome {
    let target = match parse_freenet_link(link) {
        Ok(t) => t,
        Err(e) => {
            if let Err(err) = show_fallback_page(&FallbackPage::InvalidLink) {
                tracing::warn!(error = %err, "could not show the invalid-link page");
            }
            return HandleOutcome::Invalid(e);
        }
    };
    let (address, port) = configured_endpoint(config_dir);
    let addrs = candidate_addrs(address, port);
    let fallback_addr = addrs[0];
    if let Some(addr) = find_answering_addr(&addrs, wait) {
        let local_url = target.local_url(addr);
        match launch(&local_url) {
            Ok(()) => HandleOutcome::OpenedLocal(local_url),
            Err(err) => {
                tracing::warn!(error = %err, "could not open the browser");
                HandleOutcome::OpenFailed(local_url)
            }
        }
    } else {
        let local_url = target.local_url(fallback_addr);
        let page = FallbackPage::NotRunning { port };
        if let Err(err) = show_fallback_page(&page) {
            tracing::warn!(error = %err, "could not show the not-running page");
        }
        HandleOutcome::NodeNotRunning(local_url)
    }
}

// ── CLI ─────────────────────────────────────────────────────────────────────

/// Open a `freenet://` link in your browser, via your local Freenet peer.
///
/// This is what the operating system runs when you click a `freenet://` link
/// (for example the "Open in Freenet" button on freenet.org/open). It opens
/// `http://127.0.0.1:<port>/v1/contract/web/<contract-id>/...` (or `[::1]` /
/// your configured `ws-api-address`) using the endpoint from your Freenet
/// config, once the node answers on its configured address.
#[derive(Args, Debug, Clone)]
pub struct OpenCommand {
    /// The freenet:// link. Exactly one; registered handlers pass it after `--`.
    #[arg(
        value_name = "LINK",
        required = true,
        num_args = 1..,
        allow_hyphen_values = true
    )]
    pub links: Vec<OsString>,
}

/// Pick the single link from the positionals. More than one means the OS
/// launcher split a hostile link into several arguments: refuse all of them.
fn single_link(links: &[OsString]) -> Result<&str> {
    match links {
        [one] => one.to_str().context("the link is not valid UTF-8"),
        _ => bail!(
            "expected exactly one freenet:// link, got {} arguments; refusing",
            links.len()
        ),
    }
}

impl OpenCommand {
    /// `config_dir` is `--config-dir` / `CONFIG_DIR` from the top-level
    /// arguments, if given, so a node with a non-default config is found.
    pub fn run(&self, config_dir: Option<&Path>) -> Result<()> {
        #[cfg(target_os = "windows")]
        detach_from_private_console();

        let link = match single_link(&self.links) {
            Ok(link) => link,
            Err(e) => {
                if let Err(err) = show_fallback_page(&FallbackPage::InvalidLink) {
                    eprintln!("Could not show the invalid-link page: {err:#}");
                }
                eprintln!("{e:#}");
                std::process::exit(EXIT_CODE_INVALID_LINK);
            }
        };
        // A short grace period: a link clicked just after login can arrive
        // while the service is still binding its port. (The macOS in-app
        // handler waits longer, as it may have launched the app itself.)
        match handle_link(link, CLI_NODE_WAIT, config_dir) {
            HandleOutcome::OpenedLocal(_) => Ok(()),
            HandleOutcome::OpenFailed(_) => {
                eprintln!("Freenet is running, but the web browser could not be launched.");
                std::process::exit(1);
            }
            HandleOutcome::NodeNotRunning(_) => {
                // Only the probed endpoint addresses: the link itself can carry
                // secrets in its fragment (e.g. River invites), and stderr from
                // a browser-launched handler usually ends up in the journal.
                let (address, port) = configured_endpoint(config_dir);
                let checked = candidate_addrs(address, port)[0];
                if is_local_ip(checked.ip()) {
                    eprintln!(
                        "Freenet is not running (nothing answered on {checked}). Start it \
                         with `freenet service start`, then open the link again."
                    );
                } else {
                    eprintln!(
                        "Freenet was not contacted: this machine does not have the \
                         configured address {}. Check `ws-api-address` in config.toml.",
                        checked.ip()
                    );
                }
                std::process::exit(1);
            }
            HandleOutcome::Invalid(e) => {
                eprintln!("Refusing to open this link: {e}.");
                std::process::exit(EXIT_CODE_INVALID_LINK);
            }
        }
    }
}

/// A browser-launched handler gets a console window of its own on Windows
/// (freenet.exe is a console program). Release it straight away so it closes;
/// keep it when started from a terminal the user is looking at.
#[cfg(target_os = "windows")]
fn detach_from_private_console() {
    let mut pids = [0u32; 2];
    // SAFETY: the buffer is valid for `pids.len()` u32s.
    let count =
        unsafe { winapi::um::wincon::GetConsoleProcessList(pids.as_mut_ptr(), pids.len() as u32) };
    if count == 1 {
        // SAFETY: FreeConsole has no preconditions.
        unsafe {
            winapi::um::wincon::FreeConsole();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RIVER: &str = "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv";

    #[derive(serde::Deserialize)]
    struct Vectors {
        vectors: Vec<Vector>,
    }
    #[derive(serde::Deserialize)]
    struct Vector {
        raw: String,
        valid: bool,
        local_path: Option<String>,
        note: String,
    }

    /// The shared contract with freenet.org/open (see the module docs).
    #[test]
    fn shared_share_link_vectors() {
        let vectors: Vectors =
            serde_json::from_str(include_str!("../../../tests/data/share-link-vectors.json"))
                .expect("vector file parses");
        assert!(vectors.vectors.len() > 40, "vector file looks truncated");
        let mut valid_seen = 0;
        let mut invalid_seen = 0;
        for v in &vectors.vectors {
            let fragment = parse_share_fragment(&v.raw);
            let link = parse_freenet_link(&format!("freenet://{}", v.raw));
            assert_eq!(fragment, link, "fragment vs link disagree: {}", v.note);
            match (v.valid, fragment) {
                (true, Ok(t)) => {
                    valid_seen += 1;
                    assert_eq!(Some(t.local_path()), v.local_path, "{}", v.note);
                }
                (false, Err(_)) => invalid_seen += 1,
                (want, got) => panic!(
                    "vector {:?} ({}) expected valid={want}, got {got:?}",
                    v.raw, v.note
                ),
            }
        }
        assert!(valid_seen > 10 && invalid_seen > 20);
    }

    #[test]
    fn scheme_is_case_insensitive_and_only_freenet() {
        assert!(parse_freenet_link(&format!("FREENET://{RIVER}/")).is_ok());
        assert!(parse_freenet_link(&format!("Freenet://{RIVER}/")).is_ok());
        for bad in [
            format!("http://{RIVER}/"),
            format!("https://{RIVER}/"),
            format!("freenet:/{RIVER}/"),
            format!("freenet:///{RIVER}/"),
            format!("freenet:{RIVER}//evil/"),
            format!("freenet:{}/", RIVER.to_lowercase()),
            format!("web+freenet://{RIVER}/"),
            "javascript:alert(1)".to_string(),
            "file:///etc/passwd".to_string(),
            "freenet://".to_string(),
            String::new(),
            " freenet://x".to_string(),
        ] {
            assert!(parse_freenet_link(&bad).is_err(), "accepted {bad:?}");
        }
    }

    /// A desktop that lowercases the host must not make the authority form open
    /// a different contract. This id's lowercased form is itself a valid id.
    #[test]
    fn a_lowercased_authority_form_id_is_refused() {
        const ID: &str = "7UHpmVF4VgCDnBYRASZpmftwCn5ezSvrYQqtYYjoXZCK";
        const LOWER: &str = "7uhpmvf4vgcdnbyraszpmftwcn5ezsvryqqtyyjoxzck";
        assert!(
            parse_share_fragment(LOWER).is_ok(),
            "precondition: LOWER is a valid id"
        );
        assert!(parse_freenet_link(&format!("freenet://{ID}/")).is_ok());
        assert_eq!(
            parse_freenet_link(&format!("freenet://{LOWER}/")),
            Err(LinkError::InvalidContractId)
        );
        // The authority-less form has no host to lowercase, so it follows the
        // shared rules exactly.
        assert!(parse_freenet_link(&format!("freenet:{LOWER}/")).is_ok());
    }

    /// The authority-less form (immune to hosts being lowercased) names the
    /// same target as the authority form, and is held to the same rules.
    #[test]
    fn authority_less_form_matches_authority_form() {
        for rest in ["", "/", "/a?b=c#d", "?q", "#store=X", "/%20"] {
            assert_eq!(
                parse_freenet_link(&format!("freenet:{RIVER}{rest}")),
                parse_freenet_link(&format!("freenet://{RIVER}{rest}")),
                "{rest}"
            );
            assert!(parse_freenet_link(&format!("FREENET:{RIVER}{rest}")).is_ok());
        }
        for bad in ["/%2e%2e/x", "/../x", "/a b", "/\" --x \"y"] {
            assert!(
                parse_freenet_link(&format!("freenet:{RIVER}{bad}")).is_err(),
                "{bad}"
            );
        }
    }

    /// The output is always the fixed endpoint prefix plus the validated
    /// input, whatever the input tries.
    #[test]
    fn local_url_uses_fixed_endpoint_prefix() {
        let v4: SocketAddr = "127.0.0.1:7509".parse().unwrap();
        let v4_alt: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        let v6: SocketAddr = "[::1]:7509".parse().unwrap();
        let specific: SocketAddr = "127.0.0.5:7509".parse().unwrap();
        let t = parse_freenet_link(&format!("freenet://{RIVER}/a?b=c#d")).unwrap();
        assert_eq!(
            t.local_url(v4),
            format!("http://127.0.0.1:7509/v1/contract/web/{RIVER}/a?b=c#d")
        );
        assert_eq!(
            t.local_url(v4_alt),
            format!("http://127.0.0.1:12345/v1/contract/web/{RIVER}/a?b=c#d")
        );
        assert_eq!(
            t.local_url(v6),
            format!("http://[::1]:7509/v1/contract/web/{RIVER}/a?b=c#d")
        );
        assert_eq!(
            t.local_url(specific),
            format!("http://127.0.0.5:7509/v1/contract/web/{RIVER}/a?b=c#d")
        );
        // An '@' cannot turn the id into userinfo: it is never in the host position.
        let t = parse_freenet_link(&format!("freenet://{RIVER}/@evil.example")).unwrap();
        assert!(
            t.local_url(v4)
                .starts_with("http://127.0.0.1:7509/v1/contract/web/")
        );
        assert!(
            t.local_url(v6)
                .starts_with("http://[::1]:7509/v1/contract/web/")
        );
        let t = parse_freenet_link(&format!("freenet://{RIVER}#@evil.example:80")).unwrap();
        assert!(
            t.local_url(v6)
                .starts_with("http://[::1]:7509/v1/contract/web/")
        );
    }

    #[test]
    fn malicious_links_are_refused() {
        for bad in [
            // argument injection (Windows %1 substitution, split argv)
            format!("freenet://{RIVER}/\" --config-dir \"/tmp/x"),
            format!("freenet://{RIVER}/ --help"),
            format!("freenet://{RIVER}/\"&calc.exe"),
            format!("freenet://{RIVER}/%0d%0aHeader: x"),
            // traversal to another contract or out of the web prefix
            format!("freenet://{RIVER}/../../v1/contract/web/other/"),
            format!("freenet://{RIVER}/%2e%2e/%2e%2e/"),
            format!("freenet://{RIVER}/a/%2E%2e/"),
            format!("freenet://{RIVER}/.%2E/"),
            // authority confusion
            format!("freenet://{RIVER}//evil.example/"),
            "freenet://evil.example/".to_string(),
            "freenet://127.0.0.1:7509/".to_string(),
            format!("freenet://{}/", RIVER.to_lowercase()),
            // shell metacharacters that are outside the allowed set
            format!("freenet://{RIVER}/`id`"),
            format!("freenet://{RIVER}/a\\b"),
            format!("freenet://{RIVER}/<script>"),
        ] {
            assert!(parse_freenet_link(&bad).is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn extra_positionals_are_refused() {
        let one = vec![OsString::from(format!("freenet://{RIVER}/"))];
        assert!(single_link(&one).is_ok());
        let split = vec![
            OsString::from(format!("freenet://{RIVER}/")),
            OsString::from("--config-dir"),
            OsString::from("/tmp/x"),
        ];
        assert!(single_link(&split).is_err());
        assert!(single_link(&[]).is_err());
    }

    /// Clap sees nothing after `--` as a flag, and a hyphenated value before
    /// it is still a positional (then refused by validation).
    #[test]
    fn clap_keeps_everything_after_double_dash_positional() {
        use clap::Parser;
        #[derive(Parser)]
        struct Cli {
            #[command(flatten)]
            open: OpenCommand,
        }
        let cli = Cli::try_parse_from(["freenet", "--", "--help"]).unwrap();
        assert_eq!(cli.open.links, vec![OsString::from("--help")]);
        let cli = Cli::try_parse_from(["freenet", "--", "a", "--version", "b"]).unwrap();
        assert_eq!(cli.open.links.len(), 3);
        assert!(single_link(&cli.open.links).is_err());
    }

    #[test]
    fn port_comes_from_config_toml() {
        assert_eq!(port_from_config_toml("ws-api-port = 7510\n"), Some(7510));
        assert_eq!(
            port_from_config_toml("mode = \"network\"\nws-api-port = 8000\n"),
            Some(8000)
        );
        assert_eq!(port_from_config_toml("mode = \"network\"\n"), None);
        assert_eq!(port_from_config_toml("ws-api-port = 0\n"), None);
        assert_eq!(port_from_config_toml("ws-api-port = 70000\n"), None);
        assert_eq!(port_from_config_toml("ws-api-port = \"7509\"\n"), None);
        assert_eq!(port_from_config_toml("not toml ["), None);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("config.toml"), "ws-api-port = 7777\n").unwrap();
        assert_eq!(configured_port(Some(dir.path())), 7777);
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(configured_port(Some(empty.path())), DEFAULT_PORT);
    }

    /// #6779: `freenet local` keeps its config in `local/`. With no shared
    /// file (only `freenet local` has run) its port is used; with one, the
    /// service's port wins even when the shared file names no port.
    #[test]
    fn configured_port_reads_the_local_file_only_without_a_shared_one() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path().join(freenet::config::LOCAL_CONFIG_SUBDIR);
        std::fs::create_dir_all(&local).unwrap();
        std::fs::write(local.join("config.toml"), "ws-api-port = 7510\n").unwrap();
        assert_eq!(configured_port(Some(dir.path())), 7510);

        std::fs::write(dir.path().join("config.toml"), "mode = \"network\"\n").unwrap();
        assert_eq!(configured_port(Some(dir.path())), DEFAULT_PORT);

        // A shared file an older `freenet local` left behind is not the
        // service's: the local node's current port wins.
        std::fs::write(
            dir.path().join("config.toml"),
            "mode = \"local\"\nws-api-port = 7600\n",
        )
        .unwrap();
        assert_eq!(configured_port(Some(dir.path())), 7510);

        // That leftover file before any upgraded `freenet local` has run (no
        // `local/` yet): its own port is the one in use.
        let upgraded = tempfile::tempdir().unwrap();
        std::fs::write(
            upgraded.path().join("config.toml"),
            "mode = \"local\"\nws-api-port = 7600\n",
        )
        .unwrap();
        assert_eq!(configured_port(Some(upgraded.path())), 7600);
    }

    #[test]
    fn fallback_pages_escape_and_carry_no_link_text() {
        let page = render_fallback_page(&FallbackPage::NotRunning { port: 7509 });
        assert!(page.contains("Freenet isn't running"));
        assert!(page.contains("port 7509"));
        assert!(
            !page.contains("href=\"http://127.0.0.1"),
            "the page must not carry the link"
        );
        let invalid = render_fallback_page(&FallbackPage::InvalidLink);
        assert!(invalid.contains("isn't valid"));
        assert!(!invalid.contains("127.0.0.1"));
    }

    #[test]
    fn a_page_whose_launch_fails_is_removed() {
        let dir = tempfile::tempdir().unwrap();
        let result =
            write_and_open_fallback_page(&FallbackPage::NotRunning { port: 1 }, dir.path(), |p| {
                assert!(Path::new(p).exists(), "the page exists while being opened");
                bail!("no browser")
            });
        assert!(result.is_err());
        assert_eq!(
            std::fs::read_dir(dir.path()).unwrap().count(),
            0,
            "page left behind"
        );

        let mut opened = String::new();
        write_and_open_fallback_page(&FallbackPage::InvalidLink, dir.path(), |p| {
            opened = p.to_string();
            Ok(())
        })
        .unwrap();
        assert!(
            Path::new(&opened).exists(),
            "a page that opened is kept for the browser"
        );
    }

    #[test]
    fn stale_fallback_pages_are_swept_and_fresh_ones_kept() {
        let dir = tempfile::tempdir().unwrap();
        let page = dir.path().join("open-link-abc.html");
        let other = dir.path().join("unrelated.html");
        std::fs::write(&page, "x").unwrap();
        std::fs::write(&other, "x").unwrap();
        sweep_stale_fallback_pages_in(dir.path(), Duration::from_secs(3600));
        assert!(page.exists(), "a fresh page was swept");
        sweep_stale_fallback_pages_in(dir.path(), Duration::ZERO);
        assert!(!page.exists(), "a stale page was kept");
        assert!(other.exists(), "an unrelated file was swept");
    }

    #[test]
    fn address_comes_from_config_toml() {
        assert_eq!(
            address_from_config_toml("ws-api-address = \"::1\"\n"),
            Some(IpAddr::V6(Ipv6Addr::LOCALHOST))
        );
        assert_eq!(
            address_from_config_toml("ws-api-address = \"127.0.0.1\"\n"),
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST))
        );
        assert_eq!(
            address_from_config_toml("ws-api-address = \" 127.0.0.5 \"\n"),
            Some("127.0.0.5".parse().unwrap())
        );
        assert_eq!(
            address_from_config_toml("ws-api-address = \"not-an-ip\"\n"),
            None
        );
        assert_eq!(address_from_config_toml("ws-api-address = 123\n"), None);
        assert_eq!(address_from_config_toml("ws-api-port = 7509\n"), None);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("config.toml"),
            "ws-api-address = \"127.0.0.1\"\nws-api-port = 8123\n",
        )
        .unwrap();
        assert_eq!(
            configured_endpoint(Some(dir.path())),
            (IpAddr::V4(Ipv4Addr::LOCALHOST), 8123)
        );
        let empty = tempfile::tempdir().unwrap();
        assert_eq!(
            configured_endpoint(Some(empty.path())),
            (DEFAULT_ADDRESS, DEFAULT_PORT)
        );
    }

    #[test]
    fn candidate_addrs_lists_the_primary_first() {
        let v6_lo: SocketAddr = "[::1]:7509".parse().unwrap();
        let v4_lo: SocketAddr = "127.0.0.1:7509".parse().unwrap();

        assert_eq!(
            candidate_addrs(IpAddr::V6(Ipv6Addr::LOCALHOST), 7509),
            vec![v6_lo, v4_lo]
        );
        assert_eq!(
            candidate_addrs(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 7509),
            vec![v6_lo, v4_lo]
        );
        assert_eq!(
            candidate_addrs(IpAddr::V4(Ipv4Addr::LOCALHOST), 7509),
            vec![v4_lo, v6_lo]
        );
        assert_eq!(
            candidate_addrs(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 7509),
            vec![v4_lo, v6_lo]
        );
        let specific_v4: IpAddr = "127.0.0.5".parse().unwrap();
        assert_eq!(
            candidate_addrs(specific_v4, 7509),
            vec![SocketAddr::new(specific_v4, 7509)]
        );
        let specific_v6: IpAddr = "fd00::1".parse().unwrap();
        assert_eq!(
            candidate_addrs(specific_v6, 7509),
            vec![SocketAddr::new(specific_v6, 7509)]
        );
    }

    #[test]
    fn is_local_ip_rejects_an_address_this_machine_does_not_hold() {
        assert!(is_local_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        // TEST-NET-1 (RFC 5737) is never assigned to an interface.
        assert!(!is_local_ip(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1))));
    }

    #[test]
    fn an_address_this_machine_does_not_hold_is_never_probed() {
        let addr: SocketAddr = "192.0.2.1:7509".parse().unwrap();
        let found =
            find_answering_addr_with(&[addr], Duration::ZERO, |_| false, |a| panic!("probed {a}"));
        assert_eq!(found, None);
    }

    #[test]
    fn select_answering_addr_requires_the_primary() {
        use FreenetVersionMatch::{Legacy, NoMatch, Verified};
        let v6: SocketAddr = "[::1]:7509".parse().unwrap();
        let v4: SocketAddr = "127.0.0.1:7509".parse().unwrap();
        let id = |n| Verified { instance: Some(n) };
        let none = Verified { instance: None };
        let pick = |on_v6: FreenetVersionMatch, on_v4: FreenetVersionMatch| {
            select_answering_addr_with(&[v6, v4], |a| if a == v6 { on_v6 } else { on_v4 })
        };

        // The same node on both: IPv4.
        assert_eq!(pick(id(1), id(1)), Some(v4));
        // Anything not proven to be the same node loses to the primary.
        for on_v4 in [id(2), none, Legacy, NoMatch] {
            assert_eq!(pick(id(1), on_v4), Some(v6), "{on_v4:?}");
        }
        assert_eq!(pick(none, none), Some(v6));
        assert_eq!(pick(Legacy, id(2)), Some(v6));
        // A silent primary is never replaced by the companion.
        for on_v4 in [id(1), none, Legacy, NoMatch] {
            assert_eq!(pick(NoMatch, on_v4), None, "{on_v4:?}");
        }
        // An IPv4 primary is used as is.
        assert_eq!(select_answering_addr_with(&[v4, v6], |_| id(1)), Some(v4));
    }

    #[test]
    fn a_listener_that_is_not_freenet_is_not_the_node() {
        // Something listening that does not answer like Freenet.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            use std::io::{Read, Write};
            if let Ok((mut conn, _)) = listener.accept() {
                let mut buf = [0u8; 1024];
                drop(conn.read(&mut buf));
                drop(conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi"));
            }
        });
        assert_eq!(probe_version_on(addr), FreenetVersionMatch::NoMatch);
        server.join().unwrap();
    }

    #[test]
    fn probe_version_on_does_not_hang_on_keepalive_non_freenet_server() {
        for reply in [
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi".as_slice(),
            b"HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nnot found".as_slice(),
            b"SSH-2.0-OpenSSH_9.6\r\n".as_slice(),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            let server = std::thread::spawn(move || {
                use std::io::{Read, Write};
                if let Ok((mut conn, _)) = listener.accept() {
                    let mut buf = [0u8; 1024];
                    drop(conn.read(&mut buf));
                    drop(conn.write_all(reply));
                    // Hold the socket open until the probe returns.
                    done_rx.recv().ok();
                }
            });
            let start = Instant::now();
            let result = probe_version_on(addr);
            let elapsed = start.elapsed();
            done_tx.send(()).ok();
            server.join().unwrap();
            assert_eq!(result, FreenetVersionMatch::NoMatch);
            assert!(
                elapsed < Duration::from_millis(500),
                "keep-alive non-Freenet response stalled probe for {elapsed:?}"
            );
        }
    }

    #[test]
    fn probe_version_on_enforces_overall_deadline_against_trickle_listener() {
        use std::io::Write;
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_srv = Arc::clone(&stop);
        let server = std::thread::spawn(move || {
            if let Ok((mut conn, _)) = listener.accept() {
                drop(conn.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 500\r\n\r\n"));
                while !stop_srv.load(Ordering::Relaxed) {
                    if conn.write_all(b"X").is_err() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
            }
        });

        let start = Instant::now();
        let result = probe_version_on_with_timeout(addr, Duration::from_millis(150));
        let elapsed = start.elapsed();

        stop.store(true, Ordering::Relaxed);
        server.join().unwrap();
        assert_eq!(result, FreenetVersionMatch::NoMatch);
        assert!(
            elapsed < Duration::from_millis(1000),
            "overall deadline must bound trickle reads, took {elapsed:?}"
        );
    }

    #[test]
    fn a_listener_answering_like_freenet_is_the_node() {
        let mut addrs = vec![std::net::SocketAddr::from(([127, 0, 0, 1], 0))];
        if std::net::TcpListener::bind((Ipv6Addr::LOCALHOST, 0)).is_ok() {
            addrs.push(std::net::SocketAddr::from((Ipv6Addr::LOCALHOST, 0)));
        }
        for bind_addr in addrs {
            let listener = std::net::TcpListener::bind(bind_addr).unwrap();
            let addr = listener.local_addr().unwrap();
            let server = std::thread::spawn(move || {
                use std::io::{Read, Write};
                if let Ok((mut conn, _)) = listener.accept() {
                    let mut buf = [0u8; 1024];
                    let n = conn.read(&mut buf).unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    assert!(req.starts_with("GET /v1/version "));
                    assert!(req.contains(&format!("Host: {addr}\r\n")));
                    drop(conn.write_all(
                        b"HTTP/1.1 200 OK\r\nx-freenet-node: true\r\ncontent-type: application/json\r\nContent-Length: 21\r\n\r\n{\"version\":\"0.2.139\"}",
                    ));
                }
            });
            assert_eq!(
                probe_version_on(addr),
                FreenetVersionMatch::Verified { instance: None }
            );
            server.join().unwrap();
        }
    }

    #[test]
    fn version_response_check() {
        let ok =
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\r\n{\"version\":\"0.2.139\"}";
        assert!(looks_like_freenet_version_response(ok));
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 404 Not Found\r\n\r\n{\"version\":\"x\"}"
        ));
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 200 OK\r\n\r\n<html>"
        ));
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 200 OK\r\n\r\n{\"version\":1}"
        ));
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 200 OK\r\n\r\n{\"version\":\"\"}"
        ));
        assert!(!looks_like_freenet_version_response("garbage"));
        // Reject non-200 status codes that merely start with "200"
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 2000 Weird\r\n\r\n{\"version\":\"0.2.139\"}"
        ));
        // Reject incomplete Content-Length body even if prefix parses as JSON
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 200 OK\r\nContent-Length: 50\r\n\r\n{\"version\":\"0.2.139\"}"
        ));
        // Accept complete chunked transfer encoding
        assert!(looks_like_freenet_version_response(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n15\r\n{\"version\":\"0.2.139\"}\r\n0\r\n\r\n"
        ));
        // Reject incomplete chunked body (missing terminating 0-chunk)
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n15\r\n{\"version\":\"0.2.139\"}\r\n"
        ));
        // Hostile / huge chunk sizes must return None without overflowing `size + 2`.
        assert_eq!(
            decode_complete_chunked_body("FFFFFFFFFFFFFFFF\r\nfoo\r\n"),
            None
        );
        assert_eq!(
            decode_complete_chunked_body("FFFFFFFFFFFFFFFE\r\nfoo\r\n"),
            None
        );
        assert_eq!(decode_complete_chunked_body("nothex\r\nfoo\r\n"), None);
        // Invalid or conflicting Content-Length must be classified as Invalid, not CloseDelimited.
        assert_eq!(
            http_body_framing("HTTP/1.1 200 OK\r\nContent-Length: nope"),
            HttpBodyFraming::Invalid
        );
        assert_eq!(
            http_body_framing("HTTP/1.1 200 OK\r\nContent-Length: 10\r\nContent-Length: 20"),
            HttpBodyFraming::Invalid
        );
        assert!(!looks_like_freenet_version_response(
            "HTTP/1.1 200 OK\r\nContent-Length: nope\r\n\r\n{\"version\":\"0.2.139\"}"
        ));
        // Close-delimited responses are only complete at EOF (never accept a JSON prefix mid-stream).
        assert_eq!(
            classify_freenet_version_response(ok, false),
            FreenetVersionMatch::NoMatch
        );
        assert_eq!(
            classify_freenet_version_response(ok, true),
            FreenetVersionMatch::Legacy
        );
        // Product-specific identity header upgrades match to Verified even mid-stream when framed.
        let verified = "HTTP/1.1 200 OK\r\nx-freenet-node: true\r\nContent-Length: 21\r\n\r\n{\"version\":\"0.2.139\"}";
        assert_eq!(
            classify_freenet_version_response(verified, false),
            FreenetVersionMatch::Verified { instance: None }
        );
    }

    /// The macOS in-app handler waits for a node LaunchServices just started:
    /// polling must keep trying until the probe succeeds.
    #[test]
    fn polling_keeps_trying_until_the_node_answers() {
        let mut calls = 0;
        assert_eq!(
            poll_until_some(Duration::from_secs(5), Duration::from_millis(1), || {
                calls += 1;
                (calls == 3).then_some(calls)
            }),
            Some(3)
        );
        assert_eq!(calls, 3);
        let mut calls = 0;
        assert_eq!(
            poll_until_some(Duration::ZERO, Duration::from_millis(1), || {
                calls += 1;
                Option::<u16>::None
            }),
            None
        );
        assert_eq!(calls, 1, "at least, and with no wait exactly, one attempt");
    }
}
