//! Custom domains for the hosted web proxy.
//!
//! A domain owner points a hostname at a node that serves custom domains and
//! names the web-container contract it should show:
//!
//! ```text
//! www.example.com.            CNAME  try.freenet.org.
//! _freenet.www.example.com.   TXT    "contract=<base58 contract instance id>"
//! ```
//!
//! The node then serves that contract at `https://www.example.com/` with clean
//! paths (`/about` instead of `/v1/contract/web/<id>/about`). Requests are
//! rewritten internally into the existing `/v1/contract/web/<id>/...` handlers,
//! so the shell page, sandboxed iframe, WebSocket bridge, token issuance and
//! every existing guard run unchanged. The feature is off unless the operator
//! configures `custom-domain-targets`; with it off, this module is not in the
//! request path at all.
//!
//! # DNS convention
//!
//! * Record `_freenet.<hostname>`, type TXT. Each record's character-strings
//!   are concatenated, then split on ASCII whitespace into `key=value` tokens.
//!   Keys are case-insensitive; unknown keys and records with no `contract=`
//!   token are ignored.
//! * `contract=<id>` is a base58 contract instance id that decodes to exactly
//!   32 bytes. More than one distinct id across all records is ambiguous and
//!   the mapping is invalid.
//! * The hostname must resolve (A/AAAA, following CNAMEs) to at least one
//!   address that a configured target hostname also resolves to.
//! * Mappings are cached for the DNS TTL clamped to [30 s, 1 h]. A definite
//!   failure is cached for 60 s, a transient one (timeout, SERVFAIL) for 15 s.
//!
//! # Security model
//!
//! * **A custom domain is its own browser origin, controlled by its owner.**
//!   Its visitors trust the domain owner exactly as on the ordinary web: the
//!   owner can repoint DNS at any time and run their own JavaScript on that
//!   origin, which can read that origin's `localStorage` (including the hosted
//!   per-user token for identities created on that domain). The owner gains
//!   nothing on the public host or on any other domain, because user tokens are
//!   per origin and a custom host can reach only its own mapped contract. DNS
//!   rebinding reduces to the same case.
//! * **One contract per custom origin.** On a custom host, a
//!   `/v{1,2}/contract/web/<id>/` path for any id other than the mapped one is
//!   answered 404 and never routed, so another app can never run under this
//!   origin's user token. Everything that is not a reserved path is rewritten
//!   into the mapped contract's path space, so dashboard and other node routes
//!   are unreachable. The reserved paths are exactly those the public host's
//!   reverse proxy exposes (WebSocket API, permission prompts, version, hosted
//!   export/migrate, the notification service worker).
//! * **Changing the mapped contract** runs the new contract's shell under the
//!   same origin and user token. That is the same position as the public host
//!   today, where every contract shares one origin; apps stay inside the
//!   opaque-origin sandbox and delegate access stays per app identity.
//! * **Host trust has one chokepoint.** A verified custom host is accepted by
//!   [`crate::client_events::websocket::is_allowed_host`] (via
//!   [`AllowedHosts`]), which every Host-trust decision already funnels
//!   through: the shell page, the WebSocket Origin check, permission prompts,
//!   import/export. It gets exactly the trust an `allowed-host` entry has and
//!   nothing more. Trust is never derived from `X-Forwarded-Host`.
//! * **Host header spoofing** exposes only public DNS and public contract
//!   content: the mapping comes from DNS, not from the request.
//! * **Resource exhaustion.** Hostnames are validated syntactically before any
//!   DNS query; the caches are bounded; concurrent lookups for one name share a
//!   single query; cold lookups take a permit from a small global semaphore and
//!   fail fast (no queueing) when none is free; each lookup has a timeout; and
//!   failures are negatively cached. The reverse proxy adds per-IP rate limits
//!   and certificate issuance is gated by the `ask` endpoint below.
//! * **The `ask` endpoint** (`/v1/hosted/custom-domains/authorize`) is
//!   answered only to a loopback TCP peer, with an IP-literal or `localhost`
//!   Host and no `X-Forwarded-*` / `Forwarded` headers: the reverse proxy's own
//!   `ask` request has none of those, and anything it proxies on behalf of a
//!   browser carries them. On a custom host the path is rewritten into contract
//!   space like any other.
//! * **Rewriting never bypasses path guards.** A rewritten request is handled
//!   by the same routes as a direct one, so `sanitize_shell_sub_path`, the
//!   traversal checks and the sandbox CSP all still apply.
//! * **The verification page** (`/v{1,2}/hosted/domains`, and its JSON
//!   `/check`) is served only on the node's own static hosts, GET/HEAD only.
//!   It validates the name before any lookup, shares the lookup semaphore and
//!   coalescing, and renders results client-side with `textContent`; nothing
//!   from the request is put into its HTML. See [`page`].
//!
//! # Known limitation
//!
//! The notification service worker (`notify_sw.js`) finds an app's open tab by
//! its `/v1/contract/web/<id>/` prefix. A custom domain's address bar shows
//! clean paths, so clicking a notification there opens the app in a new window
//! instead of focusing the existing tab, and the room tag in the notification
//! is not used to select the room. Nothing leaks between tabs or origins.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use freenet_stdlib::prelude::ContractInstanceId;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use tokio::sync::Semaphore;
// `tokio::time::Instant`, not `TimeSource`: this state lives only in the client
// API's HTTP layer, which the simulation harness does not drive, and tokio's
// clock is what the tests pause and advance (see code-style.md's exception for
// the client API HTTP layer).
use tokio::time::Instant;

/// Shortest time a verified mapping is cached, whatever the DNS TTL says.
pub(crate) const MIN_POSITIVE_TTL: Duration = Duration::from_secs(30);
/// Longest time a verified mapping is cached, whatever the DNS TTL says.
pub(crate) const MAX_POSITIVE_TTL: Duration = Duration::from_secs(3600);
/// How long a definite "not set up" answer is cached.
pub(crate) const DEFINITE_NEGATIVE_TTL: Duration = Duration::from_secs(60);
/// How long a transient failure (timeout, SERVFAIL) is cached.
pub(crate) const TRANSIENT_NEGATIVE_TTL: Duration = Duration::from_secs(15);
/// Maximum entries in each of the positive and negative caches.
const MAX_CACHE_ENTRIES: u64 = 10_000;
/// Maximum concurrent cold lookups across all names.
pub(crate) const MAX_CONCURRENT_LOOKUPS: usize = 32;
/// Upper bound on one complete lookup (TXT + addresses + targets).
pub(crate) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Caddy `ask` endpoint. Answered only to the local reverse proxy.
pub(crate) const AUTHORIZE_PATH: &str = "/v1/hosted/custom-domains/authorize";
/// The DNS label under which the TXT mapping lives.
const TXT_LABEL: &str = "_freenet";

// ---------------------------------------------------------------------------
// DNS abstraction
// ---------------------------------------------------------------------------

/// One DNS answer and how long it may be cached.
#[derive(Debug, Clone)]
pub(crate) struct DnsAnswer<T> {
    pub(crate) data: T,
    pub(crate) ttl: Duration,
}

/// Why a DNS query produced no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DnsError {
    /// NXDOMAIN or no records of the requested type: a definite answer.
    NotFound,
    /// Timeout, SERVFAIL, network error: may succeed on retry.
    Transient(String),
}

/// The DNS queries this module needs, behind a trait so tests use a mock.
pub(crate) trait DnsResolver: Send + Sync + 'static {
    /// TXT records for `name`. Each returned record is the concatenation of
    /// its character-strings.
    fn lookup_txt(
        &self,
        name: String,
    ) -> BoxFuture<'static, Result<DnsAnswer<Vec<Vec<u8>>>, DnsError>>;
    /// A and AAAA addresses for `name`, following CNAMEs.
    fn lookup_ip(
        &self,
        name: String,
    ) -> BoxFuture<'static, Result<DnsAnswer<Vec<IpAddr>>, DnsError>>;
}

/// Production resolver: hickory with the system configuration.
pub(crate) struct HickoryDns(Arc<hickory_resolver::TokioResolver>);

impl HickoryDns {
    pub(crate) fn from_system_config() -> Result<Self, String> {
        let mut builder = hickory_resolver::TokioResolver::builder_tokio()
            .map_err(|e| format!("reading system DNS configuration: {e}"))?;
        // Our own cache holds the negative answer for at most a minute; do not
        // let hickory hold it longer (an SOA minimum can be hours), or a
        // customer who fixes DNS stays rejected long after we would retry.
        builder.options_mut().negative_max_ttl = Some(DEFINITE_NEGATIVE_TTL);
        let resolver = builder
            .build()
            .map_err(|e| format!("building DNS resolver: {e}"))?;
        Ok(Self(Arc::new(resolver)))
    }
}

fn fqdn(name: &str) -> String {
    // A trailing dot makes it a single absolute query, never a search-list walk.
    format!("{name}.")
}

fn classify_hickory_error(e: &hickory_resolver::net::NetError) -> DnsError {
    if e.is_no_records_found() || e.is_nx_domain() {
        DnsError::NotFound
    } else {
        DnsError::Transient(e.to_string())
    }
}

impl DnsResolver for HickoryDns {
    fn lookup_txt(
        &self,
        name: String,
    ) -> BoxFuture<'static, Result<DnsAnswer<Vec<Vec<u8>>>, DnsError>> {
        let resolver = self.0.clone();
        async move {
            match resolver.txt_lookup(fqdn(&name)).await {
                Ok(lookup) => {
                    let ttl = lookup
                        .valid_until()
                        .saturating_duration_since(std::time::Instant::now());
                    let data = lookup
                        .answers()
                        .iter()
                        // Other record types (a CNAME in the chain) are skipped.
                        .filter_map(|record| {
                            if let hickory_resolver::proto::rr::RData::TXT(txt) = &record.data {
                                Some(
                                    txt.txt_data
                                        .iter()
                                        .flat_map(|s| s.iter().copied())
                                        .collect::<Vec<u8>>(),
                                )
                            } else {
                                None
                            }
                        })
                        .collect::<Vec<_>>();
                    if data.is_empty() {
                        Err(DnsError::NotFound)
                    } else {
                        Ok(DnsAnswer { data, ttl })
                    }
                }
                Err(e) => Err(classify_hickory_error(&e)),
            }
        }
        .boxed()
    }

    fn lookup_ip(
        &self,
        name: String,
    ) -> BoxFuture<'static, Result<DnsAnswer<Vec<IpAddr>>, DnsError>> {
        let resolver = self.0.clone();
        async move {
            match resolver.lookup_ip(fqdn(&name)).await {
                Ok(lookup) => {
                    let ttl = lookup
                        .valid_until()
                        .saturating_duration_since(std::time::Instant::now());
                    let data = lookup.iter().collect::<Vec<_>>();
                    if data.is_empty() {
                        Err(DnsError::NotFound)
                    } else {
                        Ok(DnsAnswer { data, ttl })
                    }
                }
                Err(e) => Err(classify_hickory_error(&e)),
            }
        }
        .boxed()
    }
}

// ---------------------------------------------------------------------------
// Hostname validation and TXT parsing
// ---------------------------------------------------------------------------

/// Normalize a `Host` header value or user-typed domain to a lowercase
/// hostname, or say why it can never be a custom domain.
///
/// Strips one trailing dot and a `:443` / `:80` port. Requires LDH labels of
/// 1-63 characters (no leading/trailing hyphen), at least two labels, at most
/// 253 characters, a non-numeric top label (so no IPv4 literal), and refuses
/// `localhost` and `*.localhost`. Any other port, brackets (IPv6) or other
/// characters are refused. Runs before any DNS query.
pub(crate) fn normalize_hostname(raw: &str) -> Result<String, &'static str> {
    let mut host = raw.trim().to_ascii_lowercase();
    if let Some(stripped) = host
        .strip_suffix(":443")
        .or_else(|| host.strip_suffix(":80"))
    {
        host = stripped.to_string();
    }
    if host.contains(':') {
        return Err("hostname must not carry a port other than 443 or 80");
    }
    if let Some(stripped) = host.strip_suffix('.') {
        host = stripped.to_string();
    }
    if host.is_empty() {
        return Err("hostname is empty");
    }
    if host.len() > 253 {
        return Err("hostname is longer than 253 characters");
    }
    let labels: Vec<&str> = host.split('.').collect();
    if labels.len() < 2 {
        return Err("hostname must have at least two labels");
    }
    for label in &labels {
        if label.is_empty() || label.len() > 63 {
            return Err("hostname label must be 1-63 characters");
        }
        if !label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err("hostname may contain only letters, digits, hyphens and dots");
        }
        if label.starts_with('-') || label.ends_with('-') {
            return Err("hostname label must not start or end with a hyphen");
        }
    }
    let top = labels[labels.len() - 1];
    if top.bytes().all(|b| b.is_ascii_digit()) {
        return Err("an IP address is not a custom domain");
    }
    if top == "localhost" {
        return Err("localhost is not a custom domain");
    }
    Ok(host)
}

/// Why a set of TXT records does not name exactly one contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TxtError {
    /// No record carries a `contract=` token.
    NoContract,
    /// A `contract=` value is not base58 for exactly 32 bytes.
    InvalidContract(String),
    /// More than one distinct contract id across the records.
    Ambiguous(Vec<String>),
}

impl std::fmt::Display for TxtError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TxtError::NoContract => write!(f, "no TXT record contains a contract= entry"),
            TxtError::InvalidContract(v) => {
                write!(
                    f,
                    "contract={v} is not a valid contract id (base58, 32 bytes)"
                )
            }
            TxtError::Ambiguous(ids) => write!(
                f,
                "TXT records name more than one contract ({}); exactly one is allowed",
                ids.join(", ")
            ),
        }
    }
}

/// Parse a base58 contract instance id that decodes to exactly 32 bytes.
///
/// Stricter than `ContractInstanceId::from_base58`, which accepts a short
/// string and zero-pads it: a DNS record must name one id, not a family.
fn parse_contract_id(value: &str) -> Option<ContractInstanceId> {
    let bytes = bs58::decode(value)
        .with_alphabet(bs58::Alphabet::BITCOIN)
        .into_vec()
        .ok()?;
    let arr: [u8; 32] = bytes.try_into().ok()?;
    let id = ContractInstanceId::new(arr);
    // Reject non-canonical spellings so the id is the same string everywhere.
    (id.encode() == value).then_some(id)
}

/// Extract the single contract id named by a set of `_freenet` TXT records.
pub(crate) fn parse_txt_records(records: &[Vec<u8>]) -> Result<ContractInstanceId, TxtError> {
    let mut found: Vec<ContractInstanceId> = Vec::new();
    for record in records {
        for token in record
            .split(|b| b.is_ascii_whitespace())
            .filter(|t| !t.is_empty())
        {
            let Some(eq) = token.iter().position(|b| *b == b'=') else {
                continue;
            };
            let (key, value) = (&token[..eq], &token[eq + 1..]);
            if !key.eq_ignore_ascii_case(b"contract") {
                continue;
            }
            let value_str = String::from_utf8_lossy(value).into_owned();
            let id = std::str::from_utf8(value)
                .ok()
                .and_then(parse_contract_id)
                .ok_or(TxtError::InvalidContract(value_str))?;
            if !found.contains(&id) {
                found.push(id);
            }
        }
    }
    match found.len() {
        0 => Err(TxtError::NoContract),
        1 => Ok(found[0]),
        _ => Err(TxtError::Ambiguous(
            found.iter().map(|id| id.to_string()).collect(),
        )),
    }
}

// ---------------------------------------------------------------------------
// Resolver with caches
// ---------------------------------------------------------------------------

/// The outcome of resolving a custom domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Verified: serve this contract.
    Verified(ContractInstanceId),
    /// Definitely not set up (missing/invalid TXT, not pointing at us).
    Rejected(String),
    /// Could not decide (timeout, SERVFAIL, lookup capacity exhausted).
    Transient(String),
}

/// Outcome of the TXT check, for the verification page to pick a fix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TxtStatus {
    /// Not looked up (invalid hostname, or no lookup capacity).
    NotChecked,
    Ok,
    /// No TXT record at `_freenet.<host>`.
    Missing,
    /// TXT records exist but none has a `contract=` token.
    NoContract,
    /// A `contract=` value is not a contract id.
    Invalid,
    /// More than one contract id is named.
    Ambiguous,
    /// The lookup failed (timeout, SERVFAIL); retrying may help.
    LookupFailed,
}

/// Outcome of the "points at this service" check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PointsStatus {
    NotChecked,
    Ok,
    /// The hostname has no A or AAAA records.
    NoAddresses,
    /// Its addresses are not this service's.
    Elsewhere,
    /// The hostname's lookup failed; retrying may help.
    LookupFailed,
    /// This service's own target did not resolve (not the domain's fault).
    TargetUnavailable,
}

/// Structured result of checking a domain, for the verification page.
#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct DomainDiagnosis {
    /// The domain as given.
    pub domain: String,
    /// Normalized hostname, when the input is a valid hostname.
    pub hostname: Option<String>,
    pub hostname_valid: bool,
    pub hostname_error: Option<String>,
    /// `_freenet.<hostname>`.
    pub txt_name: Option<String>,
    /// TXT records found (lossy UTF-8), each with its strings concatenated.
    pub txt_records: Vec<String>,
    pub txt_found: bool,
    /// Lookup failure, or why the records do not name exactly one contract.
    pub txt_error: Option<String>,
    pub txt_status: TxtStatus,
    /// The mapped contract id, when the TXT records parse.
    pub contract: Option<String>,
    /// Every contract id named, when they conflict.
    pub ambiguous_contracts: Vec<String>,
    pub host_addresses: Vec<IpAddr>,
    pub host_lookup_error: Option<String>,
    pub target_hosts: Vec<String>,
    pub target_addresses: Vec<IpAddr>,
    pub target_lookup_error: Option<String>,
    /// The hostname shares at least one address with a target.
    pub points_at_us: bool,
    pub points_status: PointsStatus,
    pub verified: bool,
    /// The failure may go away on retry (timeout, SERVFAIL, busy).
    pub transient: bool,
    /// How long this result is cached.
    pub cache_ttl_secs: u64,
    /// One-line human summary of the verdict.
    pub summary: String,
}

impl DomainDiagnosis {
    fn new(domain: &str, targets: &[String]) -> Self {
        Self {
            domain: domain.to_string(),
            hostname: None,
            hostname_valid: false,
            hostname_error: None,
            txt_name: None,
            txt_records: Vec::new(),
            txt_found: false,
            txt_error: None,
            txt_status: TxtStatus::NotChecked,
            contract: None,
            ambiguous_contracts: Vec::new(),
            host_addresses: Vec::new(),
            host_lookup_error: None,
            target_hosts: targets.to_vec(),
            target_addresses: Vec::new(),
            target_lookup_error: None,
            points_at_us: false,
            points_status: PointsStatus::NotChecked,
            verified: false,
            transient: false,
            cache_ttl_secs: 0,
            summary: String::new(),
        }
    }

    fn finish(mut self, verdict: &Verdict, ttl: Duration) -> Self {
        self.cache_ttl_secs = ttl.as_secs();
        match verdict {
            Verdict::Verified(id) => {
                self.verified = true;
                self.summary = format!("verified: serves contract {id}");
            }
            Verdict::Rejected(why) => self.summary = why.clone(),
            Verdict::Transient(why) => {
                self.transient = true;
                self.summary = why.clone();
            }
        }
        self
    }
}

#[derive(Debug)]
struct CachedEntry {
    verdict: Verdict,
    expires_at: Instant,
    ttl: Duration,
}

/// moka expiry that drops an entry shortly after our own `expires_at`. Our
/// reads check `expires_at` themselves (against tokio's clock, so tests can
/// advance it); this only reclaims memory.
struct EntryExpiry;

impl moka::Expiry<String, Arc<CachedEntry>> for EntryExpiry {
    fn expire_after_create(
        &self,
        _key: &String,
        value: &Arc<CachedEntry>,
        _created_at: std::time::Instant,
    ) -> Option<Duration> {
        Some(value.ttl)
    }

    fn expire_after_update(
        &self,
        _key: &String,
        value: &Arc<CachedEntry>,
        _updated_at: std::time::Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        Some(value.ttl)
    }
}

fn new_cache() -> moka::sync::Cache<String, Arc<CachedEntry>> {
    moka::sync::Cache::builder()
        .max_capacity(MAX_CACHE_ENTRIES)
        .expire_after(EntryExpiry)
        .build()
}

/// Result of one uncached lookup.
#[derive(Debug, Clone)]
pub(crate) struct LookupReport {
    pub(crate) verdict: Verdict,
    pub(crate) ttl: Duration,
    pub(crate) diagnosis: DomainDiagnosis,
    /// Whether this result may be cached. False for "no lookup capacity",
    /// which says nothing about the domain.
    cacheable: bool,
}

struct TargetAddrs {
    addrs: HashSet<IpAddr>,
    expires_at: Instant,
    /// Targets that did not resolve while others did.
    error: Option<String>,
}

type SharedLookup = Shared<BoxFuture<'static, Arc<LookupReport>>>;

/// What a request is on a custom domain: the rewritten handlers read this to
/// render the shell in clean-URL mode.
#[derive(Debug, Clone)]
pub(crate) struct CustomDomainRequest {
    /// Normalized custom hostname.
    pub host: String,
    /// The contract this hostname maps to.
    pub contract: ContractInstanceId,
    /// `https://<first target>`, used for links to other contracts.
    pub public_origin: Arc<str>,
}

/// Resolves and caches custom-domain mappings.
pub(crate) struct CustomDomains {
    targets: Vec<String>,
    public_origin: Arc<str>,
    /// Hostnames that are never custom domains: the static allowed hosts and
    /// the targets, normalized.
    excluded: HashSet<String>,
    /// The static allowlist as given (lowercase, with and without port), for
    /// the exact-match pass-through the Host checks already use.
    static_hosts: Arc<HashSet<String>>,
    dns: Arc<dyn DnsResolver>,
    positive: moka::sync::Cache<String, Arc<CachedEntry>>,
    negative: moka::sync::Cache<String, Arc<CachedEntry>>,
    targets_cache: tokio::sync::Mutex<Option<TargetAddrs>>,
    inflight: dashmap::DashMap<String, SharedLookup>,
    permits: Arc<Semaphore>,
    lookup_timeout: Duration,
}

impl std::fmt::Debug for CustomDomains {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomDomains")
            .field("targets", &self.targets)
            .field("verified_cached", &self.positive.entry_count())
            .finish_non_exhaustive()
    }
}

/// Removes a host's in-flight entry when the lookup task ends, including by
/// panic or abort, so a failed task can never pin a stale shared result.
struct InflightGuard {
    domains: Arc<CustomDomains>,
    host: String,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.domains.inflight.remove(&self.host);
    }
}

impl CustomDomains {
    /// Build the resolver. `targets` must be non-empty; each must be a valid
    /// hostname. `static_hosts` is the node's static Host allowlist.
    pub(crate) fn new(
        targets: &[String],
        static_hosts: Arc<HashSet<String>>,
        dns: Arc<dyn DnsResolver>,
    ) -> Result<Self, String> {
        Self::with_limits(
            targets,
            static_hosts,
            dns,
            MAX_CONCURRENT_LOOKUPS,
            LOOKUP_TIMEOUT,
        )
    }

    pub(crate) fn with_limits(
        targets: &[String],
        static_hosts: Arc<HashSet<String>>,
        dns: Arc<dyn DnsResolver>,
        max_concurrent: usize,
        lookup_timeout: Duration,
    ) -> Result<Self, String> {
        let mut normalized_targets = Vec::new();
        for t in targets {
            let n = normalize_hostname(t)
                .map_err(|e| format!("invalid custom-domain-target {t:?}: {e}"))?;
            if !normalized_targets.contains(&n) {
                normalized_targets.push(n);
            }
        }
        let Some(first) = normalized_targets.first() else {
            return Err("custom domains need at least one target hostname".into());
        };
        let public_origin: Arc<str> = Arc::from(format!("https://{first}"));
        let mut excluded: HashSet<String> = normalized_targets.iter().cloned().collect();
        for h in static_hosts.iter() {
            let without_port = match h.rsplit_once(':') {
                Some((name, port)) if port.bytes().all(|b| b.is_ascii_digit()) => name,
                _ => h.as_str(),
            };
            excluded.insert(without_port.trim_end_matches('.').to_ascii_lowercase());
        }
        Ok(Self {
            targets: normalized_targets,
            public_origin,
            excluded,
            static_hosts,
            dns,
            positive: new_cache(),
            negative: new_cache(),
            targets_cache: tokio::sync::Mutex::new(None),
            inflight: dashmap::DashMap::new(),
            permits: Arc::new(Semaphore::new(max_concurrent)),
            lookup_timeout,
        })
    }

    pub(crate) fn public_origin(&self) -> &Arc<str> {
        &self.public_origin
    }

    pub(crate) fn targets(&self) -> &[String] {
        &self.targets
    }

    /// Whether `host` (a raw `Host` header value or a hostname) is a custom
    /// domain with a verified, unexpired mapping. Synchronous: reads only the
    /// positive cache, never performs a lookup.
    pub(crate) fn is_verified(&self, host: &str) -> bool {
        let Ok(name) = normalize_hostname(host) else {
            return false;
        };
        if self.excluded.contains(&name) {
            return false;
        }
        self.positive
            .get(&name)
            .is_some_and(|e| e.expires_at > Instant::now())
    }

    fn cached(&self, name: &str) -> Option<Verdict> {
        let now = Instant::now();
        if let Some(e) = self.positive.get(name) {
            if e.expires_at > now {
                return Some(e.verdict.clone());
            }
        }
        if let Some(e) = self.negative.get(name) {
            if e.expires_at > now {
                return Some(e.verdict.clone());
            }
        }
        None
    }

    /// Resolve a normalized, non-excluded hostname: cache first, else a
    /// coalesced, bounded lookup.
    pub(crate) async fn resolve(self: &Arc<Self>, name: &str) -> Verdict {
        if let Some(v) = self.cached(name) {
            return v;
        }
        self.lookup_shared(name.to_string()).await.verdict.clone()
    }

    /// Diagnose `domain` with a fresh lookup (bypassing the caches, still
    /// bounded by the lookup semaphore and coalesced with any lookup already
    /// in flight) and store the result, so a customer who has just fixed their
    /// DNS is not held back by a cached failure. For the verification page.
    pub(crate) async fn diagnose(self: &Arc<Self>, domain: &str) -> DomainDiagnosis {
        let mut d = DomainDiagnosis::new(domain, &self.targets);
        let name = match normalize_hostname(domain) {
            Ok(n) => n,
            Err(e) => {
                d.hostname_error = Some(e.to_string());
                d.summary = format!("not a valid hostname: {e}");
                return d;
            }
        };
        if self.excluded.contains(&name) {
            d.hostname = Some(name);
            d.hostname_error = Some("this is the service's own hostname".into());
            d.summary = "this is the service's own hostname, not a custom domain".into();
            return d;
        }
        self.lookup_shared(name).await.diagnosis.clone()
    }

    /// Join the in-flight lookup for `name`, or start one if a permit is free.
    async fn lookup_shared(self: &Arc<Self>, name: String) -> Arc<LookupReport> {
        // The entry API holds the shard lock from the check to the insert, so
        // two callers can never both start a lookup for one name.
        let fut = match self.inflight.entry(name.clone()) {
            dashmap::Entry::Occupied(e) => e.get().clone(),
            dashmap::Entry::Vacant(slot) => {
                let Ok(permit) = self.permits.clone().try_acquire_owned() else {
                    // Fail fast: queueing would let a flood of random names
                    // hold every request open.
                    return Arc::new(self.busy_report(&name));
                };
                let guard = InflightGuard {
                    domains: Arc::clone(self),
                    host: name.clone(),
                };
                // Run the lookup as its own task so it always completes (and
                // releases its permit) even if every waiting request goes away.
                let handle = crate::config::GlobalExecutor::spawn(async move {
                    let _permit = permit;
                    let this = Arc::clone(&guard.domains);
                    let report = this.lookup_with_timeout(&guard.host).await;
                    this.store(&guard.host, &report);
                    drop(guard);
                    Arc::new(report)
                });
                let targets = self.targets.clone();
                let task_name = name.clone();
                let shared = async move {
                    match handle.await {
                        Ok(report) => report,
                        Err(e) => {
                            let verdict = Verdict::Transient(format!("lookup task failed: {e}"));
                            let mut d = DomainDiagnosis::new(&task_name, &targets);
                            d.hostname = Some(task_name.clone());
                            d.hostname_valid = true;
                            Arc::new(LookupReport {
                                diagnosis: d.finish(&verdict, Duration::ZERO),
                                verdict,
                                ttl: Duration::ZERO,
                                cacheable: false,
                            })
                        }
                    }
                }
                .boxed()
                .shared();
                slot.insert(shared.clone());
                shared
            }
        };
        fut.await
    }

    fn busy_report(&self, name: &str) -> LookupReport {
        let verdict = Verdict::Transient("too many domain lookups in progress; try again".into());
        let mut d = DomainDiagnosis::new(name, &self.targets);
        d.hostname = Some(name.to_string());
        d.hostname_valid = true;
        LookupReport {
            diagnosis: d.finish(&verdict, Duration::ZERO),
            verdict,
            ttl: Duration::ZERO,
            cacheable: false,
        }
    }

    fn store(&self, name: &str, report: &LookupReport) {
        if !report.cacheable {
            return;
        }
        let entry = Arc::new(CachedEntry {
            verdict: report.verdict.clone(),
            expires_at: Instant::now() + report.ttl,
            ttl: report.ttl,
        });
        match &report.verdict {
            Verdict::Verified(_) => {
                self.negative.invalidate(name);
                self.positive.insert(name.to_string(), entry);
            }
            Verdict::Rejected(_) => {
                // A definite "no" withdraws any earlier verification.
                self.positive.invalidate(name);
                self.negative.insert(name.to_string(), entry);
            }
            Verdict::Transient(_) => {
                self.negative.insert(name.to_string(), entry);
            }
        }
    }

    async fn lookup_with_timeout(&self, name: &str) -> LookupReport {
        match tokio::time::timeout(self.lookup_timeout, self.lookup_uncached(name)).await {
            Ok(report) => report,
            Err(_) => {
                let verdict = Verdict::Transient("DNS lookup timed out".into());
                let mut d = DomainDiagnosis::new(name, &self.targets);
                d.hostname = Some(name.to_string());
                d.hostname_valid = true;
                LookupReport {
                    diagnosis: d.finish(&verdict, TRANSIENT_NEGATIVE_TTL),
                    verdict,
                    ttl: TRANSIENT_NEGATIVE_TTL,
                    cacheable: true,
                }
            }
        }
    }

    /// The union of the targets' addresses, cached for their (clamped) TTL.
    async fn target_addresses(
        &self,
    ) -> Result<(HashSet<IpAddr>, Duration, Option<String>), String> {
        let mut cache = self.targets_cache.lock().await;
        let now = Instant::now();
        if let Some(t) = cache.as_ref() {
            if t.expires_at > now {
                return Ok((t.addrs.clone(), t.expires_at - now, t.error.clone()));
            }
        }
        let lookups = self
            .targets
            .iter()
            .map(|t| self.dns.lookup_ip(t.clone()))
            .collect::<Vec<_>>();
        let results = futures::future::join_all(lookups).await;
        let mut addrs = HashSet::new();
        let mut ttl = MAX_POSITIVE_TTL;
        let mut errors = Vec::new();
        for (target, result) in self.targets.iter().zip(results) {
            match result {
                Ok(answer) => {
                    addrs.extend(answer.data);
                    ttl = ttl.min(answer.ttl);
                }
                Err(DnsError::NotFound) => errors.push(format!("{target}: no addresses")),
                Err(DnsError::Transient(e)) => errors.push(format!("{target}: {e}")),
            }
        }
        if addrs.is_empty() {
            // Nothing usable; do not cache, so the next lookup retries.
            return Err(errors.join("; "));
        }
        let ttl = ttl.clamp(MIN_POSITIVE_TTL, MAX_POSITIVE_TTL);
        let error = (!errors.is_empty()).then(|| errors.join("; "));
        *cache = Some(TargetAddrs {
            addrs: addrs.clone(),
            expires_at: now + ttl,
            error: error.clone(),
        });
        Ok((addrs, ttl, error))
    }

    async fn lookup_uncached(&self, name: &str) -> LookupReport {
        let mut d = DomainDiagnosis::new(name, &self.targets);
        d.hostname = Some(name.to_string());
        d.hostname_valid = true;
        let txt_name = format!("{TXT_LABEL}.{name}");
        d.txt_name = Some(txt_name.clone());

        let (txt, host_ips, targets) = tokio::join!(
            self.dns.lookup_txt(txt_name),
            self.dns.lookup_ip(name.to_string()),
            self.target_addresses(),
        );

        let mut definite: Option<String> = None;
        let mut transient: Option<String> = None;
        let mut ttl = MAX_POSITIVE_TTL;

        let contract = match txt {
            Ok(answer) => {
                d.txt_found = true;
                d.txt_records = answer
                    .data
                    .iter()
                    .map(|r| String::from_utf8_lossy(r).into_owned())
                    .collect();
                ttl = ttl.min(answer.ttl);
                match parse_txt_records(&answer.data) {
                    Ok(id) => {
                        d.txt_status = TxtStatus::Ok;
                        d.contract = Some(id.to_string());
                        Some(id)
                    }
                    Err(e) => {
                        d.txt_status = match &e {
                            TxtError::NoContract => TxtStatus::NoContract,
                            TxtError::InvalidContract(_) => TxtStatus::Invalid,
                            TxtError::Ambiguous(ids) => {
                                d.ambiguous_contracts = ids.clone();
                                TxtStatus::Ambiguous
                            }
                        };
                        d.txt_error = Some(e.to_string());
                        definite.get_or_insert(format!("{TXT_LABEL}.{name}: {e}"));
                        None
                    }
                }
            }
            Err(DnsError::NotFound) => {
                let msg = format!("no TXT record at {TXT_LABEL}.{name}");
                d.txt_status = TxtStatus::Missing;
                d.txt_error = Some(msg.clone());
                definite.get_or_insert(msg);
                None
            }
            Err(DnsError::Transient(e)) => {
                d.txt_status = TxtStatus::LookupFailed;
                d.txt_error = Some(e.clone());
                transient.get_or_insert(format!("TXT lookup failed: {e}"));
                None
            }
        };

        let host_addrs: Option<HashSet<IpAddr>> = match host_ips {
            Ok(answer) => {
                ttl = ttl.min(answer.ttl);
                d.host_addresses = answer.data.clone();
                Some(answer.data.into_iter().collect())
            }
            Err(DnsError::NotFound) => {
                let msg = format!("{name} has no A or AAAA records");
                d.host_lookup_error = Some(msg.clone());
                d.points_status = PointsStatus::NoAddresses;
                definite.get_or_insert(msg);
                None
            }
            Err(DnsError::Transient(e)) => {
                d.host_lookup_error = Some(e.clone());
                d.points_status = PointsStatus::LookupFailed;
                transient.get_or_insert(format!("address lookup failed: {e}"));
                None
            }
        };

        let target_addrs = match targets {
            Ok((addrs, target_ttl, partial_error)) => {
                ttl = ttl.min(target_ttl);
                let mut sorted: Vec<IpAddr> = addrs.iter().copied().collect();
                sorted.sort();
                d.target_addresses = sorted;
                d.target_lookup_error = partial_error;
                Some(addrs)
            }
            Err(e) => {
                // The operator's target not resolving is not the domain
                // owner's fault, so never cache it as a definite "no".
                d.target_lookup_error = Some(e.clone());
                if host_addrs.is_some() {
                    d.points_status = PointsStatus::TargetUnavailable;
                }
                transient
                    .get_or_insert(format!("could not resolve this service's own address: {e}"));
                None
            }
        };

        if let (Some(host), Some(targets)) = (&host_addrs, &target_addrs) {
            d.points_at_us = host.iter().any(|a| targets.contains(a));
            d.points_status = if d.points_at_us {
                PointsStatus::Ok
            } else {
                PointsStatus::Elsewhere
            };
            if !d.points_at_us {
                definite.get_or_insert(format!(
                    "{name} does not point at {} (its addresses are not ones {} resolves to)",
                    self.targets[0], self.targets[0]
                ));
            }
        }

        let (verdict, ttl) = if let Some(why) = definite {
            (Verdict::Rejected(why), DEFINITE_NEGATIVE_TTL)
        } else if let Some(why) = transient {
            (Verdict::Transient(why), TRANSIENT_NEGATIVE_TTL)
        } else if let Some(id) = contract {
            (
                Verdict::Verified(id),
                ttl.clamp(MIN_POSITIVE_TTL, MAX_POSITIVE_TTL),
            )
        } else {
            // Unreachable in practice: every branch that leaves `contract`
            // unset also records a reason. Fail closed regardless.
            (
                Verdict::Rejected("mapping incomplete".into()),
                DEFINITE_NEGATIVE_TTL,
            )
        };
        LookupReport {
            diagnosis: d.finish(&verdict, ttl),
            verdict,
            ttl,
            cacheable: true,
        }
    }

    // -----------------------------------------------------------------------
    // Request classification
    // -----------------------------------------------------------------------

    /// The Host is one of the node's static allowed hosts (the same exact,
    /// lowercased match `AllowedHosts::contains_static` makes).
    fn is_own_static_host(&self, headers: &HeaderMap) -> bool {
        headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .is_some_and(|h| self.static_hosts.contains(&h.to_ascii_lowercase()))
    }

    fn classify_host(&self, headers: &HeaderMap) -> HostClass {
        let Some(raw) = headers.get(header::HOST).and_then(|h| h.to_str().ok()) else {
            // No usable Host: the existing checks refuse what needs one.
            return HostClass::PassThrough;
        };
        let lower = raw.trim().to_ascii_lowercase();
        if self.static_hosts.contains(&lower) {
            return HostClass::PassThrough;
        }
        if crate::client_events::websocket::parse_host_header_ip(&lower).is_some() {
            return HostClass::PassThrough;
        }
        let name_part = match lower.rsplit_once(':') {
            Some((name, port)) if port.bytes().all(|b| b.is_ascii_digit()) => name,
            _ => lower.as_str(),
        };
        if name_part == "localhost" {
            return HostClass::PassThrough;
        }
        match normalize_hostname(&lower) {
            Ok(name) if self.excluded.contains(&name) => HostClass::PassThrough,
            Ok(name) => HostClass::Custom(name),
            Err(_) => HostClass::Invalid,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum HostClass {
    /// Static allowlist, IP literal, localhost or a target: today's behaviour.
    PassThrough,
    /// A syntactically valid candidate custom domain (normalized).
    Custom(String),
    /// Neither: can never be served.
    Invalid,
}

/// Paths a custom host forwards unchanged. Exactly the paths the public
/// host's reverse proxy exposes outside contract space, so a custom domain can
/// reach nothing the public host cannot.
fn is_reserved_path(path: &str) -> bool {
    matches!(
        path,
        "/v1/contract/command"
            | "/v2/contract/command"
            | "/v1/version"
            | "/v2/version"
            | "/v1/hosted/export"
            | "/v2/hosted/export"
            | "/v1/hosted/migrate/mint"
            | "/v2/hosted/migrate/mint"
            | "/v1/hosted/migrate/pull"
            | "/v2/hosted/migrate/pull"
            | "/freenet-notify-sw.js"
    ) || path.starts_with("/permission/")
}

const CONTRACT_WEB_PREFIXES: [&str; 2] = ["/v1/contract/web/", "/v2/contract/web/"];

/// If `path` is in contract-web space (`/v{1,2}/contract/web/<seg>...`),
/// the raw `<seg>`.
fn contract_web_segment(path: &str) -> Option<&str> {
    let rest = CONTRACT_WEB_PREFIXES
        .iter()
        .find_map(|p| path.strip_prefix(p))
        .or_else(|| {
            // `/v1/contract/web` itself has no segment: treat as an empty one.
            ["/v1/contract/web", "/v2/contract/web"]
                .contains(&path)
                .then_some("")
        })?;
    Some(rest.split('/').next().unwrap_or(""))
}

/// Rewrite a `Location` that points into the mapped contract's prefix to the
/// clean path. Returns `None` when it does not.
fn clean_location(location: &str, contract: &str) -> Option<String> {
    for prefix in CONTRACT_WEB_PREFIXES {
        let Some(rest) = location
            .strip_prefix(prefix)
            .and_then(|r| r.strip_prefix(contract))
        else {
            continue;
        };
        return match rest.as_bytes().first() {
            None => Some("/".to_string()),
            Some(b'/') => Some(rest.to_string()),
            Some(b'?') | Some(b'#') => Some(format!("/{rest}")),
            // A longer segment that merely starts with the id.
            Some(_) => None,
        };
    }
    None
}

fn html_page(status: StatusCode, title: &str, body: &str) -> Response {
    let html = format!(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
         <title>{title}</title><style>body{{font-family:system-ui,sans-serif;\
         max-width:36rem;margin:4rem auto;padding:0 1rem;line-height:1.5;color:#222}}\
         h1{{font-size:1.4rem}}</style></head><body><h1>{title}</h1>{body}</body></html>"
    );
    let mut resp = (status, axum::response::Html(html)).into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

fn not_set_up_page(public_origin: &str) -> Response {
    // `public_origin` is `https://` + a validated LDH hostname: safe to embed.
    html_page(
        StatusCode::NOT_FOUND,
        "This domain is not set up for Freenet",
        &format!(
            "<p>This domain does not point to a Freenet app on this server.</p>\
             <p>If it is yours, see <a href=\"{public_origin}/v1/hosted/domains\">how to \
             connect a domain</a>.</p>"
        ),
    )
}

fn try_later_page() -> Response {
    let mut resp = html_page(
        StatusCode::SERVICE_UNAVAILABLE,
        "Temporarily unavailable",
        "<p>This domain's Freenet settings could not be checked right now. \
         Please try again shortly.</p>",
    );
    resp.headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("15"));
    resp
}

fn not_found_page() -> Response {
    html_page(
        StatusCode::NOT_FOUND,
        "Not found",
        "<p>This page is not part of this site.</p>",
    )
}

/// Wrap the fully assembled client-API router so the custom-domain middleware
/// runs BEFORE route matching. (`Router::layer` middleware runs after the
/// route is chosen, so the rewrite has to happen in an outer router whose only
/// route is the inner one.)
pub(crate) fn wrap_router(inner: axum::Router, domains: Arc<CustomDomains>) -> axum::Router {
    axum::Router::new()
        .fallback_service(inner)
        .layer(axum::middleware::from_fn_with_state(
            domains,
            custom_domain_middleware,
        ))
}

async fn custom_domain_middleware(
    State(domains): State<Arc<CustomDomains>>,
    mut req: Request,
    next: Next,
) -> Response {
    let class = domains.classify_host(req.headers());

    if req.uri().path() == AUTHORIZE_PATH && !matches!(class, HostClass::Custom(_)) {
        if !is_local_ask_request(&req) {
            return StatusCode::FORBIDDEN.into_response();
        }
        return authorize(&domains, req.uri()).await;
    }

    // The verification page lives on the node's own hosts only. On a custom
    // host these paths fall through to the rewrite below (contract space).
    if let Some(endpoint) = page::endpoint_for(req.uri().path()) {
        if matches!(class, HostClass::PassThrough) && domains.is_own_static_host(req.headers()) {
            return page::serve(&domains, endpoint, req.method(), req.uri()).await;
        }
    }

    let name = match class {
        HostClass::PassThrough => return next.run(req).await,
        HostClass::Invalid => return not_set_up_page(domains.public_origin()),
        HostClass::Custom(name) => name,
    };

    let contract = match domains.resolve(&name).await {
        Verdict::Verified(id) => id,
        Verdict::Rejected(why) => {
            tracing::debug!(host = %name, reason = %why, "Custom domain not set up");
            return not_set_up_page(domains.public_origin());
        }
        Verdict::Transient(why) => {
            tracing::debug!(host = %name, reason = %why, "Custom domain lookup failed");
            return try_later_page();
        }
    };
    let contract_str = contract.to_string();

    let path = req.uri().path().to_string();
    if !is_reserved_path(&path) {
        if let Some(seg) = contract_web_segment(&path) {
            // Cross-app isolation: another contract must never run under this
            // origin (and its stored user token).
            if seg != contract_str {
                return not_found_page();
            }
        } else {
            let query = req
                .uri()
                .query()
                .map(|q| format!("?{q}"))
                .unwrap_or_default();
            let rewritten = format!("/v1/contract/web/{contract_str}{path}{query}");
            let mut parts = req.uri().clone().into_parts();
            parts.path_and_query = match rewritten.parse() {
                Ok(pq) => Some(pq),
                Err(_) => return StatusCode::BAD_REQUEST.into_response(),
            };
            match Uri::from_parts(parts) {
                Ok(uri) => *req.uri_mut() = uri,
                Err(_) => return StatusCode::BAD_REQUEST.into_response(),
            }
        }
    }

    req.extensions_mut().insert(CustomDomainRequest {
        host: name,
        contract,
        public_origin: domains.public_origin().clone(),
    });

    let mut resp = next.run(req).await;
    if let Some(clean) = resp
        .headers()
        .get(header::LOCATION)
        .and_then(|l| l.to_str().ok())
        .and_then(|l| clean_location(l, &contract_str))
    {
        if let Ok(v) = HeaderValue::from_str(&clean) {
            resp.headers_mut().insert(header::LOCATION, v);
        }
    }
    resp
}

/// The `ask` request comes from the local reverse proxy itself: loopback TCP
/// peer, IP-literal or `localhost` Host, and none of the forwarding headers the
/// proxy adds to requests it relays for browsers.
fn is_local_ask_request(req: &Request) -> bool {
    let Some(ConnectInfo(peer)) = req.extensions().get::<ConnectInfo<SocketAddr>>() else {
        return false;
    };
    if !peer.ip().to_canonical().is_loopback() {
        return false;
    }
    let Some(host) = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
    else {
        return false;
    };
    let host = host.trim().to_ascii_lowercase();
    let is_local_host = crate::client_events::websocket::parse_host_header_ip(&host).is_some()
        || host == "localhost"
        || host
            .strip_prefix("localhost:")
            .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    if !is_local_host {
        return false;
    }
    !req.headers().keys().any(|k| {
        let k = k.as_str();
        k == "forwarded" || k == "x-real-ip" || k.starts_with("x-forwarded-")
    })
}

#[derive(serde::Deserialize)]
struct AuthorizeQuery {
    domain: String,
}

async fn authorize(domains: &Arc<CustomDomains>, uri: &Uri) -> Response {
    let Ok(axum::extract::Query(q)) = axum::extract::Query::<AuthorizeQuery>::try_from_uri(uri)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(name) = normalize_hostname(&q.domain) else {
        return StatusCode::FORBIDDEN.into_response();
    };
    if domains.excluded.contains(&name) {
        // Our own names have their own certificates; never issue on demand.
        return StatusCode::FORBIDDEN.into_response();
    }
    match domains.resolve(&name).await {
        Verdict::Verified(_) => (StatusCode::OK, "ok").into_response(),
        Verdict::Rejected(_) | Verdict::Transient(_) => StatusCode::FORBIDDEN.into_response(),
    }
}

mod page;
#[cfg(test)]
mod tests;
