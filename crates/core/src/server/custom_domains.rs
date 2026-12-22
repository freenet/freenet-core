//! Custom domains for the hosted web proxy.
//!
//! A domain owner points a hostname at a node that serves custom domains and
//! names the web-container contract it should show:
//!
//! ```text
//! www.example.com.            CNAME  web.freenet.org.
//! _freenet.www.example.com.   TXT    "contract=<base58 contract instance id>"
//! ```
//!
//! The node then serves that contract at `https://www.example.com/` with clean
//! paths (`/about` instead of `/v1/contract/web/<id>/about`). Requests are
//! rewritten internally into the existing `/v1/contract/web/<id>/...` handlers,
//! so the shell page, sandboxed iframe, WebSocket bridge, token issuance and
//! every existing guard run unchanged. The feature is off unless the operator
//! configures `custom-domain-targets`, and it requires hosted mode: with
//! targets set and hosted mode off, the node logs an error and leaves the
//! feature off. With it off, this module is not in the request path at all.
//! The open specification and operator setup are in `docs/custom-domains.md`.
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
//! * The hostname is at most 244 characters, so `_freenet.<hostname>` is a
//!   valid name.
//! * Mappings are cached for the DNS TTL clamped to [30 s, 1 h]. A definite
//!   failure is cached for 60 s, a transient one (timeout, SERVFAIL) for 15 s.
//!   When a verified mapping expires and its refresh fails transiently, the
//!   old mapping keeps being served for up to 1 h past its expiry while the
//!   refresh is retried; a definite failure ends it at once.
//!
//! # Security model
//!
//! * **A custom domain is its own browser origin, controlled by its owner.**
//!   Its visitors trust the domain owner exactly as on the ordinary web: the
//!   owner can repoint DNS at any time and run their own JavaScript on that
//!   origin, which can read that origin's `localStorage` (including the hosted
//!   per-user token for identities created on that domain). The owner gains
//!   nothing on the public host or on any other domain, because user tokens are
//!   per origin and a custom host can reach only its own mapped contract. In
//!   hosted mode (which this feature requires) DNS rebinding reduces to the
//!   same case: a rebound origin gets its own per-user namespace, never the
//!   node's. Without hosted mode every origin would act as the node's single
//!   user, which is why the feature refuses to start without it.
//! * **One contract per custom origin.** On a custom host, a
//!   `/v{1,2}/contract/web/<id>/` path for any id other than the mapped one is
//!   answered 404 and never routed, so another app can never run under this
//!   origin's user token. (A top-level document load of one, such as a
//!   followed link, is instead redirected to the same path on the public
//!   origin.) Everything that is not a reserved path is rewritten
//!   into the mapped contract's path space, so dashboard and other node routes
//!   are unreachable. The reserved paths are those the public host's reverse
//!   proxy exposes (WebSocket API, permission prompts, version, hosted
//!   export/migrate), plus the notification service worker; see
//!   `is_reserved_path`.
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
//!   content: the mapping comes from DNS, not from the request. Two further
//!   checks stop a request relayed by the public reverse proxy from reaching
//!   node pages under a Host the proxy did not route by. A request that carries
//!   a forwarding header (`X-Forwarded-*`, `Forwarded`, `X-Real-IP`) and names
//!   `localhost` or an IP literal as its Host is answered 421. And a request
//!   carrying [`CUSTOM_SITE_HEADER`] is never treated as addressed to the
//!   node's own hosts: a static host, a target, `localhost` or an IP literal
//!   is answered as an unknown domain (404). Several `Host` headers, a
//!   non-UTF-8 Host, or an absolute-form request target whose authority
//!   differs from the Host are refused the same way.
//!
//! * **Rewriting never bypasses path guards.** A rewritten request is handled
//!   by the same routes as a direct one, so `sanitize_shell_sub_path`, the
//!   traversal checks and the sandbox CSP all still apply.
//! * **The `ask` endpoint** (`/v1/hosted/custom-domains/authorize`) is
//!   answered only to a loopback TCP peer, with an IP-literal or `localhost`
//!   Host and none of the headers the reverse proxy adds to requests it relays
//!   for browsers (`X-Forwarded-*`, `Forwarded`, `X-Real-IP`,
//!   [`CUSTOM_SITE_HEADER`]). On a custom host the path is rewritten into
//!   contract space like any other. A name approved before is approved again
//!   unless DNS definitely rejects it (a busy or failing lookup does not
//!   block a renewal), and approvals are persisted across restarts. New names
//!   are limited to 30 an hour, which is the hard bound; see `CertBudget`.
//!   Repeat approvals are limited only for names that have not served a
//!   request yet.
//! * **The verification page** (`/v{1,2}/hosted/domains`, and its JSON
//!   `/check`) is served only on the node's own hosts (static allowed hosts
//!   and the targets), GET/HEAD only. It validates the name before any lookup,
//!   reports only public unicast addresses, and renders results client-side
//!   with `textContent`; nothing from the request is put into its HTML. See
//!   [`page`].
//!
//! # Resource limits
//!
//! * Hostnames are validated syntactically before any DNS query. Each query
//!   has a 3 s timeout (hickory retries once within it) and each lookup a 5 s
//!   one. DNS-provided text kept in a result is cut to 256 bytes, and lookup
//!   errors are reported as fixed categories.
//! * Three callers look names up, each with its own pool of permits and its
//!   own coalescing of concurrent lookups for one name: serving (32), the
//!   `ask` endpoint (8) and the verification page's check (4). A caller whose
//!   pool is full fails fast and never queues, so none can starve another.
//!   Each registered domain (public suffix list) holds only a small share of
//!   each pool.
//! * Only serving reads and writes the serving caches (bounded LRU, positive
//!   and negative). `ask` has a small cache of its own, and the check caches
//!   nothing. So TLS handshakes and checks, which no HTTP rate limit covers,
//!   can neither evict nor change what serving uses. A verified domain
//!   survives a resolver outage for up to an hour (serve-stale, above).
//!
//! # Deployment contract (reverse proxy)
//!
//! The node relies on its TLS front end for three things:
//!
//! * Its custom-domain (catch-all, on-demand TLS) site sets
//!   `X-Freenet-Custom-Domain-Site: 1` on every request it relays (Caddy:
//!   `header_up X-Freenet-Custom-Domain-Site 1`), and no other site passes it
//!   through.
//! * That site refuses a request whose Host differs from the TLS server name
//!   (421), so a certificate for one domain cannot carry requests for another.
//! * Its on-demand TLS `ask` URL is this node's `AUTHORIZE_PATH` on a loopback
//!   address.
//!
//! # Known limitations
//!
//! * The limits shared by all domains can still be exhausted, delaying new
//!   domains by up to an hour; names that have served a request are renewed.
//! * The approved set is capped at 50,000 names with no ageing.
//! * A previously approved name can still cause serving lookups, bounded by
//!   the serving pool (32) and the 15 s cache of a failed lookup.
//! * The notification service worker (`notify_sw.js`) finds an app's open
//!   tab by its `/v1/contract/web/<id>/` prefix. A custom domain's address bar
//!   shows clean paths, so clicking a notification there opens the app in a
//!   new window instead of focusing the existing tab, and the room tag in the
//!   notification is not used to select the room. Nothing leaks between tabs
//!   or origins.

use std::collections::{HashSet, VecDeque};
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
// `tokio::time::Instant`, not `TimeSource`: this state lives only in the HTTP
// layer, which the simulation harness does not drive, and tokio's clock is what
// the tests pause and advance (code-style.md's exception names this module).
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
/// Maximum concurrent cold lookups for serving requests.
pub(crate) const MAX_CONCURRENT_LOOKUPS: usize = 32;
/// Maximum concurrent lookups for the verification page's check endpoint.
pub(crate) const MAX_CONCURRENT_DIAGNOSES: usize = 4;
/// Maximum concurrent lookups for the certificate (`ask`) endpoint, including
/// its wildcard probes.
pub(crate) const MAX_CONCURRENT_ASKS: usize = 8;
/// Entries in the `ask` endpoint's own result cache.
const MAX_ASK_CACHE_ENTRIES: u64 = 4096;
/// Upper bound on one complete lookup (TXT + addresses + targets).
pub(crate) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Upper bound on any single DNS query, so one slow nameserver holds a permit
/// for at most this long.
pub(crate) const QUERY_TIMEOUT: Duration = Duration::from_secs(3);
/// hickory's per-attempt timeout.
const QUERY_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(1);
/// hickory's retries after a failed attempt. Set explicitly, because hickory
/// otherwise takes it from the system configuration (`options attempts:`) and
/// defaults to 2. One retry makes the nominal attempt time fit inside
/// [`QUERY_TIMEOUT`]. hickory checks its deadline only before starting a
/// round, so with several nameservers an attempt can run past
/// [`QUERY_ATTEMPT_TIMEOUT`]; [`QUERY_TIMEOUT`] is the real bound.
const QUERY_RETRIES: usize = 1;
const _: () = assert!(
    QUERY_ATTEMPT_TIMEOUT.as_millis() * (QUERY_RETRIES as u128 + 1) < QUERY_TIMEOUT.as_millis()
);
/// How long past its expiry a verified entry is still trusted by the Host
/// checks, so an entry that expires between routing a request and checking
/// its Host does not fail the same request.
const TRUST_SKEW: Duration = Duration::from_secs(5);
/// Longest DNS-provided text (a TXT record, a contract value) kept in a
/// verdict or a diagnosis.
pub(crate) const MAX_DNS_TEXT: usize = 256;
/// Most TXT records (and conflicting contract ids) kept in a diagnosis.
const MAX_DNS_ITEMS: usize = 16;
/// How long past its expiry a verified mapping keeps being served while every
/// refresh fails transiently (timeout, SERVFAIL, no lookup capacity). A
/// definite "no" ends it at once.
pub(crate) const STALE_GRACE: Duration = Duration::from_secs(3600);
/// Request header the public reverse proxy sets on every request it relays
/// from its custom-domain (catch-all) site. A request carrying it is never
/// treated as addressed to the node's own hosts. See the module docs.
pub(crate) const CUSTOM_SITE_HEADER: &str = "x-freenet-custom-domain-site";
/// Longest hostname whose `_freenet.<hostname>` still fits in 253 characters.
const MAX_CUSTOM_HOSTNAME_LEN: usize = 253 - TXT_LABEL.len() - 1;
/// Certificate requests (`ask`) approved for names never approved before, per
/// window. A name approved before does not count against it.
pub(crate) const NEW_CERTS_PER_WINDOW: usize = 30;
/// Of those, names that are served by wildcard DNS (see `CertBudget`).
pub(crate) const NEW_WILDCARD_CERTS_PER_WINDOW: usize = 5;
/// The window for the two limits above.
pub(crate) const NEW_CERT_WINDOW: Duration = Duration::from_secs(3600);

// Per registered domain (see [`registered_domain`]), so that the names of one
// domain cannot take a whole shared pool or budget.

/// Lookups in progress at once, per pool.
const SERVE_LOOKUPS_PER_DOMAIN: usize = 4;
const ASK_LOOKUPS_PER_DOMAIN: usize = 2;
const CHECK_LOOKUPS_PER_DOMAIN: usize = 2;
/// New certificate names per [`NEW_CERT_WINDOW`].
const NEW_CERTS_PER_DOMAIN: usize = 5;
/// `ask` lookups for names not approved before, per [`ASK_RATE_WINDOW`].
const ASK_RATE_PER_DOMAIN: usize = 30;
const ASK_RATE_WINDOW: Duration = Duration::from_secs(60);
/// `ask` approvals per [`NEW_CERT_WINDOW`] for names that have not served a
/// request yet: per name, and repeats (a name asked again within the window)
/// per registered domain and in total. A name's first approval of the window
/// is not counted against the shared limits. A name that has served a request
/// holds a certificate and is never capped, because a refused renewal makes
/// the front end drop the certificate it has.
const APPROVALS_PER_NAME: usize = 10;
const REPEAT_APPROVALS_PER_DOMAIN: usize = 30;
const REPEAT_APPROVALS: usize = 60;
/// Most registered domains whose counters are held at once.
const MAX_TRACKED_DOMAINS: u64 = 10_000;

/// The registrable domain of `name` by the public suffix list, or `name`
/// itself when it has none.
fn registered_domain(name: &str) -> &str {
    psl::domain_str(name).unwrap_or(name)
}

/// Sliding-window events per registered domain.
type DomainWindows<T> = moka::sync::Cache<String, Arc<parking_lot::Mutex<VecDeque<(Instant, T)>>>>;

fn domain_windows<T: Send + 'static>(window: Duration) -> DomainWindows<T> {
    moka::sync::Cache::builder()
        .max_capacity(MAX_TRACKED_DOMAINS)
        .time_to_idle(window)
        // TinyLFU may refuse a new entry when full, which would not count it.
        .eviction_policy(moka::policy::EvictionPolicy::lru())
        .build()
}

/// Record `event` for `domain` if `fits` accepts the events still in `window`.
fn record_in_window<T: Send + 'static>(
    windows: &DomainWindows<T>,
    domain: &str,
    window: Duration,
    event: T,
    fits: impl FnOnce(&VecDeque<(Instant, T)>) -> bool,
) -> bool {
    let entry = windows.get_with(domain.to_string(), Default::default);
    let mut events = entry.lock();
    let now = Instant::now();
    while events
        .front()
        .is_some_and(|(t, _)| now.saturating_duration_since(*t) >= window)
    {
        events.pop_front();
    }
    let ok = fits(&events);
    if ok {
        events.push_back((now, event));
    }
    ok
}
/// Approved names remembered (and persisted). Past this, new approvals still
/// happen but are not recorded, so they count as new again next time.
pub(crate) const MAX_APPROVED_NAMES: usize = 50_000;
/// File under the node's secrets directory that lists approved names, one
/// per line, plus a `served <name>` line once a name has served a request.
pub(crate) const APPROVED_NAMES_FILE: &str = "custom-domain-certificates.txt";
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
        let options = builder.options_mut();
        options.negative_max_ttl = Some(DEFINITE_NEGATIVE_TTL);
        // Likewise never hold a positive answer longer than our own clamp,
        // or the clamp would not bound how long a repointed domain lingers.
        options.positive_max_ttl = Some(MAX_POSITIVE_TTL);
        options.timeout = QUERY_ATTEMPT_TIMEOUT;
        options.attempts = QUERY_RETRIES;
        let resolver = builder
            .build()
            .map_err(|e| format!("building DNS resolver: {e}"))?;
        Ok(Self(Arc::new(resolver)))
    }
}

/// Bound one DNS query by [`QUERY_TIMEOUT`]; a timeout is transient.
async fn with_query_timeout<T>(
    fut: BoxFuture<'static, Result<DnsAnswer<T>, DnsError>>,
) -> Result<DnsAnswer<T>, DnsError> {
    match tokio::time::timeout(QUERY_TIMEOUT, fut).await {
        Ok(r) => r,
        Err(_) => Err(DnsError::Transient("DNS query timed out".into())),
    }
}

fn fqdn(name: &str) -> String {
    // A trailing dot makes it a single absolute query, never a search-list walk.
    format!("{name}.")
}

/// One TXT record's character-strings, concatenated (a record longer than 255
/// bytes is split into several strings on the wire).
fn join_txt_strings(strings: &[Box<[u8]>]) -> Vec<u8> {
    strings.iter().flat_map(|s| s.iter().copied()).collect()
}

/// NXDOMAIN and no-data are definite; everything else is transient. The
/// transient reason is a fixed category, never hickory's own text, which can
/// carry server-provided strings.
fn classify_hickory_error(e: &hickory_resolver::net::NetError) -> DnsError {
    use hickory_resolver::net::NetError;
    if e.is_no_records_found() || e.is_nx_domain() {
        return DnsError::NotFound;
    }
    #[allow(clippy::wildcard_enum_match_arm)] // NetError is non_exhaustive.
    let why = match e {
        NetError::Timeout => "DNS query timed out".to_string(),
        NetError::NoConnections => "no DNS server could be reached".to_string(),
        NetError::Io(_) => "network error reaching the DNS server".to_string(),
        NetError::Dns(hickory_resolver::net::DnsError::ResponseCode(code)) => {
            // `ResponseCode`'s Display is a fixed name ("Server Failure").
            format!("the DNS server answered {code}")
        }
        _ => "DNS error".to_string(),
    };
    DnsError::Transient(why)
}

/// `s` cut to at most [`MAX_DNS_TEXT`] bytes (at a character boundary), with
/// `...` appended when cut.
pub(crate) fn bound_text(s: &str) -> String {
    if s.len() <= MAX_DNS_TEXT {
        return s.to_string();
    }
    let mut end = MAX_DNS_TEXT;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &s[..end])
}

/// The smallest TTL among an answer's records, including any CNAMEs in the
/// chain. hickory's cache rewrites each record's TTL to the time remaining
/// when it serves a cached answer (`DnsLru::get` -> `updated_ttl`), so this
/// is the remaining lifetime without reading a wall clock. An answer with no
/// records has a zero TTL.
fn answer_ttl(records: &[hickory_resolver::proto::rr::Record]) -> Duration {
    records
        .iter()
        .map(|r| Duration::from_secs(u64::from(r.ttl)))
        .min()
        .unwrap_or(Duration::ZERO)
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
                    let ttl = answer_ttl(lookup.answers());
                    let data = lookup
                        .answers()
                        .iter()
                        // Other record types (a CNAME in the chain) are skipped.
                        .filter_map(|record| {
                            if let hickory_resolver::proto::rr::RData::TXT(txt) = &record.data {
                                Some(join_txt_strings(&txt.txt_data))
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
                    let ttl = answer_ttl(lookup.as_lookup().answers());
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
    if host.len() > MAX_CUSTOM_HOSTNAME_LEN {
        // `_freenet.<host>` must itself be a valid name (at most 253).
        return Err("hostname is too long (at most 244 characters)");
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

/// The longest base58 spelling of 32 bytes (all 0xff).
pub(crate) const MAX_CONTRACT_ID_CHARS: usize = 44;

/// Parse a base58 contract instance id that decodes to exactly 32 bytes.
///
/// Stricter than `ContractInstanceId::from_base58`, which accepts a short
/// string and zero-pads it: a DNS record must name one id, not a family.
fn parse_contract_id(value: &str) -> Option<ContractInstanceId> {
    // Length first: base58 decoding is quadratic in the input, and a TXT
    // value can be ~64 KB, decoded synchronously where no timeout reaches.
    if value.len() > MAX_CONTRACT_ID_CHARS {
        return None;
    }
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
            let value_str = bound_text(&String::from_utf8_lossy(value));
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
            found
                .iter()
                .take(MAX_DNS_ITEMS)
                .map(|id| id.to_string())
                .collect(),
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
    /// Addresses left out of `host_addresses` by the check endpoint because
    /// they are not public unicast (it never reports internal addresses).
    pub host_addresses_withheld: usize,
    pub host_lookup_error: Option<String>,
    pub target_hosts: Vec<String>,
    pub target_addresses: Vec<IpAddr>,
    /// The same, for `target_addresses`.
    pub target_addresses_withheld: usize,
    pub target_lookup_error: Option<String>,
    /// The hostname shares at least one address with a target.
    pub points_at_us: bool,
    pub points_status: PointsStatus,
    pub verified: bool,
    /// The failure may go away on retry (timeout, SERVFAIL, busy).
    pub transient: bool,
    /// How long serving caches this result.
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
            host_addresses_withheld: 0,
            host_lookup_error: None,
            target_hosts: targets.to_vec(),
            target_addresses: Vec::new(),
            target_addresses_withheld: 0,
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
    /// How long moka keeps the entry: the TTL, plus [`STALE_GRACE`] for a
    /// positive entry.
    ttl: Duration,
    /// Set when a refresh after `expires_at` failed transiently: the entry is
    /// then served (and trusted) until `expires_at + STALE_GRACE`.
    serving_stale: std::sync::atomic::AtomicBool,
}

impl CachedEntry {
    fn new(verdict: Verdict, ttl: Duration, keep_for: Duration) -> Self {
        Self {
            verdict,
            expires_at: Instant::now() + ttl,
            ttl: keep_for,
            serving_stale: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn is_fresh(&self, now: Instant) -> bool {
        self.expires_at > now
    }

    fn within_grace(&self, now: Instant) -> bool {
        self.expires_at + STALE_GRACE > now
    }

    /// Fresh, or expired but being served stale after a failed refresh.
    fn is_trusted(&self, now: Instant) -> bool {
        self.is_fresh(now)
            || (self.within_grace(now)
                && self
                    .serving_stale
                    .load(std::sync::atomic::Ordering::Acquire))
    }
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

/// Bounded cache. LRU rather than moka's default TinyLFU: TinyLFU may refuse
/// to admit a new entry when full, and a verified domain that was routed but
/// not admitted would then fail the Host-trust check on the same request.
fn new_cache(max_entries: u64) -> moka::sync::Cache<String, Arc<CachedEntry>> {
    moka::sync::Cache::builder()
        .max_capacity(max_entries)
        .eviction_policy(moka::policy::EvictionPolicy::lru())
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

/// Rate limit on certificate requests (`ask`) for names never approved
/// before. Each costs a certificate order on the operator's ACME account, and
/// wildcard DNS makes unlimited names satisfy the mapping.
///
/// * A name approved before does not count as new (renewals, retries), and
///   one that has served a request is always approved again.
///   The approved names are persisted, so a restart does not make renewals
///   count as new.
/// * At most [`NEW_CERTS_PER_WINDOW`] new names per [`NEW_CERT_WINDOW`].
/// * Of those, at most [`NEW_WILDCARD_CERTS_PER_WINDOW`] that are served by
///   an ordinary wildcard record: before approving a new name, the node asks
///   for `_freenet.<random label>.<parent>` (parent = the name minus its
///   first label), and a contract there means the parent answers any name.
///   A custom authoritative server can answer the probe differently, so this
///   filters the common case; the overall limit is the hard bound.
///
/// Names with explicit records are further bounded by Let's Encrypt's own
/// limit of 50 certificates per registered domain per week.
struct CertBudget {
    /// Recent `ask` approvals of names that have not served a request.
    approvals: parking_lot::Mutex<VecDeque<(Instant, String)>>,
    approved: parking_lot::Mutex<ApprovedNames>,
    window: parking_lot::Mutex<CertWindow>,
    /// Whether a parent domain answers a random label, cached for
    /// [`DEFINITE_NEGATIVE_TTL`], so many names under one parent probe it
    /// about once a minute.
    wildcard_parents: moka::sync::Cache<String, bool>,
    /// Appending to the approved-names file failed (logged once).
    write_failed: std::sync::atomic::AtomicBool,
}

struct ApprovedNames {
    names: HashSet<String>,
    /// Those that have served a request, so hold a certificate.
    served: HashSet<String>,
    /// Where new approvals are appended, when the node has a directory for
    /// them.
    file: Option<std::path::PathBuf>,
    /// [`MAX_APPROVED_NAMES`] was reached (logged once).
    full: bool,
}

#[derive(Default)]
struct CertWindow {
    /// When each new name in the window was approved, and its registered
    /// domain.
    new: VecDeque<(Instant, String)>,
    /// The same, for names served by wildcard DNS.
    wildcard: VecDeque<Instant>,
}

impl CertWindow {
    fn prune(&mut self, now: Instant) {
        let expired = |t: &Instant| now.saturating_duration_since(*t) >= NEW_CERT_WINDOW;
        while self.new.front().is_some_and(|(t, _)| expired(t)) {
            self.new.pop_front();
        }
        while self.wildcard.front().is_some_and(expired) {
            self.wildcard.pop_front();
        }
    }

    fn has_room(&self, domain: &str, wildcard: bool) -> bool {
        self.new.len() < NEW_CERTS_PER_WINDOW
            && self.new.iter().filter(|(_, d)| d == domain).count() < NEW_CERTS_PER_DOMAIN
            && (!wildcard || self.wildcard.len() < NEW_WILDCARD_CERTS_PER_WINDOW)
    }
}

impl CertBudget {
    /// A budget whose approved names are loaded from, and appended to,
    /// `file`. A missing file is an empty list; unreadable or invalid lines
    /// are skipped.
    fn new(file: Option<std::path::PathBuf>) -> Self {
        let mut names = HashSet::new();
        let mut served = HashSet::new();
        if let Some(path) = &file {
            match std::fs::read(path) {
                Ok(bytes) => {
                    for line in String::from_utf8_lossy(&bytes).lines() {
                        let (line, has_served) = match line.strip_prefix("served ") {
                            Some(rest) => (rest, true),
                            None => (line, false),
                        };
                        let Ok(name) = normalize_hostname(line.trim()) else {
                            continue;
                        };
                        if names.len() < MAX_APPROVED_NAMES || names.contains(&name) {
                            if has_served {
                                served.insert(name.clone());
                            }
                            names.insert(name);
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => tracing::warn!(
                    path = %path.display(),
                    error = %e,
                    "Custom domains: could not read the approved certificate names; \
                     starting with none"
                ),
            }
        }
        let full = names.len() >= MAX_APPROVED_NAMES;
        Self {
            approvals: Default::default(),
            approved: parking_lot::Mutex::new(ApprovedNames {
                names,
                served,
                file,
                full,
            }),
            window: parking_lot::Mutex::new(CertWindow::default()),
            wildcard_parents: moka::sync::Cache::builder()
                .max_capacity(1024)
                .time_to_live(DEFINITE_NEGATIVE_TTL)
                .build(),
            write_failed: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn is_approved(&self, name: &str) -> bool {
        self.approved.lock().names.contains(name)
    }

    /// Whether one more new name (served by wildcard DNS, when `wildcard`)
    /// fits in the window now.
    fn has_room(&self, name: &str, wildcard: bool) -> bool {
        let mut w = self.window.lock();
        w.prune(Instant::now());
        w.has_room(registered_domain(name), wildcard)
    }

    /// Whether `ask` may approve `name` now, counting the approval unless the
    /// name has served a request.
    fn count_approval(&self, name: &str) -> bool {
        if self.approved.lock().served.contains(name) {
            return true;
        }
        let mut events = self.approvals.lock();
        let now = Instant::now();
        while events
            .front()
            .is_some_and(|(t, _)| now.saturating_duration_since(*t) >= NEW_CERT_WINDOW)
        {
            events.pop_front();
        }
        let same_name = events.iter().filter(|(_, n)| n == name).count();
        let fits = same_name == 0
            || (same_name < APPROVALS_PER_NAME && {
                let domain = registered_domain(name);
                let mut seen = HashSet::new();
                let (mut total, mut in_domain) = (0, 0);
                for (_, n) in events.iter() {
                    if !seen.insert(n.as_str()) {
                        total += 1;
                        in_domain += usize::from(registered_domain(n) == domain);
                    }
                }
                total < REPEAT_APPROVALS && in_domain < REPEAT_APPROVALS_PER_DOMAIN
            });
        if fits {
            events.push_back((now, name.to_string()));
        }
        fits
    }

    /// Record that a request for `name` arrived through the custom-domain
    /// site, which needs a certificate. Written once per approved name.
    fn note_served(&self, name: &str) {
        let file = {
            let mut a = self.approved.lock();
            if a.served.contains(name) || !a.names.contains(name) {
                return;
            }
            a.served.insert(name.to_string());
            a.file.clone()
        };
        if let Some(path) = file {
            self.append(&path, &format!("served {name}\n"));
        }
    }

    /// A short synchronous append, outside the lock. One `write_all` of the
    /// whole line on an `O_APPEND` file, so concurrent appends do not
    /// interleave.
    fn append(&self, path: &std::path::Path, line: &str) {
        use std::io::Write;
        let written = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .and_then(|mut f| f.write_all(line.as_bytes()));
        if let Err(e) = written {
            if !self
                .write_failed
                .swap(true, std::sync::atomic::Ordering::Relaxed)
            {
                tracing::warn!(
                    path = %path.display(),
                    error = %e,
                    "Custom domains: could not record an approved certificate \
                     name; this record is lost at the next restart"
                );
            }
        }
    }

    /// Approve new name `name` if it still fits in the window, and record it.
    /// A name already approved (a concurrent ask for it got there first) is
    /// approved without counting against the window again.
    fn approve(&self, name: &str, wildcard: bool) -> bool {
        let file = {
            // `approved` is held across the window update so two concurrent
            // asks for one new name count it once. Lock order: `approved`,
            // then `window`.
            let mut a = self.approved.lock();
            if a.names.contains(name) {
                return true;
            }
            {
                let mut w = self.window.lock();
                let now = Instant::now();
                w.prune(now);
                let domain = registered_domain(name);
                if !w.has_room(domain, wildcard) {
                    return false;
                }
                w.new.push_back((now, domain.to_string()));
                if wildcard {
                    w.wildcard.push_back(now);
                }
            }
            if a.names.len() >= MAX_APPROVED_NAMES {
                if !a.full {
                    a.full = true;
                    tracing::warn!(
                        max = MAX_APPROVED_NAMES,
                        "Custom domains: approved certificate names are full; new names \
                         are approved but not remembered"
                    );
                }
                return true;
            }
            a.names.insert(name.to_string());
            a.file.clone()
        };
        // At most `NEW_CERTS_PER_WINDOW` times an hour.
        if let Some(path) = file {
            self.append(&path, &format!("{name}\n"));
        }
        true
    }
}

/// The name minus its first label, or `None` for a two-label name (probing
/// below a TLD is pointless).
fn parent_domain(name: &str) -> Option<&str> {
    match name.split_once('.') {
        Some((_, rest)) if rest.contains('.') => Some(rest),
        _ => None,
    }
}

/// A random DNS label for the wildcard probe: 16 lowercase letters and
/// digits.
fn random_label() -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut bytes = [0u8; 16];
    crate::config::GlobalRng::fill_bytes(&mut bytes);
    bytes
        .iter()
        .map(|b| ALPHABET[usize::from(*b) % ALPHABET.len()] as char)
        .collect()
}

/// Which caller a lookup is for. Each has its own permits and in-flight map:
/// they never share capacity, never coalesce into each other, and only
/// serving writes the serving caches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LaneKind {
    /// A request on a custom host: the serving caches.
    Serve,
    /// The certificate (`ask`) endpoint: its own small cache.
    Ask,
    /// The verification page's check: caches nothing.
    Check,
}

struct Lane {
    permits: Arc<Semaphore>,
    /// Permits held by each registered domain, and the most one may hold.
    held: dashmap::DashMap<String, usize>,
    per_domain: usize,
    inflight: dashmap::DashMap<String, SharedLookup>,
}

impl Lane {
    fn new(permits: usize, per_domain: usize) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(permits)),
            held: crate::util::compact_dashmap(),
            per_domain,
            inflight: crate::util::compact_dashmap(),
        }
    }
}

/// One lookup slot, counted against its pool and its registered domain.
struct Slot {
    domains: Arc<CustomDomains>,
    domain: String,
    lane: LaneKind,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let held = &self.domains.lane(self.lane).held;
        if let dashmap::Entry::Occupied(mut e) = held.entry(std::mem::take(&mut self.domain)) {
            *e.get_mut() -= 1;
            if *e.get() == 0 {
                e.remove();
            }
        }
    }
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
    /// Serving caches. Written only by serving lookups ([`LaneKind::Serve`]).
    positive: moka::sync::Cache<String, Arc<CachedEntry>>,
    negative: moka::sync::Cache<String, Arc<CachedEntry>>,
    /// The `ask` endpoint's results (all verdicts), apart from serving's.
    ask_cache: moka::sync::Cache<String, Arc<CachedEntry>>,
    targets_cache: tokio::sync::Mutex<Option<TargetAddrs>>,
    serve: Lane,
    ask: Lane,
    /// Recent `ask` lookups for names not approved before.
    ask_rate: DomainWindows<()>,
    check: Lane,
    lookup_timeout: Duration,
    cert_budget: CertBudget,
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
    lane: LaneKind,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.domains.lane(self.lane).inflight.remove(&self.host);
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
            positive: new_cache(MAX_CACHE_ENTRIES),
            negative: new_cache(MAX_CACHE_ENTRIES),
            ask_cache: new_cache(MAX_ASK_CACHE_ENTRIES),
            targets_cache: tokio::sync::Mutex::new(None),
            serve: Lane::new(max_concurrent, SERVE_LOOKUPS_PER_DOMAIN),
            ask: Lane::new(MAX_CONCURRENT_ASKS, ASK_LOOKUPS_PER_DOMAIN),
            ask_rate: domain_windows(ASK_RATE_WINDOW),
            check: Lane::new(MAX_CONCURRENT_DIAGNOSES, CHECK_LOOKUPS_PER_DOMAIN),
            lookup_timeout,
            cert_budget: CertBudget::new(None),
        })
    }

    /// Persist approved certificate names in `file` (loading any already
    /// there), so renewals after a restart are not counted as new.
    pub(crate) fn with_approved_names_file(mut self, file: std::path::PathBuf) -> Self {
        self.cert_budget = CertBudget::new(Some(file));
        self
    }

    fn lane(&self, kind: LaneKind) -> &Lane {
        match kind {
            LaneKind::Serve => &self.serve,
            LaneKind::Ask => &self.ask,
            LaneKind::Check => &self.check,
        }
    }

    pub(crate) fn public_origin(&self) -> &Arc<str> {
        &self.public_origin
    }

    pub(crate) fn targets(&self) -> &[String] {
        &self.targets
    }

    /// Whether `host` (a raw `Host` header value or a hostname) is a custom
    /// domain with a verified, unexpired mapping. Synchronous: reads only the
    /// positive cache, never performs a lookup. An entry is still trusted for
    /// [`TRUST_SKEW`] past its expiry, so it cannot expire between routing a
    /// request and this check on the same request. A definite "no" removes the
    /// entry, so it ends trust at once.
    pub(crate) fn is_verified(&self, host: &str) -> bool {
        let Ok(name) = normalize_hostname(host) else {
            return false;
        };
        if self.excluded.contains(&name) {
            return false;
        }
        let now = Instant::now();
        let earlier = now.checked_sub(TRUST_SKEW).unwrap_or(now);
        self.positive
            .get(&name)
            .is_some_and(|e| e.is_trusted(now) || e.is_trusted(earlier))
    }

    fn cached(&self, name: &str) -> Option<Verdict> {
        let now = Instant::now();
        let positive = self.positive.get(name);
        if let Some(e) = &positive {
            if e.is_trusted(now)
                && (e.is_fresh(now)
                    // Serving stale: keep serving it without a lookup while
                    // the transient failure that started it is cached, so
                    // refreshes are retried at the negative TTL, not on
                    // every request.
                    || self
                        .negative
                        .get(name)
                        .is_some_and(|n| n.is_fresh(now)))
            {
                return Some(e.verdict.clone());
            }
        }
        if let Some(e) = self.negative.get(name) {
            if e.is_fresh(now) {
                return Some(e.verdict.clone());
            }
        }
        None
    }

    /// Resolve a normalized, non-excluded hostname: cache first, else a
    /// coalesced, bounded lookup. A transient failure while an expired
    /// verification is within [`STALE_GRACE`] serves the old mapping.
    pub(crate) async fn resolve(self: &Arc<Self>, name: &str) -> Verdict {
        let verdict = match self.cached(name) {
            Some(v) => v,
            None => self
                .lookup_shared(name.to_string(), LaneKind::Serve)
                .await
                .verdict
                .clone(),
        };
        // A cached transient failure gets the same serve-stale treatment as a
        // fresh one.
        match verdict {
            Verdict::Transient(why) => self.stale_or(name, Verdict::Transient(why)),
            other @ (Verdict::Verified(_) | Verdict::Rejected(_)) => other,
        }
    }

    /// After a transient failure: the expired positive entry if it is still
    /// within its grace period (marking it as served stale), else `fallback`.
    fn stale_or(&self, name: &str, fallback: Verdict) -> Verdict {
        let now = Instant::now();
        match self.positive.get(name) {
            Some(e) if e.within_grace(now) => {
                if !e
                    .serving_stale
                    .swap(true, std::sync::atomic::Ordering::AcqRel)
                {
                    tracing::info!(
                        host = %name,
                        "Custom domain refresh failed; serving the previous mapping"
                    );
                }
                e.verdict.clone()
            }
            _ => fallback,
        }
    }

    /// Diagnose `domain` with a fresh lookup that bypasses this module's
    /// caches (hickory's and the system resolver's caches still apply), so a
    /// customer who has just fixed their DNS sees the fix at once. The result
    /// is not cached anywhere. Lookups come from their own small pool
    /// ([`MAX_CONCURRENT_DIAGNOSES`]) and coalesce only with other checks, so
    /// checks can neither starve serving nor change what it serves.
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
        self.lookup_shared(name, LaneKind::Check)
            .await
            .diagnosis
            .clone()
    }

    /// The `ask` endpoint's verdict for `name`: its own cache, else a lookup
    /// from its own pool. Never reads or writes the serving caches.
    async fn ask_verdict(self: &Arc<Self>, name: &str) -> Verdict {
        if let Some(e) = self.ask_cache.get(name) {
            if e.is_fresh(Instant::now()) {
                return e.verdict.clone();
            }
        }
        // Renewals of approved names are not rate limited, and neither is
        // joining a lookup already in progress.
        if !self.cert_budget.is_approved(name)
            && !self.ask.inflight.contains_key(name)
            && !record_in_window(
                &self.ask_rate,
                registered_domain(name),
                ASK_RATE_WINDOW,
                (),
                |events| events.len() < ASK_RATE_PER_DOMAIN,
            )
        {
            tracing::info!(host = %name, "Custom domain: too many lookups for this domain");
            return Verdict::Transient("too many lookups for this domain; try again".into());
        }
        self.lookup_shared(name.to_string(), LaneKind::Ask)
            .await
            .verdict
            .clone()
    }

    /// Whether `name`'s parent domain answers a random label (wildcard DNS).
    /// `None` when that is not known: the probe failed transiently or no
    /// `ask` permit was free.
    async fn served_by_wildcard(self: &Arc<Self>, name: &str) -> Option<bool> {
        let Some(parent) = parent_domain(name) else {
            return Some(false);
        };
        if let Some(known) = self.cert_budget.wildcard_parents.get(parent) {
            return Some(known);
        }
        let _slot = self.try_slot(name, LaneKind::Ask)?;
        let probe = format!("{TXT_LABEL}.{}.{parent}", random_label());
        let wildcard = match with_query_timeout(self.dns.lookup_txt(probe)).await {
            Ok(answer) => parse_txt_records(&answer.data).is_ok(),
            Err(DnsError::NotFound) => false,
            Err(DnsError::Transient(_)) => return None,
        };
        self.cert_budget
            .wildcard_parents
            .insert(parent.to_string(), wildcard);
        Some(wildcard)
    }

    /// A slot in `kind`'s pool for `name`, unless the pool or `name`'s
    /// registered domain is at its limit.
    fn try_slot(self: &Arc<Self>, name: &str, kind: LaneKind) -> Option<Slot> {
        let lane = self.lane(kind);
        let domain = registered_domain(name).to_string();
        let mut held = lane.held.entry(domain.clone()).or_insert(0);
        if *held >= lane.per_domain {
            return None;
        }
        let Ok(permit) = lane.permits.clone().try_acquire_owned() else {
            drop(held);
            lane.held.remove_if(&domain, |_, n| *n == 0);
            return None;
        };
        *held += 1;
        drop(held);
        Some(Slot {
            domains: Arc::clone(self),
            domain,
            lane: kind,
            _permit: permit,
        })
    }

    /// Join the in-flight lookup for `name`, or start one if a slot is
    /// free.
    async fn lookup_shared(self: &Arc<Self>, name: String, kind: LaneKind) -> Arc<LookupReport> {
        let lane = self.lane(kind);
        // The entry API holds the shard lock from the check to the insert, so
        // two callers can never both start a lookup for one name. The task is
        // spawned on the first poll of the shared future, below, after the
        // lock is released; that poll happens before this function first
        // yields, so the lookup still always runs.
        let fut = match lane.inflight.entry(name.clone()) {
            dashmap::Entry::Occupied(e) => e.get().clone(),
            dashmap::Entry::Vacant(slot) => {
                let Some(permit) = self.try_slot(&name, kind) else {
                    // Fail fast: queueing would let a flood of random names
                    // hold every request open.
                    return Arc::new(self.busy_report(&name));
                };
                let guard = InflightGuard {
                    domains: Arc::clone(self),
                    host: name.clone(),
                    lane: kind,
                };
                let targets = self.targets.clone();
                let task_name = name.clone();
                let shared = async move {
                    // Run the lookup as its own task so it always completes
                    // (and releases its permit) even if every waiting request
                    // goes away.
                    let handle = crate::config::GlobalExecutor::spawn(async move {
                        let _permit = permit;
                        let this = Arc::clone(&guard.domains);
                        let report = this.lookup_with_timeout(&guard.host).await;
                        match kind {
                            LaneKind::Serve => this.store(&guard.host, &report),
                            LaneKind::Ask => this.store_ask(&guard.host, &report),
                            LaneKind::Check => {}
                        }
                        drop(guard);
                        Arc::new(report)
                    });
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
        let verdict = report.verdict.clone();
        match &report.verdict {
            Verdict::Verified(_) => {
                self.negative.invalidate(name);
                let entry = CachedEntry::new(verdict, report.ttl, report.ttl + STALE_GRACE);
                self.positive.insert(name.to_string(), Arc::new(entry));
            }
            Verdict::Rejected(_) => {
                // A definite "no" withdraws any earlier verification at once,
                // stale or not.
                self.positive.invalidate(name);
                let entry = CachedEntry::new(verdict, report.ttl, report.ttl);
                self.negative.insert(name.to_string(), Arc::new(entry));
            }
            Verdict::Transient(_) => {
                // Leaves any positive entry alone: `resolve` decides whether
                // it is still within its grace period.
                let entry = CachedEntry::new(verdict, report.ttl, report.ttl);
                self.negative.insert(name.to_string(), Arc::new(entry));
            }
        }
    }

    fn store_ask(&self, name: &str, report: &LookupReport) {
        if report.cacheable {
            let entry = CachedEntry::new(report.verdict.clone(), report.ttl, report.ttl);
            self.ask_cache.insert(name.to_string(), Arc::new(entry));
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
            .map(|t| with_query_timeout(self.dns.lookup_ip(t.clone())))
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
                Err(DnsError::Transient(e)) => errors.push(format!("{target}: {}", bound_text(&e))),
            }
        }
        if addrs.is_empty() {
            // Nothing usable; do not cache, so the next lookup retries.
            return Err(errors.join("; "));
        }
        let error = (!errors.is_empty()).then(|| errors.join("; "));
        // While any target fails, keep the partial set only briefly, so the
        // missing target's addresses are picked up as soon as it resolves.
        let ttl = if error.is_some() {
            TRANSIENT_NEGATIVE_TTL
        } else {
            ttl.clamp(MIN_POSITIVE_TTL, MAX_POSITIVE_TTL)
        };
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
            with_query_timeout(self.dns.lookup_txt(txt_name)),
            with_query_timeout(self.dns.lookup_ip(name.to_string())),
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
                    .take(MAX_DNS_ITEMS)
                    .map(|r| bound_text(&String::from_utf8_lossy(r)))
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
                let e = bound_text(&e);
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
                let e = bound_text(&e);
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
            } else if d.target_lookup_error.is_some() {
                // A target did not resolve, so its addresses are missing from
                // the set: no overlap proves nothing yet.
                PointsStatus::TargetUnavailable
            } else {
                PointsStatus::Elsewhere
            };
            match d.points_status {
                PointsStatus::Elsewhere => {
                    definite.get_or_insert(format!(
                        "{name} does not point at {} (its addresses are not ones {} resolves to)",
                        self.targets[0], self.targets[0]
                    ));
                }
                PointsStatus::TargetUnavailable => {
                    transient.get_or_insert(format!(
                        "could not resolve every target to compare addresses: {}",
                        d.target_lookup_error.clone().unwrap_or_default()
                    ));
                }
                PointsStatus::NotChecked
                | PointsStatus::Ok
                | PointsStatus::NoAddresses
                | PointsStatus::LookupFailed => {}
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

    /// The Host is one of the node's own hosts for the verification page: a
    /// static allowed host (the exact, lowercased match
    /// `AllowedHosts::contains_static` makes) or a target, so the page is
    /// served on the public host even if the operator did not also list the
    /// target as an allowed host.
    fn is_own_host(&self, headers: &HeaderMap) -> bool {
        let Some(raw) = headers.get(header::HOST).and_then(|h| h.to_str().ok()) else {
            return false;
        };
        let lower = raw.trim().to_ascii_lowercase();
        self.static_hosts.contains(&lower)
            || normalize_hostname(&lower).is_ok_and(|n| self.targets.contains(&n))
    }

    fn classify_host(&self, uri: &Uri, headers: &HeaderMap) -> HostClass {
        let from_custom_site = headers.contains_key(CUSTOM_SITE_HEADER);
        let mut hosts = headers.get_all(header::HOST).iter();
        let (Some(raw), None) = (hosts.next(), hosts.next()) else {
            // Several Host headers are ambiguous: refuse. None at all is left
            // to the existing checks, which refuse what needs one, unless the
            // proxy says it came from the custom-domain site.
            return if headers.contains_key(header::HOST) || from_custom_site {
                HostClass::Invalid
            } else {
                HostClass::PassThrough
            };
        };
        let Ok(raw) = raw.to_str() else {
            return HostClass::Invalid;
        };
        let lower = raw.trim().to_ascii_lowercase();
        // An absolute-form request target naming another authority is
        // ambiguous about which host the request is for: refuse it.
        if let Some(authority) = uri.authority() {
            if !authority.as_str().eq_ignore_ascii_case(&lower) {
                return HostClass::Invalid;
            }
        }
        if from_custom_site {
            // Relayed by the proxy's custom-domain site: whatever the Host
            // says, it is never one of the node's own hosts.
            return match normalize_hostname(&lower) {
                Ok(name) if !self.excluded.contains(&name) => HostClass::Custom(name),
                _ => HostClass::Invalid,
            };
        }
        let is_local = crate::client_events::websocket::parse_host_header_ip(&lower).is_some()
            || is_localhost_host(&lower);
        if is_local && has_forwarding_header(headers) {
            // A proxied request claiming a local Host: the proxy's routing and
            // the Host disagree, so a client could reach node pages through a
            // public site. Refuse rather than guess.
            return HostClass::Misdirected;
        }
        if self.static_hosts.contains(&lower) || is_local {
            return HostClass::PassThrough;
        }
        match normalize_hostname(&lower) {
            Ok(name) if self.excluded.contains(&name) => HostClass::PassThrough,
            Ok(name) => HostClass::Custom(name),
            Err(_) => HostClass::Invalid,
        }
    }
}

/// `localhost` or `localhost:<port>`.
fn is_localhost_host(lower: &str) -> bool {
    lower == "localhost"
        || lower
            .strip_prefix("localhost:")
            .is_some_and(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

/// Any header a reverse proxy adds to a request it relays for a client.
fn has_forwarding_header(headers: &HeaderMap) -> bool {
    headers.keys().any(|k| {
        let k = k.as_str();
        k == "forwarded" || k == "x-real-ip" || k.starts_with("x-forwarded-")
    })
}

#[derive(Debug, PartialEq, Eq)]
enum HostClass {
    /// Static allowlist, IP literal, localhost or a target: today's behaviour.
    PassThrough,
    /// A syntactically valid candidate custom domain (normalized).
    Custom(String),
    /// Neither: can never be served.
    Invalid,
    /// A proxied request whose Host names this machine: answered 421.
    Misdirected,
}

/// Paths a custom host forwards unchanged. KEEP IN SYNC with the path
/// allowlist of the public host's reverse proxy (the web.freenet.org / try.freenet.org Caddy
/// site): these are the paths it exposes outside contract space, plus one
/// addition, `/freenet-notify-sw.js`. A service worker must be served from the
/// origin that registers it, and a custom domain is its own origin, so the
/// shell there can only show notifications if this path is reachable. It is a
/// static script with no node data. Pinned by
/// `tests::reserved_paths_are_exactly_the_proxy_allowlist_plus_the_service_worker`.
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
            Some(b'/') => Some(single_leading_slash(rest)),
            Some(b'?') | Some(b'#') => Some(format!("/{rest}")),
            // A longer segment that merely starts with the id.
            Some(_) => None,
        };
    }
    None
}

/// `rest` (which starts with `/`) with every leading `/` and `\` collapsed
/// to one `/`, so the result can never be read as a protocol-relative URL
/// (`//evil.example/` or `/\evil.example/`, which browsers treat alike).
fn single_leading_slash(rest: &str) -> String {
    format!("/{}", rest.trim_start_matches(['/', '\\']))
}

/// Is this request a top-level document load (a link opened in a tab, typed
/// or bookmarked)? Only `Sec-Fetch-Dest: document` counts: an iframe
/// navigation also has `Sec-Fetch-Mode: navigate` but its own destination,
/// and stays a 404.
fn is_document_navigation(headers: &HeaderMap) -> bool {
    headers
        .get("sec-fetch-dest")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("document"))
}

fn misdirected() -> Response {
    (
        StatusCode::MISDIRECTED_REQUEST,
        "This host is not served through this site.",
    )
        .into_response()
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
    let class = domains.classify_host(req.uri(), req.headers());
    if class == HostClass::Misdirected {
        return misdirected();
    }

    // Only the local front end's custom-domain site proves a certificate.
    if let HostClass::Custom(name) = &class {
        let local = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .is_some_and(|ConnectInfo(peer)| peer.ip().to_canonical().is_loopback());
        if local && req.headers().contains_key(CUSTOM_SITE_HEADER) {
            domains.cert_budget.note_served(name);
        }
    }

    if req.uri().path() == AUTHORIZE_PATH && !matches!(class, HostClass::Custom(_)) {
        if !is_local_ask_request(&req) {
            return StatusCode::FORBIDDEN.into_response();
        }
        return authorize(&domains, req.uri()).await;
    }

    // The verification page lives on the node's own hosts only. On a custom
    // host these paths fall through to the rewrite below (contract space).
    if let Some(endpoint) = page::endpoint_for(req.uri().path()) {
        if matches!(class, HostClass::PassThrough) && domains.is_own_host(req.headers()) {
            return page::serve(&domains, endpoint, req.method(), req.uri()).await;
        }
    }

    let name = match class {
        HostClass::PassThrough => return next.run(req).await,
        HostClass::Invalid | HostClass::Misdirected => {
            return not_set_up_page(domains.public_origin());
        }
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
                // A link followed to another app: send the browser to that
                // app on the public origin. Anything else (fetches, iframes,
                // subresources) gets a plain 404.
                if is_document_navigation(req.headers()) && req.method() == axum::http::Method::GET
                {
                    let target = format!(
                        "{}{}",
                        domains.public_origin(),
                        req.uri()
                            .path_and_query()
                            .map(|pq| pq.as_str())
                            .unwrap_or(&path)
                    );
                    if let Ok(v) = HeaderValue::from_str(&target) {
                        let mut resp = StatusCode::FOUND.into_response();
                        resp.headers_mut().insert(header::LOCATION, v);
                        resp.headers_mut()
                            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                        return resp;
                    }
                }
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
/// peer, IP-literal or `localhost` Host, and none of the headers the proxy
/// adds to requests it relays for browsers (forwarding headers and
/// [`CUSTOM_SITE_HEADER`]).
fn is_local_ask_request(req: &Request) -> bool {
    let Some(ConnectInfo(peer)) = req.extensions().get::<ConnectInfo<SocketAddr>>() else {
        return false;
    };
    if !peer.ip().to_canonical().is_loopback() {
        return false;
    }
    let headers = req.headers();
    let Some(host) = headers.get(header::HOST).and_then(|h| h.to_str().ok()) else {
        return false;
    };
    let host = host.trim().to_ascii_lowercase();
    let is_local_host = crate::client_events::websocket::parse_host_header_ip(&host).is_some()
        || is_localhost_host(&host);
    is_local_host && !has_forwarding_header(headers) && !headers.contains_key(CUSTOM_SITE_HEADER)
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
    let refuse = || StatusCode::FORBIDDEN.into_response();
    let budget = &domains.cert_budget;
    let ok = || {
        if budget.count_approval(&name) {
            (StatusCode::OK, "ok").into_response()
        } else {
            tracing::warn!(
                host = %name,
                "Custom domain certificate refused: asked too often this hour"
            );
            StatusCode::FORBIDDEN.into_response()
        }
    };
    match domains.ask_verdict(&name).await {
        Verdict::Verified(_) => {}
        // A name approved before is renewed unless DNS definitely says no.
        // The ACME validation that follows proves the name reaches this
        // server, so a busy or failing ask lane (a handshake flood, a DNS
        // outage) must not block renewals.
        Verdict::Transient(_) if budget.is_approved(&name) => return ok(),
        Verdict::Rejected(_) | Verdict::Transient(_) => return refuse(),
    }
    if budget.is_approved(&name) {
        return ok();
    }
    // A new name. Caddy retries a refused one later. Check the overall budget
    // first, so a refused name does not cost a probe.
    if !budget.has_room(&name, false) {
        tracing::warn!(
            host = %name,
            "Custom domain certificate refused: too many new names this hour"
        );
        return refuse();
    }
    let Some(wildcard) = domains.served_by_wildcard(&name).await else {
        tracing::debug!(host = %name, "Custom domain wildcard probe failed; refusing for now");
        return refuse();
    };
    if budget.approve(&name, wildcard) {
        ok()
    } else {
        tracing::warn!(
            host = %name,
            wildcard,
            "Custom domain certificate refused: too many new names this hour"
        );
        refuse()
    }
}

mod page;
// Test-only static DNS. Never in a release build (`debug_assertions` is off
// there) and never in a build without the `testing` feature. Do not widen
// this cfg: see `test_dns.rs`.
#[cfg(all(debug_assertions, feature = "testing"))]
pub(crate) mod test_dns;
#[cfg(test)]
mod tests;
