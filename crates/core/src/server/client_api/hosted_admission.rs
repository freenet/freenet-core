//! Hosted-mode admission control: a cap on concurrently active hosted users,
//! and the "busy" page served instead of the shell when the cap is reached
//! (#5773, part of #4381).
//!
//! A hosted node runs every visitor's delegates and contract operations on its
//! own executor, so its cost grows with the number of people using it at once.
//! The per-IP and per-user rate limits bound how fast ONE visitor can act; they
//! do nothing against a crowd of ordinary visitors arriving together. This
//! module bounds the crowd. Off by default (`--hosted-max-active-users 0`); an
//! operator turns it on with a cap sized for their machine.
//!
//! # What is counted
//!
//! An *active user* is a distinct [`UserId`] with at least one open client-API
//! WebSocket. Each admitted connection holds an [`ActiveUserGuard`]; the user
//! stops counting when their last connection closes. A user with several tabs
//! counts once. An idle open tab counts: it holds its subscriptions and
//! delegates on this node. A connection whose client vanished without closing
//! counts until the reverse proxy notices (its writes of the node's 30 s pings
//! fail, typically within the TCP retransmission timeout).
//!
//! The `UserId` comes from the client's own `userToken`, so on its own the cap
//! bounds distinct tokens, not distinct people. The per-source limit below is
//! what stops one client from filling the cap with invented tokens.
//!
//! # Gates
//!
//! * **Page gate** ([`HostedAdmission::admits_visitor`]): a shell page load
//!   is refused with the busy page once `max_users` users are active. The page
//!   is served before any contract fetch or token mint, so a refused visitor
//!   costs the node one small response. A *returning* visitor (one presenting
//!   a still-registered shell token for the same app: a reload, a deep link
//!   inside the app, the shell's own recovery reload) is admitted up to the
//!   connection cap instead, so an active user is not shut out of the app they
//!   are using until the connection cap itself is reached (the token does not
//!   say whether its holder is still connected, and a visitor refused a
//!   connection there must reach the busy page). Either way, a visitor whose
//!   source address already holds its share of active users is refused too,
//!   the same rule the connection gate applies, so a visitor the connection
//!   gate would refuse is not served a shell that cannot connect. For the same
//!   reason an active user reloading from an address at its share also gets
//!   the busy page; their open tabs keep working.
//! * **Connection gate** ([`HostedAdmission::admit_connection`]): a user who is
//!   already active is always admitted (another tab, a reconnect). A NEW user is
//!   admitted up to `max_users` plus headroom, and only while their source
//!   address has fewer than the per-source limit of distinct active users. The
//!   headroom covers visitors who were shown the shell just before the cap was
//!   reached and connect a moment later.
//!
//! A refused connection is upgraded and closed at once with the shell's
//! trusted recovery code (4401), because a browser cannot read the status of a
//! refused upgrade. The shell answers that code with a bounded reload, and the
//! reload lands on the page gate, which refuses whatever the connection gate
//! refused (the connection cap, or the source's share), so the visitor sees
//! the busy page rather than an app that never connects.
//!
//! A user's slot is released when their last connection closes, with no grace
//! period: at the connection cap, a user whose only connection drops can lose
//! the slot to someone else before reconnecting, and then sees the busy page.
//!
//! # Source address
//!
//! Behind the TLS-terminating reverse proxy a hosted node requires, every
//! connection comes from loopback, so the client's address must come from the
//! proxy: [`CLIENT_IP_HEADER`], honoured only from a loopback peer (the same
//! trust rule as `X-Forwarded-Proto`). The proxy MUST overwrite it, never pass a
//! client's value through. IPv6 addresses are grouped by /56, the block a
//! residential subscriber is commonly assigned; a subscriber holding a /48
//! still gets one share per /56 in it. Without a usable header the per-source
//! limit is off, and the node says so once in its log.
//!
//! A returning visitor is anyone presenting a shell token minted for the same
//! app in the last 24 hours, connected or not. That lets them through the page
//! gate up to the connection cap, which costs the node a contract fetch and a
//! token mint, as a node without the cap would; it does not let them past the
//! connection gate or their source's share.
//!
//! # Scope
//!
//! One pool covers everything the node hosts, custom domains included: a crowd
//! on one app turns visitors to every app away. `?__sandbox=1` iframe loads and
//! app assets are not gated, so an admitted user's app keeps working; a client
//! requesting them directly gets contract content, not a connection.

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;

use crate::client_events::client_peer::ClientPeer;
use crate::server::ApiVersion;
use crate::wasm_runtime::UserId;

/// Default cap on concurrently active hosted users: `0`, no cap. A useful cap
/// depends on the machine and on what the hosted apps cost, so an operator sets
/// one with `--hosted-max-active-users` rather than inheriting a guess.
pub const DEFAULT_HOSTED_MAX_ACTIVE_USERS: u64 = 0;

/// Header carrying the client's address, set by the reverse proxy. See the
/// module docs.
pub(crate) const CLIENT_IP_HEADER: &str = "x-freenet-client-ip";

/// `Retry-After` on the busy page, in seconds. Slots are freed only as users
/// close their tabs, so a crowd can hold the cap for a long time; this is a
/// polite interval to try again, not a promise.
const RETRY_AFTER_SECS: u64 = 120;

/// The connection gate admits new users up to `max_users + max_users / 4`
/// (at least one more than `max_users`). See the module docs.
const HEADROOM_DIVISOR: usize = 4;

/// One source address may hold at most `max_users / 20` distinct active users
/// (at least [`MIN_USERS_PER_SOURCE`]), so filling a cap of 200 takes at least
/// 20 addresses. A household or office behind one address rarely has more than
/// a few people using one hosted node at the same moment.
const PER_SOURCE_DIVISOR: usize = 20;
const MIN_USERS_PER_SOURCE: usize = 4;

/// Refusals are reported at most this often, so a crowd at the cap writes one
/// log line a minute rather than one per visitor.
const REFUSAL_REPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// Port a visitor's own Freenet peer serves its client API on by default. The
/// busy page links there, so it must be the DEFAULT port, never this hosted
/// node's own (which is not the visitor's). Mirrors `default_ws_api_port()`.
const VISITOR_LOCAL_PORT: u16 = 7509;

/// Where the busy page sends people to install Freenet.
const INSTALL_URL: &str = "https://freenet.org/quickstart/";

/// The busy page's only script. It copies the URL fragment, which never
/// reaches the server, onto the local link, so a hash-routed app keeps its
/// place; and points the retry link at this page's URL without the shell's
/// `_freload` stamp (a retry carrying a spent stamp would get no recovery
/// reload if refused again) and with the fragment. The link is prefixed with
/// the page's origin: on a custom domain the path can begin with `//`, which
/// on its own would name another host. Without the script the retry link
/// is `href=""`, a plain reload. [`BUSY_PAGE_SCRIPT_CSP_HASH`] must be its
/// SHA-256; a test checks it.
const BUSY_PAGE_SCRIPT: &str = "var h=location.hash,a=document.getElementById(\"local\"),\
r=document.getElementById(\"retry\");if(a&&h)a.href=a.href.split(\"#\")[0]+h;\
if(r){var q=location.search.slice(1).split(\"&\").filter(function(p){\
return p&&p.split(\"=\")[0]!==\"_freload\"}).join(\"&\");\
r.href=location.origin+location.pathname+(q?\"?\"+q:\"\")+h}";
const BUSY_PAGE_SCRIPT_CSP_HASH: &str = "sha256-a2nwOS4CmyPeXpWUccwMKcek/fWT+39z8hUb7zXWflo=";

/// The client's source address for the per-source limit, carried from the
/// `connection_info` middleware to the WebSocket handler. `None`: unknown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ClientSource(pub(crate) Option<IpAddr>);

/// Shared admission state for one hosted node. Cheap to clone.
#[derive(Clone)]
pub(crate) struct HostedAdmission(Arc<Inner>);

struct Inner {
    max_users: usize,
    connection_cap: usize,
    users_per_source: usize,
    /// Number of entries in `users`. Incremented while holding the shard guard
    /// of the entry about to be inserted, so it never exceeds the cap;
    /// decremented just after an entry is removed. A reservation rolled back
    /// for the source's share, and a release between removing its entry and
    /// decrementing, briefly count one more user than the map holds, so a
    /// concurrent admission at the boundary can be refused for a slot that is
    /// free a moment later. Never the other way: the cap is never exceeded.
    active: AtomicUsize,
    /// Per active user: open connections, and the source it was admitted from.
    users: DashMap<UserId, ActiveUser>,
    /// Distinct active users per source. Locked only while a `users` entry is
    /// held or just released, never the other way round, so the two maps
    /// cannot deadlock.
    sources: DashMap<IpAddr, usize>,
    refused_pages: AtomicU64,
    refused_connections: AtomicU64,
    refused_pages_by_source: AtomicU64,
    refused_connections_by_source: AtomicU64,
    warned_no_source: AtomicBool,
    /// When refusals were last reported. Real clock: this is request state in
    /// the client API's HTTP layer, which the simulation does not drive (see
    /// the `tokio::time::Instant` exception in `.claude/rules/code-style.md`).
    last_report: std::sync::Mutex<Option<tokio::time::Instant>>,
}

struct ActiveUser {
    open: u32,
    source: Option<IpAddr>,
}

/// Held for the life of one admitted client-API connection. Dropping it
/// releases the connection, and the user's slot with their last one.
pub(crate) struct ActiveUserGuard {
    admission: HostedAdmission,
    user: UserId,
}

/// What the shell handlers hand the page gate.
#[derive(Clone, Copy)]
pub(crate) struct ShellGate<'a> {
    pub(crate) admission: &'a HostedAdmission,
    /// The request presented a live shell token for this same app.
    pub(crate) returning_visitor: bool,
    /// The client's address, as the connection gate will see it.
    pub(crate) source: ClientSource,
}

impl HostedAdmission {
    /// `None` when `max_users` is 0, meaning no cap.
    pub(crate) fn new(max_users: u64) -> Option<Self> {
        let max_users = usize::try_from(max_users).unwrap_or(usize::MAX);
        if max_users == 0 {
            return None;
        }
        let headroom = (max_users / HEADROOM_DIVISOR).max(1);
        Some(Self(Arc::new(Inner {
            max_users,
            connection_cap: max_users.saturating_add(headroom),
            users_per_source: (max_users / PER_SOURCE_DIVISOR).max(MIN_USERS_PER_SOURCE),
            active: AtomicUsize::new(0),
            users: crate::util::compact_dashmap(),
            sources: crate::util::compact_dashmap(),
            refused_pages: AtomicU64::new(0),
            refused_connections: AtomicU64::new(0),
            refused_pages_by_source: AtomicU64::new(0),
            refused_connections_by_source: AtomicU64::new(0),
            warned_no_source: AtomicBool::new(false),
            last_report: std::sync::Mutex::new(None),
        })))
    }

    /// Distinct users with at least one open connection.
    pub(crate) fn active_users(&self) -> usize {
        self.0.active.load(Ordering::Acquire)
    }

    /// Page gate: whether a visitor may be served the shell. A returning
    /// visitor is admitted up to the connection cap, anyone else up to
    /// `max_users`, and neither when their source already holds its share of
    /// active users. Records and reports a refusal when not.
    pub(crate) fn admits_visitor(&self, returning_visitor: bool, source: ClientSource) -> bool {
        let limit = if returning_visitor {
            self.0.connection_cap
        } else {
            self.0.max_users
        };
        if self.active_users() >= limit {
            self.refuse(&self.0.refused_pages);
            return false;
        }
        if let Some(ip) = source.0
            && self
                .0
                .sources
                .get(&source_key(ip))
                .is_some_and(|held| *held >= self.0.users_per_source)
        {
            self.refuse(&self.0.refused_pages_by_source);
            return false;
        }
        true
    }

    /// Connection gate. `None` means refused: the user is not already active,
    /// and either the node is at its connection cap or `source` already holds
    /// its share of active users.
    pub(crate) fn admit_connection(
        &self,
        user: UserId,
        source: Option<IpAddr>,
    ) -> Option<ActiveUserGuard> {
        let source = source.map(source_key);
        match self.0.users.entry(user) {
            Entry::Occupied(mut existing) => {
                let entry = existing.get_mut();
                entry.open = entry.open.saturating_add(1);
            }
            Entry::Vacant(slot) => {
                // Reserve the slot under the shard guard, so concurrent
                // admissions can never take `active` past the cap.
                let cap = self.0.connection_cap;
                let reserved = self
                    .0
                    .active
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                        (n < cap).then_some(n + 1)
                    });
                if reserved.is_err() {
                    drop(slot);
                    return self.refuse_connection(&self.0.refused_connections);
                }
                match source {
                    Some(source) => {
                        let mut held = self.0.sources.entry(source).or_insert(0);
                        if *held >= self.0.users_per_source {
                            drop(held);
                            drop(slot);
                            self.0.active.fetch_sub(1, Ordering::AcqRel);
                            return self.refuse_connection(&self.0.refused_connections_by_source);
                        }
                        *held += 1;
                    }
                    None => self.warn_no_source(),
                }
                slot.insert(ActiveUser { open: 1, source });
            }
        }
        Some(ActiveUserGuard {
            admission: self.clone(),
            user,
        })
    }

    fn refuse_connection(&self, counter: &AtomicU64) -> Option<ActiveUserGuard> {
        self.refuse(counter);
        None
    }

    fn refuse(&self, counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
        self.report_refusals();
    }

    fn warn_no_source(&self) {
        if !self.0.warned_no_source.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "Hosted active-user cap: a connection arrived without a client address \
                 (the reverse proxy sets no X-Freenet-Client-IP header), so the per-source \
                 limit does not apply and one client can take many slots"
            );
        }
    }

    fn release(&self, user: &UserId) {
        let Entry::Occupied(mut existing) = self.0.users.entry(*user) else {
            return;
        };
        if existing.get().open > 1 {
            existing.get_mut().open -= 1;
            return;
        }
        let gone = existing.remove();
        if let Some(source) = gone.source
            && let Entry::Occupied(mut held) = self.0.sources.entry(source)
        {
            if *held.get() <= 1 {
                held.remove();
            } else {
                *held.get_mut() -= 1;
            }
        }
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }

    /// Logs the refusal counts at INFO, at most once per
    /// [`REFUSAL_REPORT_INTERVAL`], so an operator can see the node is turning
    /// visitors away (INFO survives `release_max_level_info`).
    fn report_refusals(&self) {
        // Contended (or poisoned) means skip this report; the next refusal
        // after the interval reports the totals.
        let Ok(mut last) = self.0.last_report.try_lock() else {
            return;
        };
        let now = tokio::time::Instant::now();
        if last.is_some_and(|at| now.duration_since(at) < REFUSAL_REPORT_INTERVAL) {
            return;
        }
        *last = Some(now);
        tracing::info!(
            active_users = self.active_users(),
            max_users = self.0.max_users,
            connection_cap = self.0.connection_cap,
            users_per_source = self.0.users_per_source,
            refused_pages_total = self.0.refused_pages.load(Ordering::Relaxed),
            refused_pages_by_source_total = self.0.refused_pages_by_source.load(Ordering::Relaxed),
            refused_connections_total = self.0.refused_connections.load(Ordering::Relaxed),
            refused_connections_by_source_total =
                self.0.refused_connections_by_source.load(Ordering::Relaxed),
            "Hosted active-user cap: refusing visitors. Busy pages and 4401-closed \
             connections are counted per reason: the cap (refused_pages, \
             refused_connections) or one address holding its share \
             (*_by_source), which can happen far below the cap behind a shared address"
        );
    }
}

impl Drop for ActiveUserGuard {
    fn drop(&mut self) {
        self.admission.release(&self.user);
    }
}

/// The admission state a node installs: only in hosted mode, and only with a
/// non-zero cap.
pub(crate) fn for_node(hosted_mode: bool, max_users: u64) -> Option<HostedAdmission> {
    if hosted_mode {
        HostedAdmission::new(max_users)
    } else {
        None
    }
}

/// The client's address: from [`CLIENT_IP_HEADER`] when the peer is on this
/// host ([`ClientPeer::is_same_host`]: the reverse proxy; IPv4-mapped loopback
/// counts, as it does for the token gate), otherwise the peer's own address.
/// `None` when the peer is unknown, or on this host without a usable header.
pub(crate) fn client_source(peer: Option<ClientPeer>, headers: &HeaderMap) -> ClientSource {
    ClientSource(match peer {
        Some(peer) if peer.is_same_host() => {
            let mut values = headers.get_all(CLIENT_IP_HEADER).iter();
            match (values.next(), values.next()) {
                (None, _) => None,
                // Two copies mean the proxy appended rather than overwrote,
                // so one of them may be the client's own: trust neither.
                (Some(_), Some(_)) => {
                    warn_unusable_header();
                    None
                }
                (Some(value), None) => {
                    let parsed = value
                        .to_str()
                        .ok()
                        .and_then(|v| v.trim().parse::<IpAddr>().ok());
                    if parsed.is_none() {
                        warn_unusable_header();
                    }
                    parsed
                }
            }
        }
        other => other.and_then(|p| p.ip()),
    })
}

/// Logs once per process that the proxy sends [`CLIENT_IP_HEADER`] in a form
/// that is not one address (`ip:port`, a list, or a second copy from a proxy
/// that appends),
/// which leaves the per-source limit off for those requests.
fn warn_unusable_header() {
    static WARNED: AtomicBool = AtomicBool::new(false);
    if !WARNED.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            "Hosted active-user cap: the reverse proxy sent an X-Freenet-Client-IP header \
             that is not a single IP address, so the per-source limit does not apply to \
             that request. Set it to the client's address alone, overwriting any value \
             the client sent (Caddy: header_up X-Freenet-Client-IP {{client_ip}})"
        );
    }
}

/// IPv4 as is (IPv4-mapped IPv6 included); IPv6 by its /56.
fn source_key(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6((u128::from(v6) & !((1u128 << 72) - 1)).into()),
        },
    }
}

/// The busy page served in place of the shell: 503 with `Retry-After`, a small
/// self-contained HTML document (inline CSS, one hash-pinned inline script,
/// one image from freenet.org), linking to the install page and to the same
/// app on the visitor's own peer.
///
/// `local_path` is the app's path and query as the shell would have served
/// them, already validated and stripped of sensitive parameters by
/// `build_canonical_shell_url`.
pub(crate) fn busy_page_response(local_path: &str) -> Response {
    let local_url = format!("http://127.0.0.1:{VISITOR_LOCAL_PORT}{local_path}");
    let html = BUSY_PAGE_TEMPLATE
        .replace("{{SCRIPT}}", BUSY_PAGE_SCRIPT)
        .replace("{{INSTALL_URL}}", INSTALL_URL)
        .replace("{{LOCAL_URL}}", &escape_html_attr(&local_url));
    let mut response = (StatusCode::SERVICE_UNAVAILABLE, html).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    headers.insert(header::RETRY_AFTER, HeaderValue::from(RETRY_AFTER_SECS));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    // Built from constants only, so it always parses as a header value.
    if let Ok(csp) = HeaderValue::from_str(&format!(
        "default-src 'none'; script-src '{BUSY_PAGE_SCRIPT_CSP_HASH}'; \
         style-src 'unsafe-inline'; img-src https://freenet.org; \
         base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    )) {
        headers.insert(header::CONTENT_SECURITY_POLICY, csp);
    }
    headers.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
}

/// The `local_path` [`busy_page_response`] expects, for a contract root or
/// sub-page. `None` when the key or sub-path is invalid; the caller then links
/// the app root instead, or the visitor's node home page. The shell's `_freload`
/// recovery stamp is dropped: it means nothing to the visitor's own peer.
pub(crate) fn busy_page_local_path(
    key: &str,
    api_version: ApiVersion,
    sub_path: Option<&str>,
    query_string: Option<&str>,
) -> Option<String> {
    let query = query_string.map(|qs| {
        qs.split('&')
            .filter(|p| !super::is_recovery_stamp_param(p))
            .collect::<Vec<_>>()
            .join("&")
    });
    super::build_canonical_shell_url(key, api_version, sub_path, query.as_deref()).ok()
}

fn escape_html_attr(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            _ => out.push(ch),
        }
    }
    out
}

const BUSY_PAGE_TEMPLATE: &str = include_str!("hosted_admission/busy.html");

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

    fn tcp(ip: IpAddr) -> ClientPeer {
        ClientPeer::Tcp(SocketAddr::new(ip, 40000))
    }

    fn valid_key() -> String {
        freenet_stdlib::prelude::ContractInstanceId::new([0u8; 32]).to_string()
    }

    fn user(n: u8) -> UserId {
        UserId::new([n; 32])
    }

    fn ip(n: u8) -> Option<IpAddr> {
        Some(IpAddr::V4(Ipv4Addr::new(203, 0, 113, n)))
    }

    fn body_of(response: Response) -> String {
        let body =
            futures::executor::block_on(axum::body::to_bytes(response.into_body(), usize::MAX))
                .unwrap();
        String::from_utf8(body.to_vec()).unwrap()
    }

    #[test]
    fn zero_means_no_cap() {
        assert!(HostedAdmission::new(0).is_none());
        assert_eq!(DEFAULT_HOSTED_MAX_ACTIVE_USERS, 0, "off unless configured");
    }

    #[test]
    fn only_a_hosted_node_with_a_cap_installs_admission() {
        assert!(for_node(true, 5).is_some());
        assert!(for_node(true, 0).is_none());
        assert!(for_node(false, 5).is_none());
    }

    #[test]
    fn the_page_gate_closes_at_the_cap_and_reopens_when_a_user_leaves() {
        let admission = HostedAdmission::new(2).unwrap();
        assert!(admission.admits_visitor(false, ClientSource(None)));
        let a = admission.admit_connection(user(1), ip(1)).unwrap();
        assert!(
            admission.admits_visitor(false, ClientSource(None)),
            "one of two slots used"
        );
        let _b = admission.admit_connection(user(2), ip(2)).unwrap();
        assert_eq!(admission.active_users(), 2);
        assert!(
            !admission.admits_visitor(false, ClientSource(None)),
            "at the cap"
        );
        assert_eq!(admission.0.refused_pages.load(Ordering::Relaxed), 1);
        drop(a);
        assert_eq!(admission.active_users(), 1);
        assert!(
            admission.admits_visitor(false, ClientSource(None)),
            "a slot was freed"
        );
    }

    #[test]
    fn a_returning_visitor_passes_the_page_gate_up_to_the_connection_cap() {
        // max 4 => connection cap 5.
        let admission = HostedAdmission::new(4).unwrap();
        let mut held: Vec<_> = (1..=4)
            .map(|n| admission.admit_connection(user(n), ip(n)).unwrap())
            .collect();
        assert!(
            !admission.admits_visitor(false, ClientSource(None)),
            "a new visitor is refused"
        );
        assert!(
            admission.admits_visitor(true, ClientSource(None)),
            "a returning one is not"
        );
        held.push(admission.admit_connection(user(5), ip(5)).unwrap());
        assert!(
            !admission.admits_visitor(true, ClientSource(None)),
            "at the connection cap a returning visitor is refused too, so the \
             shell's recovery reload lands on the busy page"
        );
    }

    #[test]
    fn a_user_with_several_connections_counts_once_and_leaves_with_the_last() {
        let admission = HostedAdmission::new(1).unwrap();
        let first = admission.admit_connection(user(1), ip(1)).unwrap();
        let second = admission.admit_connection(user(1), ip(1)).unwrap();
        assert_eq!(admission.active_users(), 1);
        drop(first);
        assert_eq!(admission.active_users(), 1, "a connection is still open");
        drop(second);
        assert_eq!(admission.active_users(), 0);
        assert!(admission.0.users.is_empty());
        assert!(admission.0.sources.is_empty());
    }

    #[test]
    fn an_active_user_is_admitted_past_the_connection_cap_and_a_new_one_is_not() {
        // max 4 => headroom 1 => connection cap 5.
        let admission = HostedAdmission::new(4).unwrap();
        let held: Vec<_> = (1..=5)
            .map(|n| {
                admission
                    .admit_connection(user(n), ip(n))
                    .expect("under the cap")
            })
            .collect();
        assert!(
            admission.admit_connection(user(6), ip(6)).is_none(),
            "a new user is refused at the connection cap"
        );
        assert_eq!(admission.active_users(), 5, "a refusal reserves nothing");
        let extra_tab = admission
            .admit_connection(user(1), ip(1))
            .expect("an already-active user always gets another connection");
        assert_eq!(admission.active_users(), 5);
        assert_eq!(admission.0.refused_connections.load(Ordering::Relaxed), 1);
        drop(extra_tab);
        drop(held);
        assert_eq!(admission.active_users(), 0);
    }

    #[test]
    fn one_source_cannot_take_more_than_its_share() {
        // max 200 => 10 users per source.
        let admission = HostedAdmission::new(200).unwrap();
        assert_eq!(admission.0.users_per_source, 10);
        let held: Vec<_> = (1..=10)
            .map(|n| admission.admit_connection(user(n), ip(1)).unwrap())
            .collect();
        assert!(
            admission.admit_connection(user(11), ip(1)).is_none(),
            "an eleventh invented user from one address is refused"
        );
        assert_eq!(
            admission
                .0
                .refused_connections_by_source
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(admission.active_users(), 10, "the refusal reserved nothing");
        assert!(
            admission.admit_connection(user(1), ip(1)).is_some(),
            "a user already active from that address still gets another tab"
        );
        let other = admission
            .admit_connection(user(12), ip(2))
            .expect("another address is unaffected");
        drop(other);
        drop(held);
        assert!(admission.0.sources.is_empty(), "every share was returned");
        assert!(
            admission.admit_connection(user(11), ip(1)).is_some(),
            "the address has room again once its users leave"
        );
    }

    /// The page gate refuses whatever source the connection gate would refuse,
    /// so a visitor turned away by their address's share reloads onto the busy
    /// page instead of a shell whose connection is refused again (#5773 review).
    #[test]
    fn the_page_gate_refuses_a_source_that_holds_its_share() {
        let admission = HostedAdmission::new(200).unwrap(); // share 10
        let held: Vec<_> = (1..=10)
            .map(|n| admission.admit_connection(user(n), ip(1)).unwrap())
            .collect();
        let full = ClientSource(ip(1));
        let other = ClientSource(ip(2));
        assert!(admission.admit_connection(user(11), ip(1)).is_none());
        for returning in [false, true] {
            assert!(
                !admission.admits_visitor(returning, full),
                "returning={returning}: the shell would only get a refused connection"
            );
            assert!(
                admission.admits_visitor(returning, other),
                "returning={returning}: another address is unaffected"
            );
            assert!(
                admission.admits_visitor(returning, ClientSource(None)),
                "returning={returning}: no address, no per-source limit"
            );
        }
        assert_eq!(
            admission.0.refused_pages_by_source.load(Ordering::Relaxed),
            2
        );
        assert_eq!(admission.0.refused_pages.load(Ordering::Relaxed), 0);
        drop(held.into_iter().next());
        assert!(
            admission.admits_visitor(false, full),
            "one user leaving reopens the address"
        );
    }

    /// The page gate compares by source key, as the connection gate does.
    #[test]
    fn the_page_gate_groups_ipv6_like_the_connection_gate() {
        let admission = HostedAdmission::new(40).unwrap(); // share 4
        let a: IpAddr = "2001:db8:1:2::1".parse().unwrap();
        let b: IpAddr = "2001:db8:1:3::1".parse().unwrap(); // same /56
        let _held: Vec<_> = (1..=4)
            .map(|n| admission.admit_connection(user(n), Some(a)).unwrap())
            .collect();
        assert!(admission.admit_connection(user(5), Some(b)).is_none());
        assert!(!admission.admits_visitor(false, ClientSource(Some(b))));
    }

    /// A user's second connection from another address (a reconnect after a
    /// network change) does not move or double their share, and leaving
    /// returns the share they were admitted with.
    #[test]
    fn a_user_reconnecting_from_another_address_keeps_one_share() {
        let admission = HostedAdmission::new(200).unwrap();
        let first = admission.admit_connection(user(1), ip(1)).unwrap();
        let second = admission.admit_connection(user(1), ip(2)).unwrap();
        assert_eq!(admission.active_users(), 1);
        assert_eq!(
            admission.0.sources.get(&ip(1).unwrap()).map(|v| *v),
            Some(1)
        );
        assert!(admission.0.sources.get(&ip(2).unwrap()).is_none());
        drop(first);
        drop(second);
        assert!(admission.0.sources.is_empty(), "the share was returned");
        assert_eq!(admission.active_users(), 0);
    }

    #[test]
    fn the_share_is_at_least_four_and_a_twentieth_of_the_cap() {
        assert_eq!(HostedAdmission::new(1).unwrap().0.users_per_source, 4);
        assert_eq!(HostedAdmission::new(99).unwrap().0.users_per_source, 4);
        assert_eq!(HostedAdmission::new(100).unwrap().0.users_per_source, 5);
        assert_eq!(HostedAdmission::new(200).unwrap().0.users_per_source, 10);
    }

    #[test]
    fn ipv6_addresses_share_a_slot_by_their_56_and_mapped_ipv4_counts_as_ipv4() {
        let a: IpAddr = "2001:db8:1:2:aaaa::1".parse().unwrap();
        // Another /64 in the same /56: one subscriber's network.
        let b: IpAddr = "2001:db8:1:ff:ffff::9".parse().unwrap();
        let c: IpAddr = "2001:db8:1:100::1".parse().unwrap();
        assert_eq!(source_key(a), source_key(b));
        assert_ne!(
            source_key(a),
            source_key(c),
            "the next /56 is another source"
        );
        let mapped = IpAddr::V6(Ipv4Addr::new(203, 0, 113, 1).to_ipv6_mapped());
        assert_eq!(source_key(mapped), ip(1).unwrap());

        let admission = HostedAdmission::new(1).unwrap(); // share 4, cap 2
        let _x = admission.admit_connection(user(1), Some(a)).unwrap();
        assert_eq!(admission.0.sources.get(&source_key(b)).map(|v| *v), Some(1));
    }

    #[test]
    fn the_client_address_comes_from_the_header_only_behind_a_loopback_proxy() {
        let mut headers = HeaderMap::new();
        headers.insert(CLIENT_IP_HEADER, HeaderValue::from_static(" 198.51.100.7 "));
        let loopback = Some(tcp(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        let remote_ip = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
        let remote = Some(tcp(remote_ip));
        assert_eq!(
            client_source(loopback, &headers),
            ClientSource(Some("198.51.100.7".parse().unwrap()))
        );
        assert_eq!(
            client_source(Some(tcp(IpAddr::V6(Ipv6Addr::LOCALHOST))), &headers),
            ClientSource(Some("198.51.100.7".parse().unwrap()))
        );
        // A dual-stack listener reports the proxy as IPv4-mapped loopback;
        // the token gate trusts that form, so this must too.
        assert_eq!(
            client_source(
                Some(tcp(IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()))),
                &headers
            ),
            ClientSource(Some("198.51.100.7".parse().unwrap()))
        );
        assert_eq!(
            client_source(remote, &headers),
            ClientSource(Some(remote_ip)),
            "a client off-host cannot choose its own address"
        );
        assert_eq!(
            client_source(loopback, &HeaderMap::new()),
            ClientSource(None)
        );
        let mut junk = HeaderMap::new();
        junk.insert(CLIENT_IP_HEADER, HeaderValue::from_static("not-an-ip"));
        assert_eq!(client_source(loopback, &junk), ClientSource(None));
        junk.insert(
            CLIENT_IP_HEADER,
            HeaderValue::from_static("198.51.100.7:443"),
        );
        assert_eq!(
            client_source(loopback, &junk),
            ClientSource(None),
            "ip:port"
        );
        // A proxy that appends instead of overwriting forwards the client's
        // own copy as well; neither is trusted.
        let mut twice = HeaderMap::new();
        twice.append(CLIENT_IP_HEADER, HeaderValue::from_static("192.0.2.66"));
        twice.append(CLIENT_IP_HEADER, HeaderValue::from_static("198.51.100.7"));
        assert_eq!(
            client_source(loopback, &twice),
            ClientSource(None),
            "two copies"
        );
        assert_eq!(client_source(None, &headers), ClientSource(None));
    }

    #[test]
    fn a_connection_without_a_source_is_admitted_under_the_cap() {
        let admission = HostedAdmission::new(1).unwrap(); // cap 2
        let _a = admission.admit_connection(user(1), None).unwrap();
        let _b = admission.admit_connection(user(2), None).unwrap();
        assert!(admission.admit_connection(user(3), None).is_none());
        assert!(admission.0.warned_no_source.load(Ordering::Relaxed));
        assert!(admission.0.sources.is_empty());
    }

    #[test]
    fn headroom_is_at_least_one_and_a_quarter_of_the_cap() {
        assert_eq!(HostedAdmission::new(1).unwrap().0.connection_cap, 2);
        assert_eq!(HostedAdmission::new(3).unwrap().0.connection_cap, 4);
        assert_eq!(HostedAdmission::new(200).unwrap().0.connection_cap, 250);
        assert_eq!(
            HostedAdmission::new(u64::MAX).unwrap().0.connection_cap,
            usize::MAX,
            "saturates instead of overflowing"
        );
    }

    /// Concurrent admissions of distinct new users never take the count past
    /// the connection cap, and every refusal leaves nothing behind.
    #[test]
    fn concurrent_admissions_never_exceed_the_connection_cap() {
        let admission = HostedAdmission::new(40).unwrap(); // connection cap 50
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8u8)
            .map(|t| {
                let admission = admission.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    (0..25u8)
                        .filter_map(|i| {
                            let mut id = [0u8; 32];
                            id[0] = t;
                            id[1] = i;
                            // Distinct sources, so only the cap binds.
                            let source = IpAddr::V4(Ipv4Addr::new(10, 0, t, i));
                            admission.admit_connection(UserId::new(id), Some(source))
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let guards: Vec<_> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        assert_eq!(guards.len(), 50, "exactly the cap is admitted out of 200");
        assert_eq!(admission.active_users(), 50);
        assert_eq!(admission.0.users.len(), 50);
        drop(guards);
        assert_eq!(admission.active_users(), 0);
        assert!(admission.0.users.is_empty());
        assert!(admission.0.sources.is_empty());
    }

    /// The same users connecting and disconnecting from many threads at once
    /// leave the counter, the user map and the source map in agreement.
    #[test]
    fn concurrent_connects_and_disconnects_of_the_same_users_stay_consistent() {
        let admission = HostedAdmission::new(400).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8u8)
            .map(|_| {
                let admission = admission.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    for round in 0..500u32 {
                        let n = (round % 6) as u8;
                        let g = admission.admit_connection(user(n), ip(n % 3));
                        assert!(g.is_some(), "far below every limit");
                        drop(g);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(admission.active_users(), 0);
        assert!(admission.0.users.is_empty());
        assert!(admission.0.sources.is_empty());
    }

    #[test]
    fn the_busy_page_is_a_503_with_retry_after_and_links_to_install_and_the_local_peer() {
        let path = busy_page_local_path(
            &valid_key(),
            ApiVersion::V1,
            Some("rooms/abc"),
            Some("invitation=xyz&authToken=SECRET&_freload=123"),
        )
        .expect("a valid key and path");
        let response = busy_page_response(&path);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "120");
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert!(
            response.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/html")
        );
        let csp = response.headers()[header::CONTENT_SECURITY_POLICY]
            .to_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            csp,
            format!(
                "default-src 'none'; script-src '{BUSY_PAGE_SCRIPT_CSP_HASH}'; \
                 style-src 'unsafe-inline'; img-src https://freenet.org; \
                 base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
            )
        );
        assert_eq!(response.headers()[header::X_FRAME_OPTIONS], "DENY");
        assert_eq!(
            response.headers()[header::X_CONTENT_TYPE_OPTIONS],
            "nosniff"
        );
        assert_eq!(response.headers()[header::REFERRER_POLICY], "no-referrer");
        let html = body_of(response);
        assert!(html.contains(r#"href="https://freenet.org/quickstart/""#));
        let local = format!(
            r#"id="local" href="http://127.0.0.1:7509/v1/contract/web/{}/rooms/abc?invitation=xyz""#,
            valid_key()
        );
        assert!(html.contains(&local), "local link missing: {html}");
        assert!(
            !html.contains("SECRET"),
            "sensitive parameters are stripped"
        );
        let markup = html.replace(BUSY_PAGE_SCRIPT, "");
        assert!(
            !markup.contains("_freload"),
            "the recovery stamp is dropped"
        );
        assert!(
            markup.contains(r#"<a id="retry" href="">"#),
            "the retry link the script rewrites, a plain reload without it"
        );
        assert!(!html.contains("{{"), "every placeholder is filled");
        assert_eq!(
            html.matches("<script").count(),
            1,
            "exactly one script, the hash-pinned one"
        );
        assert!(html.contains(&format!("<script>{BUSY_PAGE_SCRIPT}</script>")));
        assert!(
            html.len() < 8 * 1024,
            "the busy page stays small: {} bytes",
            html.len()
        );
    }

    /// The CSP admits the inline script only if its hash matches the script's
    /// exact bytes; a one-character edit to the script must update the hash.
    #[test]
    fn the_csp_hash_is_the_sha256_of_the_inline_script() {
        use sha2::Digest;
        let digest = sha2::Sha256::digest(BUSY_PAGE_SCRIPT.as_bytes());
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut b64 = String::new();
        for chunk in digest.chunks(3) {
            let n = chunk
                .iter()
                .enumerate()
                .fold(0u32, |acc, (i, b)| acc | (u32::from(*b) << (16 - 8 * i)));
            for i in 0..4 {
                if i <= chunk.len() {
                    b64.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
                } else {
                    b64.push('=');
                }
            }
        }
        assert_eq!(BUSY_PAGE_SCRIPT_CSP_HASH, format!("sha256-{b64}"));
    }

    /// The local URL is substituted last, so a placeholder in the visitor's
    /// query stays literal text and cannot pull the script into the link.
    #[test]
    fn a_placeholder_in_the_query_is_not_expanded() {
        let path = busy_page_local_path(
            &valid_key(),
            ApiVersion::V1,
            None,
            Some("x={{SCRIPT}}&y={{INSTALL_URL}}"),
        )
        .expect("a valid key");
        let html = body_of(busy_page_response(&path));
        assert_eq!(html.matches(BUSY_PAGE_SCRIPT).count(), 1, "{html}");
        assert_eq!(html.matches(INSTALL_URL).count(), 1, "{html}");
    }

    #[test]
    fn concurrent_admissions_from_one_source_never_exceed_its_share() {
        let admission = HostedAdmission::new(1000).unwrap(); // share 50
        let share = admission.0.users_per_source;
        let admitted = std::sync::Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for t in 0..8u8 {
                let admission = &admission;
                let admitted = &admitted;
                scope.spawn(move || {
                    for n in 0..50u8 {
                        let mut id = [t; 32];
                        id[1] = n;
                        if let Some(g) = admission.admit_connection(UserId::new(id), ip(1)) {
                            admitted.lock().unwrap().push(g);
                        }
                    }
                });
            }
        });
        assert_eq!(admitted.lock().unwrap().len(), share);
        assert_eq!(admission.active_users(), share);
        assert_eq!(
            admission.0.sources.get(&ip(1).unwrap()).map(|v| *v),
            Some(share)
        );
        admitted.lock().unwrap().clear();
        assert!(admission.0.sources.is_empty());
        assert_eq!(admission.active_users(), 0);
    }

    #[test]
    fn the_local_link_is_escaped() {
        let html = body_of(busy_page_response("/v1/contract/web/k/?a=\"><script>&b='"));
        assert!(!html.contains("\"><script>"));
        assert!(html.contains("&quot;&gt;&lt;script&gt;&amp;b=&#x27;"));
    }

    #[test]
    fn invalid_keys_get_no_busy_page_path() {
        assert!(busy_page_local_path("not-a-key", ApiVersion::V1, None, None).is_none());
        assert!(busy_page_local_path(&valid_key(), ApiVersion::V1, Some("../x"), None).is_none());
    }
}
