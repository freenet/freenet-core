//! The connection a client API request arrived on.
//!
//! [`ClientPeer`] holds only what the transport recorded about the connection.
//! It does not say who the caller is. Rules that combine a peer with headers or
//! configuration (the hosted user token gate, the import gate, the app-grant
//! gates) stay with the code that applies them, and take a [`ClientPeer`]
//! instead of reading the raw socket address themselves.

use std::net::{IpAddr, SocketAddr};

use axum::extract::ConnectInfo;
use axum::http::Extensions;
use axum::http::request::Parts;

/// The connection a client API request arrived on, as the transport recorded
/// it.
///
/// Read from the request extensions with [`ClientPeer::from_extensions`], or
/// taken as an `Option<ClientPeer>` handler argument. The serve path
/// (`into_make_service_with_connect_info::<SocketAddr>` in `server.rs`)
/// installs the peer address for every connection, so it is absent only in
/// test routers built without it. A same-host check treats an absent peer as
/// not on this host, since it cannot be proven local. Other uses differ: with
/// no peer, the hosted per-address cap has no address to count and is skipped.
///
/// The representation is private, so outside tests a peer is built only from
/// the `ConnectInfo` in a request's extensions, not from a header or a
/// constant. That `ConnectInfo` is trusted as given: the serve path is what
/// installs it, and nothing checks one inserted by other code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ClientPeer(Transport);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Transport {
    /// A TCP connection, with the peer address the kernel recorded when it
    /// accepted the socket. Nothing off-host can forge a loopback address here.
    Tcp(SocketAddr),
}

impl ClientPeer {
    /// The peer of the request whose extensions these are, or `None` when the
    /// router was composed without connect info (test routers only).
    pub(crate) fn from_extensions(extensions: &Extensions) -> Option<Self> {
        extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ConnectInfo(addr)| Self(Transport::Tcp(*addr)))
    }

    /// A TCP peer at `addr`, for tests that call a gate directly.
    #[cfg(test)]
    pub(crate) const fn tcp(addr: SocketAddr) -> Self {
        Self(Transport::Tcp(addr))
    }

    /// Whether the connection was made from this host: a loopback TCP peer
    /// (`127.0.0.0/8`, `::1`, or IPv4-mapped loopback from a dual-stack
    /// socket).
    ///
    /// This proves the host, not the user: another local account, a confined
    /// app that can open a localhost socket, and a reverse proxy on this host
    /// are all the same host. See
    /// [`ConnectionScope::from_peer`](super::types::ConnectionScope::from_peer).
    pub(crate) fn is_same_host(&self) -> bool {
        match self.0 {
            Transport::Tcp(addr) => is_loopback_source(addr.ip()),
        }
    }

    /// The peer's socket address, for logs.
    pub(crate) fn socket_addr(&self) -> Option<SocketAddr> {
        match self.0 {
            Transport::Tcp(addr) => Some(addr),
        }
    }

    /// The peer's IP address, for logs and for limits keyed by network address
    /// (the hosted per-source cap).
    ///
    /// The source CIDR allow-list is the deliberate exception: the
    /// `private_network_filter` middleware in `server.rs` matches IP ranges on
    /// every request, and reads `ConnectInfo<SocketAddr>` itself.
    pub(crate) fn ip(&self) -> Option<IpAddr> {
        self.socket_addr().map(|addr| addr.ip())
    }
}

/// Whether a source IP is loopback (`127.0.0.0/8`, `::1`), after normalizing an
/// IPv4-mapped IPv6 source (`::ffff:127.0.0.1`) from a dual-stack socket.
///
/// Private on purpose: [`ClientPeer::is_same_host`] is the only way to ask, so
/// every decision that trusts a local connection (honoring a durable per-user
/// token, attesting an application identity, the owner-only routes) shares this
/// ONE definition. Two copies of "is this local" would be free to drift, and a
/// normalization fixed in one (the IPv4-mapped case) would silently not reach
/// the other.
///
/// Anything off-host cannot forge a loopback source (the kernel sets it from
/// the accepted socket), so it is a sound, non-spoofable signal that the
/// connection did not cross the network.
fn is_loopback_source(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_loopback(),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => v4.is_loopback(),
            None => v6.is_loopback(),
        },
    }
}

/// `Option<ClientPeer>` as a handler argument: the peer when the router has
/// connect info, `None` otherwise. Never rejects, so a test router without
/// connect info reaches the handler, whose checks then fail closed.
impl<S: Send + Sync> axum::extract::OptionalFromRequestParts<S> for ClientPeer {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> Result<Option<Self>, Self::Rejection> {
        Ok(ClientPeer::from_extensions(&parts.extensions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::OptionalFromRequestParts;

    fn tcp(ip: &str) -> ClientPeer {
        ClientPeer::tcp(SocketAddr::new(ip.parse().unwrap(), 40000))
    }

    #[test]
    fn same_host_is_loopback_including_ipv4_mapped() {
        for ip in [
            "127.0.0.1",
            "127.4.5.6",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:127.4.5.6",
        ] {
            assert!(tcp(ip).is_same_host(), "{ip} is this host");
        }
        for ip in [
            "0.0.0.0",
            "192.168.1.50",
            "8.8.8.8",
            "::",
            "::ffff:0.0.0.0",
            "::ffff:192.168.1.50",
            "::ffff:8.8.8.8",
            // The deprecated IPv4-compatible form is not IPv4-mapped, and no
            // socket reports a loopback peer this way.
            "::127.0.0.1",
            "fe80::1",
            "fc00::1",
            "2001:db8::1",
        ] {
            assert!(!tcp(ip).is_same_host(), "{ip} is not this host");
        }
    }

    /// The address is reported exactly as the transport recorded it, with no
    /// IPv4-mapped normalization: logs and the per-source cap get what they
    /// got when they read `ConnectInfo` themselves.
    #[test]
    fn addresses_are_reported_as_recorded() {
        for addr in ["203.0.113.7:443", "[::ffff:127.0.0.1]:5000", "[::1]:1"] {
            let addr: SocketAddr = addr.parse().unwrap();
            let peer = ClientPeer::tcp(addr);
            assert_eq!(peer.socket_addr(), Some(addr));
            assert_eq!(peer.ip(), Some(addr.ip()));
        }
    }

    /// The peer comes only from the connect-info extension the serve path
    /// installs, by either way of reading it. A request without one has no
    /// peer (and the extractor does not reject it), so every check on it fails
    /// closed. A bare `ClientPeer` extension is not a source.
    #[tokio::test]
    async fn peer_is_read_from_connect_info_only() {
        async fn read(extensions: Extensions) -> Option<ClientPeer> {
            let (mut parts, ()) = axum::http::Request::new(()).into_parts();
            parts.extensions = extensions;
            let Ok(extracted) =
                <ClientPeer as OptionalFromRequestParts<()>>::from_request_parts(&mut parts, &())
                    .await;
            assert_eq!(extracted, ClientPeer::from_extensions(&parts.extensions));
            extracted
        }

        assert_eq!(read(Extensions::new()).await, None);

        let mut ext = Extensions::new();
        ext.insert(tcp("127.0.0.1"));
        assert_eq!(read(ext).await, None);

        let addr = SocketAddr::from(([127, 0, 0, 1], 5000));
        let mut ext = Extensions::new();
        ext.insert(ConnectInfo(addr));
        assert_eq!(read(ext).await, Some(ClientPeer::tcp(addr)));
    }

    /// Production code reads the peer only through [`ClientPeer`]. A second
    /// copy of the read is a second copy of the same-host rule, free to drift:
    /// #6900 added one while the refactor that removed the others was open.
    ///
    /// The one exception is `private_network_filter` in `server.rs`, which
    /// matches IP ranges rather than asking whether the caller is local. Both
    /// allowed sites must still be found, so the scan cannot pass by seeing
    /// nothing.
    ///
    /// Scans every `.rs` file under `src/` with its inline
    /// `#[cfg(test)] mod name { .. }` blocks and comments removed, and skips
    /// test-only files by name. An out-of-line `#[cfg(test)] mod name;` does
    /// not end the scan (`client_events.rs` declares three near its top), and
    /// production code between test modules is still scanned
    /// (`client_events.rs` has several).
    ///
    /// FALSIFY: in `custom_domain_middleware`, read
    /// `req.extensions().get::<ConnectInfo<SocketAddr>>()` again (this test
    /// names the file); add such a read near the end of `client_events.rs`,
    /// or between two of its test modules; or rename
    /// `private_network_filter` (the exception is no longer found).
    #[test]
    fn production_code_reads_the_peer_only_through_client_peer() {
        use std::path::{Path, PathBuf};

        fn rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("readable source directory") {
                let path = entry.expect("readable entry").path();
                if path.is_dir() {
                    rs_files(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }
        fn test_only(rel: &str) -> bool {
            let name = rel.rsplit('/').next().unwrap_or(rel);
            rel.split('/')
                .any(|part| part == "tests" || part.ends_with("_tests"))
                || matches!(name, "tests.rs" | "test.rs" | "test_utils.rs")
                || name.ends_with("_tests.rs")
        }
        /// `text` without its inline test modules: each `#[cfg(test)]` line
        /// followed, after any other attributes, by `mod name {`, through the
        /// `}` that closes it in column 0 (the code is rustfmt-formatted, so
        /// only a top-level item ends there). A `mod name;` declaration is kept,
        /// since its body is another file, and so is production code between
        /// or after test modules.
        fn without_inline_test_mods(text: &str) -> String {
            let mut kept = String::with_capacity(text.len());
            let mut lines = text.split_inclusive('\n').peekable();
            while let Some(line) = lines.next() {
                if line.trim_end() == "#[cfg(test)]" {
                    let mut attrs = vec![line];
                    while let Some(next) = lines.next_if(|l| l.trim_start().starts_with("#[")) {
                        attrs.push(next);
                    }
                    let item = lines.peek().map_or("", |l| l.trim());
                    let is_mod = item
                        .split_once("mod ")
                        .is_some_and(|(vis, _)| vis.is_empty() || vis.starts_with("pub"));
                    if is_mod && item.ends_with('{') {
                        let closed = lines.by_ref().any(|l| l.trim_end() == "}");
                        assert!(closed, "a test module never closes in column 0");
                        continue;
                    }
                    kept.extend(attrs);
                    continue;
                }
                kept.push_str(line);
            }
            kept
        }

        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        rs_files(&root, &mut files);
        assert!(
            files.len() > 50,
            "the scan found only {} source files, so it is measuring nothing",
            files.len()
        );

        let mut readers = Vec::new();
        let mut exception_reads = None;
        for file in &files {
            let rel = file
                .strip_prefix(&root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            if test_only(&rel) {
                continue;
            }
            let text = std::fs::read_to_string(file).expect("readable source file");
            let production = without_inline_test_mods(&text);
            let code = crate::contract::source_pin_util::strip_comments(&production);
            let reads: Vec<usize> = code.match_indices("ConnectInfo").map(|(i, _)| i).collect();
            if reads.is_empty() || rel == "client_events/client_peer.rs" {
                continue;
            }
            if rel == "server.rs" {
                let sig = "\nasync fn private_network_filter(";
                let start = code
                    .find(sig)
                    .expect("server.rs must still define private_network_filter");
                let end = start
                    + 1
                    + code[start + 1..]
                        .find("\n}\n")
                        .expect("end of private_network_filter");
                exception_reads = Some(reads.iter().filter(|&&i| i > start && i < end).count());
                if reads.iter().all(|&i| i > start && i < end) {
                    continue;
                }
            }
            readers.push(rel);
        }
        assert!(
            readers.is_empty(),
            "read the peer with ClientPeer::from_extensions or an Option<ClientPeer> \
             argument instead of ConnectInfo, in: {readers:?}"
        );
        assert_eq!(
            exception_reads,
            Some(1),
            "private_network_filter's own ConnectInfo read was not found, so the \
             scan's exception no longer names it"
        );
    }
}
