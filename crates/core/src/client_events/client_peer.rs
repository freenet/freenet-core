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

use super::types::{ConnectionScope, is_loopback_source};

/// The connection a client API request arrived on, as the transport recorded
/// it.
///
/// Read from the request extensions with [`ClientPeer::from_extensions`], or
/// taken as an `Option<ClientPeer>` handler argument. The serve path
/// (`into_make_service_with_connect_info::<SocketAddr>` in `server.rs`)
/// installs the peer address for every connection, so it is absent only in
/// test routers built without it. Every check on a peer treats an absent one
/// as failing (it cannot be proven local).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClientPeer {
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
            .map(|ConnectInfo(addr)| ClientPeer::Tcp(*addr))
    }

    /// Whether the connection was made from this host: a loopback TCP peer
    /// (`127.0.0.0/8`, `::1`, or IPv4-mapped loopback from a dual-stack
    /// socket).
    ///
    /// This proves the host, not the user: another local account, a confined
    /// app that can open a localhost socket, and a reverse proxy on this host
    /// are all the same host. See [`ConnectionScope::from_peer`].
    pub(crate) fn is_same_host(&self) -> bool {
        match self {
            ClientPeer::Tcp(addr) => is_loopback_source(addr.ip()),
        }
    }

    /// The peer's IP address, for checks and limits that are about network
    /// addresses (source CIDR allow-lists, the hosted per-source cap).
    pub(crate) fn ip(&self) -> Option<IpAddr> {
        match self {
            ClientPeer::Tcp(addr) => Some(addr.ip()),
        }
    }

    /// Where this connection reached the node from, for delegate attestation.
    pub(crate) fn scope(&self) -> ConnectionScope {
        if self.is_same_host() {
            ConnectionScope::Local
        } else {
            ConnectionScope::Remote
        }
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
    use std::net::{Ipv4Addr, Ipv6Addr};

    fn tcp(ip: IpAddr) -> ClientPeer {
        ClientPeer::Tcp(SocketAddr::new(ip, 40000))
    }

    #[test]
    fn same_host_is_loopback_including_ipv4_mapped() {
        for ip in [
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V4(Ipv4Addr::new(127, 4, 5, 6)),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
            IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
        ] {
            assert!(tcp(ip).is_same_host(), "{ip} is this host");
            assert_eq!(tcp(ip).scope(), ConnectionScope::Local, "{ip}");
        }
        for ip in [
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)),
            IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)),
            IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            IpAddr::V6(Ipv4Addr::new(192, 168, 1, 50).to_ipv6_mapped()),
        ] {
            assert!(!tcp(ip).is_same_host(), "{ip} is not this host");
            assert_eq!(tcp(ip).scope(), ConnectionScope::Remote, "{ip}");
        }
    }

    /// The peer comes only from the connect-info extension the serve path
    /// installs; a request without one has no peer, so every check on it
    /// fails closed.
    #[test]
    fn peer_is_read_from_connect_info_only() {
        let mut ext = Extensions::new();
        assert_eq!(ClientPeer::from_extensions(&ext), None);
        assert_eq!(ConnectionScope::from_peer(None), ConnectionScope::Remote);
        let addr = SocketAddr::from(([127, 0, 0, 1], 5000));
        ext.insert(ConnectInfo(addr));
        assert_eq!(
            ClientPeer::from_extensions(&ext),
            Some(ClientPeer::Tcp(addr))
        );
    }
}
