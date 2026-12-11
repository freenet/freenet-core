//! A QUIC endpoint (quinn) on the UDP transport's port (#5940, step c2).
//!
//! The endpoint reads only the QUIC-class datagrams the [`DemuxSocket`] queues
//! for it, and sends through the same socket, so it shares the port, the
//! node-wide egress cap and the simulation socket with the UDP transport.
//! With `transport-quic` on, the node builds the endpoint at bind with an empty
//! allow-set, so no datagram reaches it until an upgrade allows a peer
//! ([`upgrade::driver`]). The paths it opens carry control frames only.
//!
//! Every connection is authenticated by the transport keys the two nodes
//! already have ([`identity`]): [`QuicEndpoint::connect`] takes the server's
//! expected [`TransportPublicKey`], and [`QuicEndpoint::allow_peer`] the
//! client's, and a handshake with any other key fails.
//!
//! The parts:
//!
//! - [`socket`]: `QuicSocket`, quinn's `AsyncUdpSocket` over the demux
//!   socket. Every datagram it sends is admitted by the egress cap first.
//! - [`runtime`]: quinn's `Runtime` over the crate's [`TimeSource`], so
//!   `VirtualTime` drives quinn's timers in tests.
//! - [`config`]: every quinn and rustls setting, pinned in one place.
//! - [`cid`]: connection IDs that carry a keyed MAC, so quinn drops a short
//!   header packet with a forged ID silently instead of answering it.
//! - [`identity`]: the TLS raw public key, XEdDSA signer and pinned
//!   verifiers made from the node's X25519 transport key.
//! - [`error`]: quinn's and the framing's errors mapped to
//!   [`QuicError`](super::QuicError) kinds, and the application error
//!   codes (connection close, stream stop and reset), one range each.
//! - [`liveness`]: whether the endpoint is alive ([`QuicAvailability`]);
//!   endpoint death turns QUIC off for the node and never stops it.
//! - [`upgrade`]: upgrading a UDP session to QUIC: whether the node may
//!   ([`upgrade::policy`]), the negotiation's decisions
//!   ([`upgrade::machine`]) and carrying them out ([`upgrade::driver`]).
//!
//! [`DemuxSocket`]: super::DemuxSocket
//! [`TransportPublicKey`]: super::TransportPublicKey
//! [`TimeSource`]: crate::simulation::TimeSource

pub(crate) mod admission;
pub(crate) mod breaker;
pub(crate) mod budget;
pub(crate) mod cid;
pub(crate) mod config;
pub(crate) mod control;
pub(crate) mod error;
pub(crate) mod fatal_exit;
pub(crate) mod framing;
pub(crate) mod hybrid_kx;
pub(crate) mod identity;
pub(crate) mod liveness;
pub(crate) mod native;
#[cfg(any(test, feature = "quic-panic-injection"))]
pub(crate) mod panic_injection;
pub(crate) mod path;
pub(crate) mod rebuild;
pub(crate) mod recycle;
pub(crate) mod runtime;
pub(crate) mod socket;
pub(crate) mod upgrade;

#[cfg(test)]
mod memory_tests;
#[cfg(test)]
pub(crate) mod test_tls;
#[cfg(test)]
pub(in crate::transport) mod tests;

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::Socket;
use super::crypto::{TransportKeypair, TransportPublicKey};
use super::demux::{DemuxSocket, QuicJoinerMark, QuicSourcePermit};
use super::metrics::{QuicCloseCode, TRANSPORT_METRICS};
use crate::config::GlobalExecutor;
use crate::node::background_task_monitor::LateRegistrar;
use crate::simulation::TimeSource;
use identity::{PeerKey, QuicIdentity};
use liveness::EndpointHealth;
use upgrade::policy::{QuicJoinerPermit, QuicPathPermit, QuicPathPermits};

pub(crate) use config::QuicSettings;
pub(crate) use liveness::QuicAvailability;
pub(crate) use liveness::QuicAvailabilityWatch;

/// Whether the node may use QUIC: the `transport-quic` config key.
///
/// An unset key is [`QuicMode::default_mode`]: prefer on every platform. Peers
/// everywhere, gateways on Windows and gateways on a unix platform with no boot
/// identity count short runs that panicked in QUIC code instead of detecting
/// crashes ([`breaker`]); that rule was confirmed on a real Windows machine
/// before Windows defaulted to an endpoint (#6031), and peers on unix moved
/// to it in #6151. The default is decided when the value is read and
/// never written to `config.toml`, so a later release can change it
/// for every node that did not set the key, which is how a default-off
/// release turns QUIC off. A value given with `--transport-quic` or
/// `FREENET_TRANSPORT_QUIC` is saved to `config.toml` like any other setting,
/// so a node that ever ran with one keeps it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuicMode {
    /// No QUIC endpoint is built and no QUIC datagram is read. Set explicitly;
    /// no platform defaults to it.
    Off,
    /// The node builds a QUIC endpoint on its UDP port and upgrades a UDP
    /// session to a QUIC path that carries only control frames: all
    /// application traffic stays on UDP. Besides the path, it differs from
    /// `Off` in that the demux socket has a QUIC ingress, so a QUIC-class
    /// datagram from an address not allowed is counted
    /// `quic_ingress_not_allowed` instead of `quic_ingress_no_ingress`; quinn's
    /// endpoint driver and one upgrade task per connection run; a promoted
    /// connection's higher key sends `Upgrade` messages on its UDP session; and
    /// the endpoint's memory. If the endpoint cannot be built the node logs a
    /// warning and runs with QUIC off.
    Shadow,
    /// Negotiates data on a path to a peer in the release's slice
    /// (`upgrade::slice`, the release's ramp from `QUIC_DATA_RAMP_START`), and sends
    /// its data on a path where both sides did. With no ramp start set it acts as
    /// [`Self::Shadow`] on the wire. The default on every platform.
    Prefer,
}

/// The endpoint state a bind leaves: `Up` when it built the endpoint, and
/// otherwise why not. An aborting build is refused before anything is bound
/// (`QuicEndpoint::bind_checked`), so a failure there is the abort, not the
/// socket.
fn bound_state(unwinds: bool, built: bool) -> crate::transport::metrics::QuicEndpointState {
    use crate::transport::metrics::QuicEndpointState;
    match (built, unwinds) {
        (true, _) => QuicEndpointState::Up,
        (false, true) => QuicEndpointState::OffBind,
        (false, false) => QuicEndpointState::OffAbort,
    }
}

impl Default for QuicMode {
    fn default() -> Self {
        Self::default_mode()
    }
}

impl QuicMode {
    /// The value written in `config.toml` and accepted on the command line.
    pub const OFF: &'static str = "off";
    /// See [`QuicMode::Shadow`].
    pub const SHADOW: &'static str = "shadow";
    /// See [`QuicMode::Prefer`].
    pub const PREFER: &'static str = "prefer";

    /// What an unset `transport-quic` means: prefer, on every platform. It was
    /// off where the crash-loop breaker could not trip (anything but Linux,
    /// macOS and Windows), because it needed a boot identity there. Peers now
    /// count short runs that panicked in QUIC code on every platform (#6259),
    /// and a gateway with no boot identity does the same
    /// (`breaker::decides_by_short_runs`), so no platform runs QUIC without a
    /// breaker. Windows joined first, once its breaker was confirmed on a real
    /// Windows machine (#6031). A node that must stay off sets
    /// `transport-quic = "off"`.
    pub const fn default_mode() -> Self {
        Self::Prefer
    }

    /// The mode for a configured `transport-quic` value. Unset is
    /// [`Self::default_mode`]. An unknown value is `Off` with a warning, never
    /// an error: a value a later release added must not stop an older binary
    /// (a crash-loop rollback reinstalls one) from starting.
    pub fn from_config_value(value: Option<&str>) -> Self {
        match value.map(|v| v.trim().to_ascii_lowercase()) {
            None => Self::default_mode(),
            Some(v) if v == Self::OFF => Self::Off,
            Some(v) if v == Self::SHADOW => Self::Shadow,
            Some(v) if v == Self::PREFER => Self::Prefer,
            Some(other) => {
                tracing::warn!(
                    transport_quic = %other,
                    "Unknown transport-quic value; QUIC stays off. Known values: off, shadow, prefer"
                );
                Self::Off
            }
        }
    }

    /// Whether the node builds a QUIC endpoint in this mode.
    pub(crate) fn builds_endpoint(self) -> bool {
        match self {
            Self::Off => false,
            Self::Shadow | Self::Prefer => true,
        }
    }
}

/// The node's QUIC endpoint. Built only when `transport-quic` is not `off`.
///
/// Holds the quinn endpoint, the node's QUIC identity, and a way to add peers
/// to the demux socket's allow-set. Clones share all of it. Dropping the last
/// handle drops the quinn endpoint; quinn's driver task ends once no
/// connection is left.
#[derive(Clone)]
pub(crate) struct QuicEndpoint {
    // Declared first so it is dropped before `core`: the node's last handle
    // marks the endpoint released before quinn's driver can see no handle
    // left and end, so that end is not taken for a death.
    owner: Arc<EndpointOwner>,
    core: EndpointCore,
}

impl std::ops::Deref for QuicEndpoint {
    type Target = EndpointCore;

    fn deref(&self) -> &EndpointCore {
        &self.core
    }
}

/// Everything an endpoint handle holds except its owner share: what the
/// accept loop holds, so it does not keep the endpoint owned (see
/// [`QuicEndpoint::spawn_accept_loop`]).
///
/// Warning: a clone of this keeps quinn's endpoint, its driver and the
/// socket alive WITHOUT counting as an owner, so the endpoint can be
/// `Released` while a core clone still holds all of it. Only the accept
/// loop holds one, and drops it when the endpoint is released.
#[derive(Clone)]
pub(crate) struct EndpointCore {
    endpoint: quinn::Endpoint,
    sources: Arc<dyn QuicSources>,
    /// The transport settings of every connection (`config::transport_config`).
    transport: Arc<quinn::TransportConfig>,
    /// The transport settings of a native client
    /// (`config::native_client_transport_config`).
    native_transport: Arc<quinn::TransportConfig>,
    /// The same two with FloorGate in front of Cubic, and which connections
    /// take them ([`recycle::floor_selected`]).
    floor: Arc<FloorTransports>,
    /// The server settings every accepted connection starts from
    /// (`config::server_config`), with TLS that refuses every client: each
    /// accepted attempt replaces the TLS with one pinned to the client it
    /// expects ([`QuicIncoming::establish`]).
    server: Arc<quinn::ServerConfig>,
    /// This node's raw public key and signer.
    identity: Arc<QuicIdentity>,
    /// The transport key each allowed client must present.
    expected_clients: Arc<ExpectedClients>,
    /// The endpoint's health, handed to each connection (its watcher, and
    /// its closer, which does not count a close after an adapter panic).
    health: Arc<EndpointHealth>,
    /// Empty hold records for the endpoint's cap; each connection gets a copy
    /// of its own (`socket::CapHolds`, `socket::with_poller_holds`).
    cap_holds: Arc<socket::CapHolds>,
    /// The node's buffer budget, from which each data path's windows are set
    /// (`budget`).
    buffer_budget: Arc<budget::QuicBudget>,
    /// Where each path records its per-peer packet counts for routing
    /// (`QuicSettings::link_quality`).
    link_quality: Option<Arc<crate::ring::link_quality::LinkQuality>>,
    /// Admission of native joins from sources nobody named, set on a gateway
    /// by [`QuicEndpoint::enable_gateway_admission`] (on for gateways since the
    /// floor release: see [`admission::GATEWAY_NATIVE_ADMISSION`]).
    admission: Arc<OnceLock<GatewayAdmission>>,
    /// The node's QUIC path permits, which admitted joiners are charged
    /// against ([`QuicEndpoint::attach_joiner_cap`]). Until it is set, no
    /// joiner is admitted.
    joiner_cap: Arc<OnceLock<QuicPathPermits>>,
    /// The version bytes this node's native Hello advertises
    /// (`QuicSettings::hello_version`, `native_version::OWN` when unset).
    hello_version: [u8; 8],
    /// Test hooks that inject faults into quinn's drivers.
    #[cfg(any(test, feature = "testing"))]
    faults: Arc<socket::SocketFaults>,
    /// The type name of the clock quinn runs on (tests).
    #[cfg(any(test, feature = "testing"))]
    clock: &'static str,
}

/// Shared by every handle to one endpoint; the last one dropped marks the
/// endpoint released ([`EndpointHealth::release`]).
struct EndpointOwner {
    health: Arc<EndpointHealth>,
    /// Attempts the accept loop ignored because its queue was full.
    accept_queue_full: Arc<std::sync::atomic::AtomicU64>,
    /// Whether the accept loop was started (it may be started once).
    accept_loop_started: std::sync::atomic::AtomicBool,
}

impl Drop for EndpointOwner {
    fn drop(&mut self) {
        self.health.release();
    }
}

/// The key each allowed client address must present. An entry counts the
/// [`QuicPeerPermit`]s that allow the address and, separately, the attempts
/// and connections authenticated (or being authenticated) against that key
/// ([`KeyHold`]). It leaves when both counts reach zero, so while an attempt
/// or connection for a key is alive the address cannot be allowed for
/// another key ([`QuicAllowError::KeyConflict`]). New attempts are accepted
/// only while a permit is alive.
#[derive(Default)]
struct ExpectedClients {
    by_addr: Mutex<HashMap<SocketAddr, ExpectedEntry>>,
}

struct ExpectedEntry {
    key: PeerKey,
    /// The one ALPN an attempt from the address is accepted with: native
    /// only for an address allowed by `QuicEndpoint::allow_native_peer`
    /// (`native::endpoint`).
    alpn: config::Alpn,
    permits: usize,
    holds: usize,
}

impl ExpectedClients {
    /// The key `addr` was allowed with, if a permit for it is alive.
    #[cfg(test)]
    fn get(&self, addr: SocketAddr) -> Option<PeerKey> {
        self.by_addr
            .lock()
            .get(&addr)
            .filter(|entry| entry.permits > 0)
            .map(|entry| entry.key.clone())
    }

    /// The key and ALPN `addr` was allowed with and a hold on it, in one
    /// step, if a permit for it is alive.
    fn hold(self: &Arc<Self>, addr: SocketAddr) -> Option<(PeerKey, config::Alpn, KeyHold)> {
        let mut by_addr = self.by_addr.lock();
        let entry = by_addr.get_mut(&addr).filter(|entry| entry.permits > 0)?;
        entry.holds += 1;
        Some((
            entry.key.clone(),
            entry.alpn,
            KeyHold {
                expected: self.clone(),
                addr,
            },
        ))
    }

    /// Count one release of `addr`'s entry, a permit or a hold.
    fn release(&self, addr: SocketAddr, permit: bool) {
        let mut by_addr = self.by_addr.lock();
        if let Some(entry) = by_addr.get_mut(&addr) {
            if permit {
                entry.permits = entry.permits.saturating_sub(1);
            } else {
                entry.holds = entry.holds.saturating_sub(1);
            }
            if entry.permits == 0 && entry.holds == 0 {
                by_addr.remove(&addr);
            }
        }
    }
}

/// Keeps an address bound to the key an attempt or connection from it is
/// authenticated against, while alive.
struct KeyHold {
    expected: Arc<ExpectedClients>,
    addr: SocketAddr,
}

impl Drop for KeyHold {
    fn drop(&mut self) {
        self.expected.release(self.addr, false);
    }
}

/// Keeps a peer's address on the allow-set, and the key it must present
/// when it connects, while alive. Returned by [`QuicEndpoint::allow_peer`].
#[must_use = "the peer is allowed only while the permit is alive"]
pub(crate) struct QuicPeerPermit {
    expected: Arc<ExpectedClients>,
    addr: SocketAddr,
    // Declared last so it is dropped after the key entry: between the two,
    // an attempt from the address finds no expected key (ignored when gateway
    // admission is off, or routed to gateway admission when enabled).
    _source: QuicSourcePermit,
}

impl std::fmt::Debug for QuicPeerPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuicPeerPermit")
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

impl Drop for QuicPeerPermit {
    fn drop(&mut self) {
        self.expected.release(self.addr, true);
    }
}

/// Why [`QuicEndpoint::allow_peer`] refused a peer.
#[derive(Debug, thiserror::Error)]
pub(crate) enum QuicAllowError {
    /// The demux socket's allow-set is full.
    #[error("the QUIC allow-set is full")]
    AllowSetFull,
    /// The address is already bound to another key, or to the same key for
    /// the other kind of connection (an upgrade or a native one): a permit
    /// for it, or an attempt or connection authenticated against it, is
    /// alive. The earlier binding wins until all of those are gone, so an
    /// address cannot be moved to a new key or kind while anything for the
    /// old one is using it.
    #[error("the address is already allowed for another key")]
    KeyConflict,
    #[error(transparent)]
    UnusableKey(#[from] identity::UnusableKey),
}

/// The demux socket's QUIC allow-set, without its socket type.
trait QuicSources: Send + Sync {
    /// Pass datagrams from sources not on the allow-set that can open a
    /// connection to the endpoint ([`admission`]); whether it took effect.
    fn enable_unknown_source_lane(&self) -> bool;
    fn allow(&self, addr: SocketAddr) -> Option<QuicSourcePermit>;
    fn allow_existing(&self, addr: SocketAddr) -> Option<QuicSourcePermit>;
    /// [`Self::allow`] for an admitted native joiner: its datagrams share the
    /// joiners' slots of the ingress queue until the mark is dropped.
    fn allow_joiner(&self, addr: SocketAddr) -> Option<(QuicSourcePermit, QuicJoinerMark)>;
    /// Send one datagram outside quinn, without waiting (a native punch).
    fn try_send(&self, datagram: &[u8], to: SocketAddr) -> io::Result<usize>;
}

impl<S: Socket> QuicSources for DemuxSocket<S> {
    fn enable_unknown_source_lane(&self) -> bool {
        DemuxSocket::enable_unknown_source_lane(self)
    }

    fn allow(&self, addr: SocketAddr) -> Option<QuicSourcePermit> {
        self.allow_quic_source(addr)
    }

    fn allow_existing(&self, addr: SocketAddr) -> Option<QuicSourcePermit> {
        self.allow_existing_quic_source(addr)
    }

    fn allow_joiner(&self, addr: SocketAddr) -> Option<(QuicSourcePermit, QuicJoinerMark)> {
        self.allow_quic_joiner(addr)
    }

    fn try_send(&self, datagram: &[u8], to: SocketAddr) -> io::Result<usize> {
        Socket::try_send_to(self, datagram, to)
    }
}

impl std::fmt::Debug for QuicEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuicEndpoint")
            .field("local_addr", &self.endpoint.local_addr().ok())
            .finish_non_exhaustive()
    }
}

/// Why [`QuicEndpoint::connect`] could not start a connection.
#[derive(Debug, thiserror::Error)]
pub(crate) enum QuicConnectError {
    /// The demux socket's allow-set is full, so the peer's replies could not
    /// reach the endpoint.
    #[error("the QUIC allow-set is full")]
    AllowSetFull,
    #[error(transparent)]
    UnusableKey(#[from] identity::UnusableKey),
    #[error(transparent)]
    Tls(#[from] config::TlsConfigError),
    #[error(transparent)]
    Connect(#[from] quinn::ConnectError),
    #[error(transparent)]
    Connection(#[from] quinn::ConnectionError),
}

/// The QUIC transport contains a panic in its socket adapter by catching
/// the unwind (`socket`, `liveness`). A build with `panic = "abort"` cannot
/// do that: the first such panic would end the process. So the endpoint is
/// refused there, and the node runs with QUIC off (`bind_or_warn` logs it).
/// A runtime check rather than a compile-time one, so such a build still
/// compiles and runs with QUIC off. It covers a build whose profile sets
/// `panic = "abort"`; this crate built to unwind and then linked into an
/// aborting binary passes it.
fn require_unwinding(unwinds: bool) -> io::Result<()> {
    if unwinds {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "this build aborts on panic (panic = \"abort\"), and the QUIC transport \
             needs panics to unwind to contain them",
        ))
    }
}

/// Whether this build unwinds on panic, which the QUIC transport needs
/// ([`require_unwinding`]).
pub(crate) const UNWINDS: bool = cfg!(panic = "unwind");

/// What building an endpoint does to its socket's QUIC ingress.
#[derive(Clone, Copy)]
enum Ingress {
    /// Enable it; the build fails if it was already enabled.
    Enable,
    /// Replace the one a dead endpoint read ([`QuicEndpoint::rebuild`]).
    Replace,
}

impl EndpointCore {
    /// The version bytes this node's native Hello advertises: what its UDP
    /// intro packet advertises (`QuicSettings::hello_version`).
    pub(crate) fn hello_version(&self) -> [u8; 8] {
        self.hello_version
    }

    /// The node's buffer budget, which sets each data path's windows.
    pub(crate) fn buffer_budget(&self) -> &Arc<budget::QuicBudget> {
        &self.buffer_budget
    }

    /// Where the node's paths record their per-peer packet counts.
    pub(crate) fn link_quality(&self) -> Option<&Arc<crate::ring::link_quality::LinkQuality>> {
        self.link_quality.as_ref()
    }

    /// Connection pollers this endpoint's socket built outside
    /// `socket::with_poller_holds`: their cap holds go into a record nobody
    /// reads. Expected 0 (freenet-quinn 0.11.13 builds one elsewhere only on a
    /// rebind, which needs migration, which is off).
    #[cfg(test)]
    pub(crate) fn fallback_pollers(&self) -> u64 {
        self.cap_holds.fallback_pollers()
    }
}

impl QuicEndpoint {
    /// Whether `other` is a handle on this same endpoint, not one built in
    /// place of it (`rebuild`).
    #[cfg(test)]
    pub(crate) fn same_endpoint(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owner, &other.owner)
    }

    /// Build an endpoint over `socket`, which must be the socket the
    /// listener reads (it fills the QUIC ingress queue), bound at
    /// `local_addr`, authenticating as the holder of `keypair`.
    ///
    /// `time` drives quinn's clock and timers. It must be the clock the
    /// socket's egress cap was built on, so the cap computes a waiting
    /// sender's deficit on the clock that sender's timer runs on: the node
    /// passes `RealTime` for both (`bind_udp_listener`), tests one
    /// `VirtualTime` for both.
    ///
    /// Enables the socket's QUIC ingress with an empty allow-set, so the
    /// endpoint receives nothing until a peer is allowed
    /// ([`Self::allow_peer`], or a connection this endpoint opens). Fails if
    /// the socket's ingress was already enabled, or if the TLS
    /// configuration cannot be built, or if the build aborts on panic
    /// ([`require_unwinding`]).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn bind<S: Socket, T: TimeSource>(
        socket: Arc<DemuxSocket<S>>,
        local_addr: SocketAddr,
        time: T,
        settings: &QuicSettings,
        keypair: &TransportKeypair,
    ) -> io::Result<Self> {
        Self::bind_checked(UNWINDS, socket, local_addr, time, settings, keypair)
    }

    /// [`Self::bind`] for a build that does (`unwinds`) or does not unwind
    /// on panic; tests drive the aborting case through it.
    fn bind_checked<S: Socket, T: TimeSource>(
        unwinds: bool,
        socket: Arc<DemuxSocket<S>>,
        local_addr: SocketAddr,
        time: T,
        settings: &QuicSettings,
        keypair: &TransportKeypair,
    ) -> io::Result<Self> {
        require_unwinding(unwinds)?;
        Self::bind_with(
            socket,
            local_addr,
            time,
            settings,
            keypair,
            config::endpoint_config()?,
        )
    }

    /// Build an endpoint as [`Self::bind`] does, to replace one on the same
    /// socket that died (`rebuild`): the socket's QUIC ingress is replaced
    /// rather than enabled (`DemuxSocket::with_replaced_quic_ingress`), so
    /// the new endpoint starts with an empty allow-set and nothing the dead
    /// one queued. Fails, leaving the socket's QUIC ingress disabled, as
    /// [`Self::bind`] fails; also if the socket never had an ingress.
    pub(crate) fn rebuild<S: Socket, T: TimeSource>(
        socket: Arc<DemuxSocket<S>>,
        local_addr: SocketAddr,
        time: T,
        settings: &QuicSettings,
        keypair: &TransportKeypair,
    ) -> io::Result<Self> {
        require_unwinding(UNWINDS)?;
        Self::bind_on(
            Ingress::Replace,
            socket,
            local_addr,
            time,
            settings,
            keypair,
            config::endpoint_config()?,
        )
    }

    /// Build the endpoint as [`Self::bind`] describes, for this build
    /// ([`UNWINDS`], through [`Self::bind_checked`]), or `None` with a WARN
    /// when it fails, so a node with QUIC on still starts, with QUIC off.
    pub(crate) fn bind_or_warn<S: Socket, T: TimeSource>(
        socket: Arc<DemuxSocket<S>>,
        local_addr: SocketAddr,
        time: T,
        settings: &QuicSettings,
        keypair: &TransportKeypair,
    ) -> Option<Self> {
        Self::bind_or_warn_checked(UNWINDS, socket, local_addr, time, settings, keypair)
    }

    /// [`Self::bind_or_warn`] through [`Self::bind_checked`].
    fn bind_or_warn_checked<S: Socket, T: TimeSource>(
        unwinds: bool,
        socket: Arc<DemuxSocket<S>>,
        local_addr: SocketAddr,
        time: T,
        settings: &QuicSettings,
        keypair: &TransportKeypair,
    ) -> Option<Self> {
        let result = Self::bind_checked(unwinds, socket, local_addr, time, settings, keypair);
        crate::transport::metrics::TRANSPORT_METRICS
            .set_quic_endpoint_state(bound_state(unwinds, result.is_ok()));
        match result {
            Ok(endpoint) => Some(endpoint),
            Err(error) => {
                tracing::warn!(
                    %error,
                    %local_addr,
                    "Could not build the QUIC endpoint; running with QUIC off"
                );
                None
            }
        }
    }

    /// [`Self::bind`] with a given endpoint configuration; tests build an
    /// endpoint with quinn's own connection-ID generator through it.
    fn bind_with<S: Socket, T: TimeSource>(
        socket: Arc<DemuxSocket<S>>,
        local_addr: SocketAddr,
        time: T,
        settings: &QuicSettings,
        keypair: &TransportKeypair,
        endpoint_config: quinn::EndpointConfig,
    ) -> io::Result<Self> {
        Self::bind_on(
            Ingress::Enable,
            socket,
            local_addr,
            time,
            settings,
            keypair,
            endpoint_config,
        )
    }

    /// [`Self::bind_with`], enabling the socket's QUIC ingress or replacing
    /// it ([`Self::rebuild`]).
    fn bind_on<S: Socket, T: TimeSource>(
        ingress_mode: Ingress,
        socket: Arc<DemuxSocket<S>>,
        local_addr: SocketAddr,
        time: T,
        settings: &QuicSettings,
        keypair: &TransportKeypair,
        endpoint_config: quinn::EndpointConfig,
    ) -> io::Result<Self> {
        let invalid = |error: &dyn std::fmt::Display| {
            io::Error::new(io::ErrorKind::InvalidInput, error.to_string())
        };
        let identity = Arc::new(QuicIdentity::new(keypair).map_err(|e| invalid(&e))?);
        let refusing = identity.refusing_server_tls().map_err(|e| invalid(&e))?;
        let sources: Arc<dyn QuicSources> = socket.clone();
        let transport = Arc::new(config::transport_config(settings, &time));
        let native_transport = Arc::new(config::native_client_transport_config(settings, &time));
        // At most this many connections run FloorGate at once; the pool's
        // memory comes out of the buffer budget (`quic_window_budget_for`).
        let slots = recycle::floor_gate::FloorSlots::new(config::quic_floor_slots(
            settings.memory_limit,
            settings.floor_gate_percent,
        ));
        let floor = Arc::new(FloorTransports {
            transport: Arc::new(config::transport_config_with(
                settings,
                &time,
                recycle::LossFilter::Floor(slots.clone()),
            )),
            native_transport: Arc::new(config::native_client_transport_config_with(
                settings,
                &time,
                recycle::LossFilter::Floor(slots.clone()),
            )),
            percent: settings.floor_gate_percent,
            own: keypair.public().clone(),
            slots,
        });
        let floor_gate_slots = floor.slots.capacity();
        let clock = config::system_clock(time.clone());
        let server = Arc::new(config::server_config(
            Arc::new(refusing),
            transport.clone(),
            clock,
        )?);
        let health = EndpointHealth::new(local_addr);
        #[cfg(any(test, feature = "testing"))]
        let mut faults = None;
        let mut cap_holds = None;
        // If quinn refuses the socket after the ingress is enabled, the
        // ingress is disabled again, so the node is left as with QUIC off.
        let build = |ingress| {
            let quic_socket = Arc::new(socket::QuicSocket::new(
                socket.clone(),
                ingress,
                local_addr,
                health.clone(),
            ));
            cap_holds = Some(quic_socket.cap_holds());
            #[cfg(any(test, feature = "testing"))]
            {
                faults = Some(quic_socket.faults());
            }
            let runtime = Arc::new(runtime::QuicRuntime::new(time, health.clone()));
            // The server configuration is set so quinn hands every
            // Initial from an allowed source to `accept` (without one it
            // answers with a stateless reset); its TLS refuses every
            // client, and `accept` replaces it per attempt.
            quinn::Endpoint::new_with_abstract_socket(
                endpoint_config,
                Some((*server).clone()),
                quic_socket,
                runtime,
            )
        };
        let endpoint = match ingress_mode {
            Ingress::Enable => socket.with_quic_ingress(build).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "the socket's QUIC ingress is already enabled",
                )
            }),
            Ingress::Replace => socket.with_replaced_quic_ingress(build).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "the socket has no QUIC ingress to replace",
                )
            }),
        }??;
        let buffer_budget = budget::QuicBudget::new(
            config::quic_window_budget_for(settings.memory_limit, settings.floor_gate_percent)
                as u64,
            settings.window_bytes(),
            &super::TRANSPORT_METRICS.quic_data,
        );
        tracing::info!(
            %local_addr,
            floor_window_bytes = settings.window_bytes(),
            buffer_budget_bytes = buffer_budget.total(),
            floor_gate_slots,
            "QUIC endpoint built; a data path's windows grow from the floor within the buffer budget"
        );
        Ok(Self {
            owner: Arc::new(EndpointOwner {
                health: health.clone(),
                accept_queue_full: Arc::default(),
                accept_loop_started: std::sync::atomic::AtomicBool::new(false),
            }),
            core: EndpointCore {
                endpoint,
                sources,
                transport,
                native_transport,
                floor,
                server,
                identity,
                expected_clients: Arc::new(ExpectedClients::default()),
                health: health.clone(),
                // Set by the closure, which ran: `endpoint` is built.
                cap_holds: cap_holds.expect("the QUIC socket's cap holds"),
                buffer_budget,
                link_quality: settings.link_quality.clone(),
                admission: Arc::default(),
                joiner_cap: Arc::default(),
                hello_version: settings
                    .hello_version
                    .unwrap_or(super::connection_handler::native_version::OWN),
                #[cfg(any(test, feature = "testing"))]
                faults: faults.unwrap_or_default(),
                #[cfg(any(test, feature = "testing"))]
                clock: std::any::type_name::<T>(),
            },
        })
    }

    /// Admit native joins from sources nobody named ([`admission`]): the
    /// demux passes their possible Initials to this endpoint, and the accept
    /// loop decides each attempt on `time`. Only a gateway, and only when
    /// [`admission::enabled_at`] says so; tests call it directly. Builds the
    /// joiners' server configuration once ([`QuicIdentity::server_tls_proven`],
    /// stateless, so one serves every join). Whether it took effect (once per
    /// endpoint; not if that configuration cannot be built).
    pub(crate) fn enable_gateway_admission<T: TimeSource>(
        &self,
        time: T,
        ramp: Arc<super::ramp::RestartRamp>,
    ) -> bool {
        let tls = match self.identity.server_tls_proven() {
            Ok(tls) => tls,
            Err(error) => {
                tracing::warn!(%error, "Could not build the TLS configuration for native joins; admission stays off");
                return false;
            }
        };
        let mut config = (*self.server).clone();
        config.crypto = Arc::new(tls);
        let gate = GatewayAdmission {
            decisions: admission::Admission::new(move || time.now_nanos(), ramp),
            config: Arc::new(config),
        };
        self.admission.set(gate).is_ok() && self.sources.enable_unknown_source_lane()
    }

    /// Charge admitted native joiners against `permits`, the node's QUIC
    /// path permits (the connection cap): each joiner takes a handshake-phase
    /// charge from its admission until it is promoted or released. Set once
    /// by the hub that owns the permits; until then every joiner is ignored
    /// (counted `joiner_cap_full`). Whether it took effect.
    pub(crate) fn attach_joiner_cap(&self, permits: QuicPathPermits) -> bool {
        self.joiner_cap.set(permits).is_ok()
    }

    /// Whether [`Self::enable_gateway_admission`] took effect.
    pub(crate) fn gateway_admission_enabled(&self) -> bool {
        self.admission.get().is_some()
    }

    /// Whether this endpoint is alive: `Up` until its driver dies, then
    /// `Down` for good (see [`liveness`]).
    pub(crate) fn availability(&self) -> QuicAvailabilityWatch {
        self.owner.health.watch()
    }

    /// Fail the endpoint's next receive, which ends quinn's endpoint driver
    /// as a socket that fails for good would (tests).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn fail_driver(&self) {
        self.faults.fail_receive();
    }

    /// Panic in the socket adapter at the endpoint's next receive, caught as
    /// any adapter panic is: the endpoint goes `Down` with the node still
    /// running. Only the real binary built with `testing` calls it
    /// (`connection_handler::fail_endpoint_from_env`).
    #[cfg(feature = "testing")]
    pub(crate) fn panic_adapter(&self) {
        self.faults.panic_receive();
    }

    /// The hooks that inject faults into quinn's drivers (tests).
    #[cfg(test)]
    pub(crate) fn faults(&self) -> &socket::SocketFaults {
        &self.faults
    }

    /// The type name of the clock quinn runs on (tests).
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn clock_type(&self) -> &'static str {
        self.clock
    }

    /// Accept connection attempts in a task registered through `registrar`
    /// as `quic_accept_loop`, handing each to `attempts` without waiting. When
    /// `attempts` is full the attempt is ignored and counted
    /// ([`Self::accept_queue_full`], a WARN on the first and every 1024th):
    /// the client retransmits its Initial, as after a lost datagram.
    ///
    /// The task holds the endpoint's [`EndpointCore`], not an owner share,
    /// so it does not keep the endpoint alive: when the node drops its last
    /// handle the task sees the availability turn `Released`, drops the
    /// core (letting quinn's driver end and the socket go) and stops
    /// accepting. It also stops when `accept` returns `None` (closed, or the
    /// driver ended) or `attempts` is closed (a WARN: the consumer is gone).
    /// When it stops it PARKS instead of returning, because the monitor
    /// reads any end of a registered task as a node failure and an
    /// endpoint's end must not stop the node. Endpoint death is reported by
    /// the driver's watcher ([`Self::availability`]), not by this task. A
    /// panic here is still a node failure, as for every monitored task,
    /// including one from quinn's poisoned endpoint lock; the loop checks the
    /// availability before every poll of quinn's `accept` so that a driver
    /// panic, which turns it `Down`, stops the loop instead (see `liveness`).
    ///
    /// The registrar is a [`LateRegistrar`] because in `run_node` the
    /// monitor starts waiting before the event listener opens the transport,
    /// which is where this is called; a task registered on the monitor
    /// itself at that point would not be watched.
    ///
    /// Attempts already queued in `attempts` each hold a quinn `Incoming`,
    /// which holds the quinn endpoint: until the consumer drains or drops
    /// them, they keep quinn's driver and the socket alive after the loop
    /// stopped. When it stops the loop drops `attempts`, so the consumer's
    /// `recv` returns `None` once the queue is drained.
    ///
    /// Call once per endpoint: two loops would split attempts between two
    /// consumers. A second call logs a WARN, starts nothing and returns
    /// `false`.
    #[must_use = "false means no accept loop was started"]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn spawn_accept_loop(
        &self,
        registrar: &LateRegistrar,
        attempts: mpsc::Sender<EndpointAttempt>,
    ) -> bool {
        self.spawn_accept_loop_with(
            &mut |name, handle| registrar.register(name, handle),
            attempts,
        )
    }

    /// [`Self::spawn_accept_loop`], handing the loop's task to `register`:
    /// the node's monitor for the first endpoint, the rebuild loop for one
    /// built in place of a dead one (`rebuild`).
    pub(crate) fn spawn_accept_loop_with(
        &self,
        register: &mut dyn FnMut(&'static str, tokio::task::JoinHandle<()>),
        attempts: mpsc::Sender<EndpointAttempt>,
    ) -> bool {
        if self
            .owner
            .accept_loop_started
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            tracing::warn!(
                "QUIC accept loop already started for this endpoint; not starting another"
            );
            return false;
        }
        let core = self.core.clone();
        let mut availability = self.availability();
        let full = self.owner.accept_queue_full.clone();
        let handle = GlobalExecutor::spawn(async move {
            loop {
                // `biased`, availability first: once the endpoint is not Up,
                // quinn's `accept` is never polled again. After a panic in
                // quinn's endpoint driver its state lock is poisoned and
                // `Accept::poll` unwraps it, and `EndpointDriver::drop` wakes
                // this very future during that unwind (see `liveness`). Nothing can
                // starve: the first arm ends the loop, so no per-iteration cap is
                // needed, and dropping `accept_attempt()` is cancel-safe.
                let incoming = tokio::select! {
                    biased;
                    _ = availability.not_up() => None,
                    incoming = core.accept_attempt() => incoming,
                };
                let Some(incoming) = incoming else { break };
                match attempts.try_send(incoming) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(incoming)) => {
                        let count = full.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                        if count == 1 || count % 1024 == 0 {
                            tracing::warn!(
                                remote = %incoming.source(),
                                accept_queue_full = count,
                                "QUIC accept queue full; ignoring the attempt"
                            );
                        }
                        incoming.ignore();
                    }
                    Err(mpsc::error::TrySendError::Closed(incoming)) => {
                        tracing::warn!(
                            "QUIC accept loop: the attempt consumer is gone; no longer accepting"
                        );
                        incoming.ignore();
                        break;
                    }
                }
            }
            tracing::debug!("QUIC accept loop stopped; parking");
            drop(attempts);
            drop(core);
            std::future::pending::<()>().await;
        });
        register("quic_accept_loop", handle);
        true
    }

    /// The kind of any QUIC error from this endpoint (a quinn connection,
    /// read or write error, a path send error, a connect error), attributed
    /// to the endpoint when it is `Down` (see [`error::attribute`]). Use
    /// this, not the bare mapping, to decide what to do about an error.
    ///
    /// There is a short window where the attribution is not yet possible:
    /// quinn's `EndpointDriver::drop` ends the endpoint's connections (local
    /// INTERNAL_ERROR) before the driver's watcher records `Down`, so on a
    /// multi-thread runtime a connection can end as `Protocol { code: 0x1 }`
    /// while the availability still reads `Up`. e5 must not take an
    /// irreversible per-peer action (a ban, a long backoff) on
    /// `Protocol { code: 0x1 }` without re-checking: wait on
    /// `availability().not_up()` with a short timeout (it never returns
    /// while the endpoint is healthy), then call this again.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(in crate::transport) fn error_kind(
        &self,
        error: impl Into<super::QuicErrorKind>,
    ) -> super::QuicErrorKind {
        error::attribute(self.availability().get(), error.into())
    }

    /// Attempts the accept loop ignored because its queue was full.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn accept_queue_full(&self) -> u64 {
        self.owner
            .accept_queue_full
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Let the holder of `expected` connect from `addr` while the permit is
    /// alive: QUIC datagrams from `addr` reach the endpoint, and an attempt
    /// from it completes only if the client presents `expected`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn allow_peer(
        &self,
        addr: SocketAddr,
        expected: &TransportPublicKey,
    ) -> Result<QuicPeerPermit, QuicAllowError> {
        self.allow_peer_for(addr, expected, config::Alpn::Upgrade)
    }

    /// [`Self::allow_peer`] with the one ALPN an attempt from `addr` is
    /// accepted with (`native::endpoint` allows a native peer through it).
    fn allow_peer_for(
        &self,
        addr: SocketAddr,
        expected: &TransportPublicKey,
        alpn: config::Alpn,
    ) -> Result<QuicPeerPermit, QuicAllowError> {
        let key = PeerKey::of(expected)?;
        let source = self
            .sources
            .allow(addr)
            .ok_or(QuicAllowError::AllowSetFull)?;
        // The demux normalizes the address (an IPv4-mapped IPv6 address to
        // IPv4); key the entry the same way so `accept` finds it.
        let addr = source.addr();
        {
            let mut by_addr = self.expected_clients.by_addr.lock();
            match by_addr.get_mut(&addr) {
                Some(entry) if entry.key == key && entry.alpn == alpn => entry.permits += 1,
                Some(_) => return Err(QuicAllowError::KeyConflict),
                None => {
                    by_addr.insert(
                        addr,
                        ExpectedEntry {
                            key,
                            alpn,
                            permits: 1,
                            holds: 0,
                        },
                    );
                }
            }
        }
        Ok(QuicPeerPermit {
            expected: self.expected_clients.clone(),
            addr,
            _source: source,
        })
    }

    /// A client configuration with this endpoint's settings over `crypto`
    /// for a connection to `remote` (`config::client_config`), with the loss
    /// filter selected for it.
    fn client_config_for(
        &self,
        crypto: Arc<dyn quinn::crypto::ClientConfig>,
        remote: SocketAddr,
    ) -> quinn::ClientConfig {
        config::client_config(crypto, self.transport_for(remote, &self.transport, false))
    }

    /// [`Self::client_config_for`] with the loss gate whatever the remote.
    /// Tests only.
    #[cfg(test)]
    fn client_config(&self, crypto: Arc<dyn quinn::crypto::ClientConfig>) -> quinn::ClientConfig {
        config::client_config(crypto, self.transport.clone())
    }

    /// Connect to `addr`, which must present the raw public key of
    /// `expected` (the peer's transport key), and wait for the handshake.
    /// The peer's address is on the allow-set for the life of the
    /// connection.
    ///
    /// Fails as `EndpointDown` (read through [`Self::error_kind`]) if the
    /// endpoint is Down or its socket adapter caught a panic when called:
    /// checked here, before quinn sees the attempt. When the endpoint driver
    /// returned, quinn already refuses (it dropped the driver before the
    /// endpoint went Down). After an adapter panic it refuses only once the
    /// woken endpoint driver has run again and been dropped, and on a
    /// multi-thread runtime a connect in that window would otherwise send an
    /// Initial. If the
    /// endpoint goes Down during the handshake, the handshake ends with an
    /// error that also reads as `EndpointDown` (see
    /// [`QuicIncoming::establish`]).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn connect(
        &self,
        addr: SocketAddr,
        expected: &TransportPublicKey,
    ) -> Result<QuicConnection, QuicConnectError> {
        let peer = PeerKey::of(expected)?;
        let tls = self.identity.client_tls(&peer)?;
        let config = self.client_config_for(Arc::new(tls), addr);
        self.connect_with(addr, config, peer).await
    }

    /// A client's first Initial to `to`, as bytes, built by a connection that
    /// goes no further, for a test to deliver under any source address.
    ///
    /// # Panics
    /// If `expected` is not a usable key.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) fn initial_datagram(
        &self,
        to: SocketAddr,
        expected: &TransportPublicKey,
    ) -> Vec<u8> {
        let peer = PeerKey::of(expected).expect("a usable key");
        let tls = self.identity.client_tls(&peer).expect("client TLS");
        let endpoint = config::endpoint_config().expect("endpoint configuration");
        let mut client = quinn_proto::Endpoint::new(Arc::new(endpoint), None, true, None);
        let now = tokio::time::Instant::now().into_std();
        let (_, mut connection) = client
            .connect(
                now,
                self.client_config_for(Arc::new(tls), to),
                to,
                config::SERVER_NAME,
            )
            .expect("a connection to build the Initial with");
        let mut datagram = Vec::new();
        let sent = connection
            .poll_transmit(now, 1, &mut datagram)
            .expect("a new client connection has an Initial to send");
        datagram.truncate(sent.size);
        datagram
    }

    /// [`Self::connect`] with a given client configuration, which must pin
    /// the server to `peer`.
    async fn connect_with(
        &self,
        addr: SocketAddr,
        config: quinn::ClientConfig,
        peer: PeerKey,
    ) -> Result<QuicConnection, QuicConnectError> {
        if self.health.refuses_connects() {
            return Err(quinn::ConnectError::EndpointStopping.into());
        }
        let permit = self
            .sources
            .allow(addr)
            .ok_or(QuicConnectError::AllowSetFull)?;
        let peer_stats = super::TRANSPORT_METRICS.track_peer(addr);
        let holds = Arc::new(self.cap_holds.like());
        let connecting = socket::with_poller_holds(&holds, || {
            self.endpoint
                .connect_with(config, addr, config::SERVER_NAME)
        })?;
        let connection = connecting.await?;
        Ok(QuicConnection::new(
            connection,
            permit,
            None,
            peer,
            self.health.clone(),
            holds,
            peer_stats,
        ))
    }
}

impl EndpointCore {
    /// The next incoming connection attempt from an allowed source, with its
    /// handshake NOT awaited: the caller drives it with
    /// [`QuicIncoming::establish`], so one stalled handshake does not hold
    /// back the next attempt. The attempt is pinned to the key its address
    /// was allowed with. An attempt from an address that is not on the
    /// allow-set (which the demux socket should not pass on; it can happen
    /// when the permit was dropped after the datagram was queued), or that
    /// has no expected key (this endpoint's own outgoing connection to it is
    /// what allowed it), is ignored. `None` once the endpoint is closed.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn accept(&self) -> Option<QuicIncoming> {
        loop {
            match self.accept_attempt().await? {
                EndpointAttempt::Allowed(incoming) => return Some(incoming),
                // Only an endpoint with gateway admission makes joiners, and
                // only the accept loop reads those.
                EndpointAttempt::Joiner(joiner) => joiner.ignore(),
            }
        }
    }

    /// The next attempt: from an allowed source as [`Self::accept`] gives
    /// it, or, with gateway admission on, an admitted joiner from a source
    /// without an active expected-client permit ([`admission`]). The admission
    /// decision runs here, synchronously: an attempt without a Retry token
    /// gets a Retry, one over a limit is ignored, and an admitted one is
    /// accepted with the proven-key verifier and its address put on the
    /// allow-set. `None` once the endpoint is closed.
    pub(crate) async fn accept_attempt(&self) -> Option<EndpointAttempt> {
        loop {
            let incoming = self.endpoint.accept().await?;
            let remote = incoming.remote_address();
            // Check for an active expected-client permit before taking a
            // source permit: a joiner attempt (including rejoins, overlapping
            // dials, outbound peers, or established server connections whose
            // `QuicPeerPermit` has already dropped) has no active permit in
            // `expected_clients` and falls through to gateway admission when
            // enabled without transiently bumping `sources.allowed`. If a
            // `QuicPeerPermit` drops concurrently between `hold` and
            // `allow_existing`, `KeyHold` drops cleanly without resurrecting
            // the allow-set entry.
            let normalized = crate::transport::normalize_mapped_addr(remote);
            let allowed = self.expected_clients.hold(normalized).and_then(|held| {
                let permit = self.sources.allow_existing(normalized)?;
                Some((permit, held))
            });
            let Some((permit, (expected, alpn, hold))) = allowed else {
                match self.admission.get() {
                    Some(admission) => {
                        if let Some(joiner) = self.admit(admission, incoming) {
                            return Some(EndpointAttempt::Joiner(joiner));
                        }
                    }
                    None => {
                        tracing::debug!(
                            %remote,
                            "Ignoring a QUIC connection attempt from a source not allowed or with no expected key"
                        );
                        incoming.ignore();
                    }
                }
                continue;
            };
            let tls = match self.identity.server_tls_for(&expected, alpn) {
                Ok(tls) => tls,
                Err(error) => {
                    tracing::warn!(%remote, %error, "Could not build the TLS configuration for a QUIC connection attempt");
                    incoming.ignore();
                    continue;
                }
            };
            let mut config = (*self.server).clone();
            config.crypto = Arc::new(tls);
            config.transport = self.transport_for(remote, &self.transport, false);
            return Some(EndpointAttempt::Allowed(QuicIncoming {
                health: self.health.clone(),
                incoming,
                permit,
                config: Arc::new(config),
                peer: expected,
                alpn,
                hold,
                cap_holds: Arc::new(self.cap_holds.like()),
            }));
        }
    }

    /// Decide a gateway native-join attempt (from a source without an active
    /// expected-client permit), in order: Retry, the per-address and global
    /// limits, the native restart ramp, the joiner cap charge, and the allow-set. Every outcome is
    /// counted; `Some` only for an admitted joiner.
    fn admit(&self, gate: &GatewayAdmission, incoming: quinn::Incoming) -> Option<JoinerIncoming> {
        use crate::transport::metrics::GatewayAdmission as Outcome;
        let remote = incoming.remote_address();
        let ticket = match gate
            .decisions
            .decide(remote, incoming.remote_address_validated())
        {
            Ok(ticket) => ticket,
            Err(refusal @ admission::Refusal::Retry) => {
                super::TRANSPORT_METRICS.record_gateway_admission(refusal.outcome());
                if let Err(refused) = incoming.retry() {
                    // quinn refuses only an attempt that carries a token,
                    // which reads as validated.
                    refused.into_incoming().ignore();
                }
                return None;
            }
            Err(
                refusal @ (admission::Refusal::ThrottledAddress
                | admission::Refusal::ThrottledGlobal
                | admission::Refusal::ThrottledRamp),
            ) => {
                super::TRANSPORT_METRICS.record_gateway_admission(refusal.outcome());
                incoming.ignore();
                return None;
            }
        };
        super::TRANSPORT_METRICS.record_gateway_admission(Outcome::Admitted);
        // Item 5: the joiner counts against the connection cap from here,
        // at the handshake-phase charge. With no room (or no cap attached
        // yet) the attempt is ignored and the admission given back (the
        // ticket drops). The charge is released by dropping it: the
        // handshake failing, the join window passing and the connection
        // closing all end the future that holds it, and promotion hands it
        // back as a path permit.
        let Some(charge) = self
            .joiner_cap
            .get()
            .and_then(QuicPathPermits::try_acquire_joiner)
        else {
            super::TRANSPORT_METRICS.record_gateway_admission(Outcome::JoinerCapFull);
            incoming.ignore();
            return None;
        };
        // The handshake's later datagrams are shorter than an Initial and
        // take the established path, so the address goes on the allow-set
        // now, held by the connection, and marked as a joiner so that all
        // joiners share one bounded part of the ingress queue. A full set
        // gives the admission and the charge back (both drop).
        let Some((permit, mark)) = self.sources.allow_joiner(remote) else {
            super::TRANSPORT_METRICS.record_gateway_admission(Outcome::AllowSetFull);
            incoming.ignore();
            return None;
        };
        Some(JoinerIncoming {
            incoming,
            permit,
            charge: JoinerCharge { cap: charge, mark },
            queued_at: None,
            config: {
                let mut config = (*gate.config).clone();
                config.transport = self.transport_for(remote, &self.transport, false);
                Arc::new(config)
            },
            ticket,
            health: self.health.clone(),
            cap_holds: Arc::new(self.cap_holds.like()),
            hello_version: self.hello_version,
        })
    }
}

/// An endpoint's admission of native joins: the decisions, and the one
/// server configuration every join is accepted with.
struct GatewayAdmission {
    decisions: Arc<admission::Admission>,
    config: Arc<quinn::ServerConfig>,
}

/// The transport settings of connections that run FloorGate
/// (`recycle::floor_gate`), the share of connections selected for it, and
/// the pool of slots that bounds how many run it at once.
struct FloorTransports {
    transport: Arc<quinn::TransportConfig>,
    native_transport: Arc<quinn::TransportConfig>,
    percent: u8,
    own: TransportPublicKey,
    slots: Arc<recycle::floor_gate::FloorSlots>,
}

impl EndpointCore {
    /// The transport settings for a connection with `remote`: FloorGate's when
    /// the connection is selected for it, otherwise `gate` (the loss gate's).
    fn transport_for(
        &self,
        remote: SocketAddr,
        gate: &Arc<quinn::TransportConfig>,
        native: bool,
    ) -> Arc<quinn::TransportConfig> {
        let floor = &self.floor;
        if recycle::floor_selected(&floor.own, remote, floor.percent) {
            if native {
                floor.native_transport.clone()
            } else {
                floor.transport.clone()
            }
        } else {
            gate.clone()
        }
    }
}

/// What [`EndpointCore::accept_attempt`] gives.
pub(crate) enum EndpointAttempt {
    /// From an allowed source, with the key it was allowed with.
    Allowed(QuicIncoming),
    /// An admitted joiner from a source nobody named ([`admission`]).
    Joiner(JoinerIncoming),
}

impl EndpointAttempt {
    /// Drop the attempt without answering it.
    pub(crate) fn ignore(self) {
        match self {
            Self::Allowed(incoming) => incoming.ignore(),
            Self::Joiner(joiner) => joiner.ignore(),
        }
    }

    /// The address the attempt came from (normalized).
    pub(crate) fn source(&self) -> SocketAddr {
        match self {
            Self::Allowed(incoming) => incoming.source(),
            Self::Joiner(joiner) => joiner.source(),
        }
    }
}

/// An admitted native join from a source nobody named: accepted with the
/// proven-key verifier, offering the native ALPN only, its address on the
/// allow-set while the attempt and then its connection live.
pub(crate) struct JoinerIncoming {
    incoming: quinn::Incoming,
    permit: QuicSourcePermit,
    /// What the joiner holds until it is promoted or released.
    charge: JoinerCharge,
    /// When the hub queued it for its join, nanoseconds on the hub's clock
    /// ([`Self::stamp`]); the join window counts from here.
    queued_at: Option<u64>,
    config: Arc<quinn::ServerConfig>,
    /// Given back if the attempt is dropped before its handshake starts.
    ticket: admission::AdmissionTicket,
    health: Arc<EndpointHealth>,
    cap_holds: Arc<socket::CapHolds>,
    /// The version the gateway's Hello advertises to the joiner
    /// ([`EndpointCore::hello_version`]).
    hello_version: [u8; 8],
}

/// What an admitted, unpromoted native joiner holds, from its admission until
/// it is promoted or released: its charge against the node's connection cap
/// at the handshake-phase rate, and its mark as a joiner in the ingress
/// queue's accounting (`demux::QUIC_INGRESS_JOINER_DATAGRAMS`). Dropping it
/// releases both: that is the handshake failing, the join window passing
/// (the future holding it is dropped) and the connection closing.
/// [`Self::promote`] re-charges at the full rate instead.
#[must_use = "dropping the charge releases the joiner"]
pub(crate) struct JoinerCharge {
    cap: QuicJoinerPermit,
    mark: QuicJoinerMark,
}

impl JoinerCharge {
    /// The joiner becomes a normal connection: charged as a data path at the
    /// full rate and counted as an established source from now on. If the
    /// cap has no room for the full charge the joiner stays as it was.
    pub(crate) fn promote(self) -> Result<QuicPathPermit, Self> {
        match self.cap.promote() {
            Ok(path) => Ok(path),
            Err(cap) => Err(Self {
                cap,
                mark: self.mark,
            }),
        }
    }
}

/// Why an admitted join did not give a connection.
#[derive(Debug, thiserror::Error)]
pub(crate) enum JoinerError {
    /// The handshake failed.
    #[error("the handshake failed: {0}")]
    Handshake(#[from] quinn::ConnectionError),
    /// The handshake finished without a proven client key on the
    /// connection (cannot happen with the proven-key verifier, which fails
    /// the handshake instead).
    #[error("the handshake gave no proven client key")]
    Unproven,
}

impl JoinerIncoming {
    /// Drop the attempt without answering it; its admission is given back.
    pub(crate) fn ignore(self) {
        self.incoming.ignore();
    }

    /// The address the attempt came from (normalized).
    pub(crate) fn source(&self) -> SocketAddr {
        self.permit.addr()
    }

    /// The version the gateway's Hello advertises to this joiner
    /// ([`EndpointCore::hello_version`]).
    pub(crate) fn hello_version(&self) -> [u8; 8] {
        self.hello_version
    }

    /// Record when the join was queued, on the clock `establish_gateway_join` runs on,
    /// so time spent waiting for a free join slot comes out of the join
    /// window instead of extending the joiner's charge.
    pub(crate) fn stamp(&mut self, now_nanos: u64) {
        self.queued_at = Some(now_nanos);
    }

    /// When the join was queued ([`Self::stamp`]).
    pub(crate) fn queued_at(&self) -> Option<u64> {
        self.queued_at
    }

    /// Complete the handshake; the connection is bound to the key the client
    /// proved. The admission is used from here on, whatever the handshake
    /// does. On failure the permit and the joiner's charge are dropped with
    /// it. The charge comes back with the connection, to be held until the
    /// join ends or is promoted.
    pub(crate) async fn establish(self) -> Result<(QuicConnection, JoinerCharge), JoinerError> {
        let peer_stats = super::TRANSPORT_METRICS.track_peer(self.source());
        self.ticket.keep();
        let connecting =
            socket::with_poller_holds(&self.cap_holds, || self.incoming.accept_with(self.config))?;
        let connection = connecting.await?;
        let Some(peer) = identity::proven_client_key(&connection) else {
            connection.close(0u32.into(), b"");
            return Err(JoinerError::Unproven);
        };
        Ok((
            QuicConnection::new(
                connection,
                self.permit,
                None,
                peer,
                self.health,
                self.cap_holds,
                peer_stats,
            ),
            self.charge,
        ))
    }
}

/// An incoming connection attempt from an allowed source, holding a permit
/// for its address until the handshake ends.
pub(crate) struct QuicIncoming {
    incoming: quinn::Incoming,
    /// The endpoint's health, for the connection's watcher and closer.
    health: Arc<EndpointHealth>,
    permit: QuicSourcePermit,
    /// The endpoint's server settings with TLS pinned to the key the
    /// source was allowed with.
    config: Arc<quinn::ServerConfig>,
    /// That key, which the handshake must prove.
    peer: PeerKey,
    /// The one ALPN the attempt is accepted with.
    alpn: config::Alpn,
    /// Keeps the address bound to `peer` while the attempt lives.
    hold: KeyHold,
    /// The connection's own record of cap-held transmits, given to its poller.
    cap_holds: Arc<socket::CapHolds>,
}

impl QuicIncoming {
    /// The address the attempt came from, normalized as the allow-set does.
    pub(crate) fn source(&self) -> SocketAddr {
        self.permit.addr()
    }

    /// Whether the attempt is for a native connection: its address was
    /// allowed by `QuicEndpoint::allow_native_peer` (`native::endpoint`).
    pub(crate) fn is_native(&self) -> bool {
        self.alpn == config::Alpn::Native
    }

    /// Drop the attempt without answering it: the client retransmits its
    /// Initial, as after a lost datagram.
    pub(crate) fn ignore(self) {
        self.incoming.ignore();
    }

    /// Whether the sender has shown it can read datagrams sent to this
    /// address, by returning the token of a Retry this endpoint sent there.
    pub(crate) fn address_validated(&self) -> bool {
        self.incoming.remote_address_validated()
    }

    /// Answer with a Retry and give up the attempt, with its permit and key
    /// hold. Stateless: the endpoint keeps nothing until the token comes back,
    /// which arrives as a new attempt. The token is sealed with the endpoint's
    /// `token_key` and checked against that key and this address when it comes
    /// back, before `accept_with`'s per-attempt configuration is involved.
    ///
    /// quinn sends it with `try_send`, so it is lost if the socket or the
    /// egress cap has no room for it, as any datagram can be lost: the client
    /// retransmits its Initial and is answered again.
    pub(crate) fn retry(self) {
        if let Err(refused) = self.incoming.retry() {
            // quinn refuses only an attempt that already carries a Retry
            // token, and that one reads as validated.
            refused.into_incoming().ignore();
        }
    }

    /// Complete the handshake. On failure the permit is dropped with it.
    ///
    /// A socket-adapter panic in this connection's driver during the
    /// handshake (write readiness or send) ends the driver with an error,
    /// which skips quinn's own terminate. The handshake still ends: dropping
    /// the driver drops the second-to-last reference to the connection, and
    /// quinn's `ConnectionRef::drop` (freenet-quinn 0.11.13, `connection.rs:1032`)
    /// then closes it implicitly, so this returns `LocallyClosed` (read as
    /// `EndpointDown` through `QuicEndpoint::error_kind`) and the permit
    /// goes with it. A panic anywhere else in the adapter (another
    /// connection's driver, or the endpoint's receive) ends the endpoint
    /// driver, whose drop ends this connection's driver with INTERNAL_ERROR,
    /// which also reads as `EndpointDown`. `connect` ends the same ways.
    /// Pinned by the `a_panic_during_*_ends_the_handshake_*` and
    /// `a_*_panic_during_connect_ends_the_handshake` tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn establish(self) -> Result<QuicConnection, quinn::ConnectionError> {
        let peer_stats = super::TRANSPORT_METRICS.track_peer(self.source());
        let connecting =
            socket::with_poller_holds(&self.cap_holds, || self.incoming.accept_with(self.config))?;
        let connection = connecting.await?;
        Ok(QuicConnection::new(
            connection,
            self.permit,
            Some(self.hold),
            self.peer,
            self.health,
            self.cap_holds,
            peer_stats,
        ))
    }
}

/// An established QUIC connection. The peer's address stays on the demux
/// socket's allow-set until the connection ends: closed by either side,
/// timed out, failed, or dropped here (dropping closes it).
pub(crate) struct QuicConnection {
    connection: quinn::Connection,
    /// Closes the connection at most once, shared with the path's receive
    /// supervisor.
    closer: QuicCloser,
    /// The key the peer proved in the handshake.
    peer: PeerKey,
    /// This connection's record of cap-held transmits, for the path's watch,
    /// stall count and send gaps.
    cap_holds: Arc<socket::CapHolds>,
    /// Keeps `TRANSPORT_METRICS.per_peer_stats` tracked for this peer while
    /// the connection lives, and removes + fences it on drop (after
    /// `QuicConnection::drop` initiates the close so async `CONNECTION_CLOSE`
    /// datagrams cannot recreate the entry).
    _peer_stats: super::metrics::PeerStatsGuard,
}

impl std::fmt::Debug for QuicConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuicConnection")
            .field("remote", &self.connection.remote_address())
            .finish_non_exhaustive()
    }
}

impl QuicConnection {
    fn new(
        connection: quinn::Connection,
        permit: QuicSourcePermit,
        hold: Option<KeyHold>,
        peer: PeerKey,
        health: Arc<EndpointHealth>,
        cap_holds: Arc<socket::CapHolds>,
        peer_stats: super::metrics::PeerStatsGuard,
    ) -> Self {
        let mut availability = health.watch();
        let mut adapter_panic = health.adapter_panic_watch();
        let closer = QuicCloser::new(connection.clone(), health);
        // The watcher holds the permit, and on the server side the hold
        // binding the address to the client's key, until quinn reports the
        // connection closed, however it ends. Dropping this handle closes it
        // explicitly (see Drop), because the watcher's clone keeps quinn from
        // closing it implicitly. On EVERY Down (a driver that returned, as
        // well as a panic the socket adapter caught) the watcher closes the
        // connection locally with DOWNGRADE: after an adapter panic this
        // connection's driver may have ended without closing it, and a local
        // close is what makes calls waiting on it return an error (quinn's
        // close fails them at once, driver or not). The close is not
        // counted (`QuicCloser::close`), and the peer is not told: nothing
        // can be sent after Down (see `socket`). After a driver return quinn
        // has usually ended the connection already, and the close does
        // nothing. Released (the node dropped the endpoint) closes nothing
        // by itself: the connections stay with their owners. A
        // socket-adapter panic after Released leaves the availability
        // Released but makes every send of the endpoint fail, which can end
        // any of its connection drivers without closing the connection, so
        // the watcher then closes it the same way.
        let watched = connection.clone();
        let down_closer = closer.clone();
        GlobalExecutor::spawn(async move {
            let close_now = async {
                if availability.not_up().await != QuicAvailability::Down
                    && adapter_panic.wait_for(|panicked| *panicked).await.is_err()
                {
                    // Unreachable while this task runs: `down_closer` holds
                    // the health, whose sender therefore outlives this
                    // receiver. Kept as a safe fallback (never close).
                    std::future::pending::<()>().await;
                }
            };
            // Biased: an unbiased select takes its first arm from tokio's
            // runtime RNG, which a simulation does not seed (see
            // `every_quic_select_is_biased`). A connection already closed
            // first: closing it again would be a no-op at best. A single turn,
            // so nothing starves. Cancellation: `close_now` holds only watch
            // receivers, and dropping it closes nothing.
            tokio::select! {
                biased;
                _ = watched.closed() => {}
                _ = close_now => {
                    down_closer.close(QuicCloseCode::Downgrade);
                }
            }
            let reason = watched.closed().await;
            if let quinn::ConnectionError::ApplicationClosed(close) = &reason {
                TRANSPORT_METRICS.record_quic_close_received(
                    close.error_code.into_inner(),
                    watched.remote_address(),
                );
            }
            tracing::debug!(%reason, remote = %watched.remote_address(), "QUIC connection ended");
            drop(hold);
            drop(permit);
        });
        Self {
            connection,
            closer,
            peer,
            cap_holds,
            _peer_stats: peer_stats,
        }
    }

    /// The key the peer proved in the handshake: as client, the server's
    /// expected key; as server, the key the client's address was allowed
    /// with. Attribute the connection to this key, not to its address.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn peer_key(&self) -> &PeerKey {
        &self.peer
    }

    /// The quinn connection.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn inner(&self) -> &quinn::Connection {
        &self.connection
    }
}

impl QuicConnection {
    /// Close the connection with `code`, which the peer reads in its
    /// connection error. Counted once, by code, if the connection was still
    /// open.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn close(&self, code: QuicCloseCode) {
        self.closer.close(code);
    }

    /// The key the peer proved in the handshake.
    pub(crate) fn peer(&self) -> &PeerKey {
        &self.peer
    }

    /// This connection's record of the QUIC transmits the egress cap holds.
    pub(crate) fn cap_holds(&self) -> Arc<socket::CapHolds> {
        self.cap_holds.clone()
    }

    /// The connection's closer, for another task that may close it (the
    /// path's receive supervisor).
    pub(crate) fn closer(&self) -> QuicCloser {
        self.closer.clone()
    }
}

impl Drop for QuicConnection {
    fn drop(&mut self) {
        // #6184: after a panic in a quinn driver is reported, the
        // connection's watcher closes it (see `new`), and its state lock may
        // be poisoned. During an unwind `close_inner` moves the close to a
        // task.
        if self.closer.quinn_may_be_poisoned() {
            return;
        }
        self.closer.close(QuicCloseCode::NodeDroppedPeer);
    }
}

/// Why this node closed a connection, if it said ([`QuicCloser::close_for`]),
/// readable without holding the connection.
#[derive(Clone, Default)]
pub(crate) struct CloseRecord(Arc<std::sync::OnceLock<crate::transport::boundary::QuicPathEnd>>);

impl CloseRecord {
    /// A record of a close for `end`. Tests only.
    #[cfg(test)]
    pub(crate) fn of(end: crate::transport::boundary::QuicPathEnd) -> Self {
        let record = Self::default();
        let _first = record.0.set(end);
        record
    }

    /// Why this node closed the connection, if it closed it with
    /// [`QuicCloser::close_for`].
    pub(crate) fn get(&self) -> Option<crate::transport::boundary::QuicPathEnd> {
        self.0.get().copied()
    }
}

/// Closes one QUIC connection at most once, from any number of clones.
/// Every close the QUIC code sends goes through here.
#[derive(Clone)]
pub(crate) struct QuicCloser {
    connection: quinn::Connection,
    /// Set by the first close attempt, in one step: a second caller, on
    /// any thread, sends and counts nothing.
    closing: Arc<std::sync::atomic::AtomicBool>,
    /// The endpoint's health: a close is counted only while it can still
    /// be sent ([`EndpointHealth::closes_can_be_sent`]).
    health: Arc<EndpointHealth>,
    /// The code of the close this closer sent, if it sent one.
    closed_with: Arc<std::sync::OnceLock<QuicCloseCode>>,
    /// Why this node closed, when the caller said (`close_for`). Set before
    /// the close is sent, so whoever sees the connection end sees it.
    closed_for: Arc<std::sync::OnceLock<crate::transport::boundary::QuicPathEnd>>,
}

impl QuicCloser {
    /// Whether a panic in a quinn driver of this connection's endpoint was
    /// reported (`EndpointHealth::quinn_panicked`, which also sets the
    /// adapter-panic flag read here; after a socket-adapter panic this is
    /// `true` too). The panic may have poisoned this connection's state
    /// lock, which most quinn calls unwrap (#6184).
    pub(crate) fn quinn_may_be_poisoned(&self) -> bool {
        self.health.has_adapter_panicked()
    }

    /// The connection's smoothed round trip, as quinn estimates it.
    pub(crate) fn rtt(&self) -> std::time::Duration {
        self.connection.rtt()
    }

    fn new(connection: quinn::Connection, health: Arc<EndpointHealth>) -> Self {
        Self {
            connection,
            closing: Arc::default(),
            health,
            closed_with: Arc::default(),
            closed_for: Arc::default(),
        }
    }

    /// Close the connection with `code` and count it, if no close was
    /// attempted before and the connection is still open. Returns whether
    /// this call closed it. Only if still open: closing an ended connection
    /// would count a close that sent nothing and replace the reason quinn
    /// reports (the peer's close) with LocallyClosed. A peer close landing
    /// between the check and `close` is still reported as LocallyClosed and
    /// counted; two local closers can no longer both count.
    ///
    /// Not counted once the endpoint is Down or its socket adapter caught a
    /// panic: quinn's drivers may have ended by then, so the close may never
    /// leave. `quic_close_sent_*` counts closes queued while they could be
    /// sent (an upper bound: a panic just after the count can still stop
    /// one). That covers the
    /// close the connection's watcher makes on Down, and a close after a
    /// panic that left the endpoint Released.
    ///
    /// During an unwind the close is sent from a task (`close_inner`), and
    /// `true` means only that this call took it.
    pub(crate) fn close(&self, code: QuicCloseCode) -> bool {
        self.close_with_reason(code, code.reason())
    }

    /// [`Self::close`] with `reason` in place of the code's own text: the
    /// native Hello exchange closes with `VERSION_INCOMPATIBLE` and this
    /// node's 8 version bytes.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn close_with_reason(&self, code: QuicCloseCode, reason: &[u8]) -> bool {
        self.close_inner(code, reason, None)
    }

    /// [`Self::close`], recording `cause` as why this node closed
    /// ([`Self::closed_for`]) if this call closes the connection.
    pub(crate) fn close_for(
        &self,
        code: QuicCloseCode,
        cause: crate::transport::boundary::QuicPathEnd,
    ) -> bool {
        self.close_inner(code, code.reason(), Some(cause))
    }

    fn close_inner(
        &self,
        code: QuicCloseCode,
        reason: &[u8],
        cause: Option<crate::transport::boundary::QuicPathEnd>,
    ) -> bool {
        if self.closing.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return false;
        }
        // #6184: `close_reason` and `close` unwrap the connection's state
        // lock, which a panic in a quinn driver may have poisoned. During an
        // unwind (a `Drop` that tears a path down, such as a session's
        // `EndOnExit`) a second panic would abort the process, so the close
        // runs in a task of its own, where a panic ends only that task. Not
        // skipped on `quinn_may_be_poisoned`: that flag is endpoint-wide, and
        // the watcher's close of every sound connection goes through here.
        // With no runtime the node is stopping, and nothing is closed.
        if std::thread::panicking() {
            if tokio::runtime::Handle::try_current().is_ok() {
                let (closer, reason) = (self.clone(), reason.to_vec());
                // Intentionally detached and unmonitored: short-lived, and a
                // panic in it ends only this task.
                drop(GlobalExecutor::spawn(async move {
                    closer.send_close(code, &reason, cause);
                }));
            }
            return true;
        }
        self.send_close(code, reason, cause)
    }

    /// The part of [`Self::close_inner`] that calls quinn, once this closer
    /// has taken the close.
    fn send_close(
        &self,
        code: QuicCloseCode,
        reason: &[u8],
        cause: Option<crate::transport::boundary::QuicPathEnd>,
    ) -> bool {
        if self.connection.close_reason().is_some() {
            return false;
        }
        if let Some(cause) = cause {
            let _first = self.closed_for.set(cause);
        }
        if self.health.closes_can_be_sent() {
            TRANSPORT_METRICS.record_quic_close_sent(code, self.connection.remote_address());
        }
        self.connection.close(code.code().into(), reason);
        let _first = self.closed_with.set(code);
        true
    }

    /// The code of the close this node sent on the connection, if it sent one.
    pub(crate) fn closed_with(&self) -> Option<QuicCloseCode> {
        self.closed_with.get().copied()
    }

    /// Why this node closed the connection, if it closed it with
    /// [`Self::close_for`].
    pub(crate) fn closed_for(&self) -> Option<crate::transport::boundary::QuicPathEnd> {
        self.closed_for.get().copied()
    }

    /// A handle on [`Self::closed_for`] that does not hold the connection,
    /// for whoever must read why it was closed after letting it go.
    pub(crate) fn close_record(&self) -> CloseRecord {
        CloseRecord(Arc::clone(&self.closed_for))
    }

    /// Whether the connection is still open (quinn has no close reason).
    pub(crate) fn is_open(&self) -> bool {
        self.connection.close_reason().is_none()
    }

    /// The connection's remote address (for logs).
    pub(crate) fn remote_address(&self) -> SocketAddr {
        self.connection.remote_address()
    }

    /// Mark a close as in progress without closing (tests: a second
    /// closer arriving while the first has not closed yet).
    #[cfg(test)]
    pub(crate) fn mark_closing(&self) {
        self.closing
            .store(true, std::sync::atomic::Ordering::Release);
    }
}
