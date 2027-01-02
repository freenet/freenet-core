use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::time::Duration;

use crate::config::{GlobalExecutor, GlobalRng, PCK_VERSION};
use crate::transport::crypto::TransportSecretKey;
use crate::transport::packet_data::UnknownEncryption;
use crate::transport::symmetric_message::OutboundConnection;
use crate::util::backoff::ExponentialBackoff;
use aes_gcm::{Aes128Gcm, KeyInit};
#[cfg(test)]
use dashmap::DashSet;
use futures::{
    Future, FutureExt, TryFutureExt,
    future::BoxFuture,
    stream::{FuturesUnordered, StreamExt},
};
use recv_errors::{RecvErrorAction, RecvErrorLog, RecvErrorPause, RecvErrorTracker};
use tokio::{
    net::UdpSocket,
    sync::{mpsc, oneshot},
};
use tracing::{Instrument, span};
use version_cmp::PROTOC_VERSION;
pub(crate) use version_cmp::{OWN_FLOOR, OWN_VERSION};

/// The UDP handshake's version rules, for the `Hello` of a native QUIC
/// connection (#5940, design 2.1), so both paths read a peer's version the
/// same way.
pub(crate) mod native_version {
    use super::version_cmp::{
        PROTOC_VERSION, is_compatible, parse_version_bytes, remote_requires_newer_than_us,
    };

    /// This build's 8 version bytes, as the UDP handshake sends them.
    pub(crate) const OWN: [u8; 8] = PROTOC_VERSION;

    /// Check a peer's version bytes as the UDP handshake checks an intro's:
    /// the version is reported (`report_peer_version`) either way, and a peer
    /// whose floor is above this build asks for an urgent update
    /// ([`needs_urgent_update`]). `Err` names why the two cannot talk.
    pub(crate) fn check(remote: &[u8; 8]) -> Result<(u8, u8, u16), String> {
        check_then(remote, crate::transport::signal_urgent_update)
    }

    /// [`check`] with the urgent-update signal as `urgent`, so a test can see
    /// it fire without latching the process-wide flag.
    fn check_then(remote: &[u8; 8], urgent: impl FnOnce()) -> Result<(u8, u8, u16), String> {
        match is_compatible(&OWN, remote) {
            Ok(info) => {
                crate::transport::report_peer_version(info.version);
                Ok(info.version)
            }
            Err(reason) => {
                crate::transport::report_peer_version(parse_version_bytes(remote).version);
                if needs_urgent_update(remote) {
                    urgent();
                }
                Err(reason)
            }
        }
    }

    /// Whether a peer's version bytes say this build must update: the peer's
    /// floor is above this build.
    pub(crate) fn needs_urgent_update(remote: &[u8; 8]) -> bool {
        remote_requires_newer_than_us(&OWN, remote)
    }

    /// A peer closed with `VERSION_INCOMPATIBLE`, its version bytes as the
    /// reason; sets the version-mismatch signal when
    /// [`rejection_signals_mismatch`] says so.
    pub(crate) fn rejected_by(peer_version: &[u8], peer_is_gateway: bool) {
        rejected_by_then(
            peer_version,
            peer_is_gateway,
            crate::transport::signal_version_mismatch,
        );
    }

    /// [`rejected_by`] with the mismatch signal as `mismatch`, so a test can
    /// see it fire without latching the process-wide flag.
    fn rejected_by_then(peer_version: &[u8], peer_is_gateway: bool, mismatch: impl FnOnce()) {
        if rejection_signals_mismatch(peer_version, peer_is_gateway) {
            mismatch();
        }
    }

    /// As for a gateway's version-mismatch ack on UDP, only a gateway's
    /// rejection counts, only when its floor is above this build, and only
    /// with a reason of exactly 8 bytes.
    pub(crate) fn rejection_signals_mismatch(peer_version: &[u8], peer_is_gateway: bool) -> bool {
        let Ok(bytes) = <[u8; 8]>::try_from(peer_version) else {
            return false;
        };
        peer_is_gateway && remote_requires_newer_than_us(&OWN, &bytes)
    }

    #[cfg(test)]
    mod tests {
        use super::super::version_cmp::OWN_VERSION;
        use super::*;

        /// Version bytes in format 1 for this build's major.minor, with
        /// `patch` and a floor of `floor`.
        fn same_series(patch: u16, floor: u16) -> [u8; 8] {
            let (major, minor, _) = OWN_VERSION;
            let [p_hi, p_lo] = patch.to_be_bytes();
            let [f_hi, f_lo] = floor.to_be_bytes();
            [0xFF, major, minor, p_hi, p_lo, f_hi, f_lo, 1]
        }

        /// A peer whose floor is above this build.
        fn requires_newer() -> [u8; 8] {
            let own = OWN_VERSION.2;
            let newer = same_series(own + 2, own + 1);
            assert!(remote_requires_newer_than_us(&OWN, &newer), "premise");
            newer
        }

        /// Only a gateway's rejection whose floor is above this build sets
        /// the mismatch signal; an ordinary peer's, a gateway at this build's
        /// version, and a reason that is not 8 bytes do not.
        #[test]
        fn only_a_gateway_requiring_a_newer_build_signals_a_mismatch() {
            let newer = requires_newer();
            assert!(rejection_signals_mismatch(&newer, true));
            assert!(!rejection_signals_mismatch(&newer, false));
            assert!(!rejection_signals_mismatch(&OWN, true));
            assert!(!rejection_signals_mismatch(&newer[..7], true));
            let mut long = newer.to_vec();
            long.push(0);
            assert!(!rejection_signals_mismatch(&long, true));
            // And the signal is really sent, and only then; through a counter,
            // so no process-wide flag is latched for other tests.
            for (version, gateway, expected) in [
                (&newer[..], true, 1),
                (&newer[..], false, 0),
                (&OWN[..], true, 0),
            ] {
                let mut fired = 0;
                rejected_by_then(version, gateway, || fired += 1);
                assert_eq!(fired, expected, "gateway {gateway}");
            }
        }

        /// A version read in a handshake reaches the function the auto-update
        /// check reads (`get_highest_seen_version`, in `bin/freenet.rs`),
        /// through the one process-wide tracker (#6598). Uses the highest
        /// encodable version: no concurrent handshake in another test can
        /// report a higher one, so the read is the same whatever else runs.
        /// It leaves that version trusted in the tracker for the rest of the
        /// process; no other lib test reads it.
        #[test]
        fn a_version_seen_in_a_handshake_reaches_the_update_check() {
            const HIGHEST: [u8; 8] = [0xFF, 255, 255, 0xFF, 0xFF, 0, 0, 1];
            // Two handshakes, as the tracker trusts a version only after two
            // reports. `check_then` is the handshake's own check; the no-op
            // stands in for the urgent-update signal so no process-wide
            // flag is latched.
            for _ in 0..2 {
                // No build of this crate is compatible with version 255.255,
                // so this takes the rejecting arm, which reports it too.
                assert!(check_then(&HIGHEST, || {}).is_err());
            }
            assert_eq!(
                crate::transport::get_highest_seen_version(),
                Some((255, 255, 65535))
            );
        }

        /// A peer whose floor is above this build is incompatible and asks
        /// for an urgent update; a peer this build is compatible with does
        /// not.
        #[test]
        fn a_peer_requiring_a_newer_build_asks_for_an_urgent_update() {
            let newer = requires_newer();
            assert!(needs_urgent_update(&newer));
            assert!(!needs_urgent_update(&OWN));
            let mut fired = 0;
            assert!(check_then(&newer, || fired += 1).is_err());
            assert_eq!(fired, 1);
            let mut fired = 0;
            assert_eq!(check_then(&OWN, || fired += 1), Ok(OWN_VERSION));
            assert_eq!(fired, 0);
        }
    }
}

use super::{
    Socket, SocketRead, TransportError, UdpError, UdpErrorKind,
    congestion_control::{CongestionControl, CongestionControlConfig},
    crypto::{TransportKeypair, TransportPublicKey},
    demux::DemuxSocket,
    global_bandwidth::GlobalBandwidthManager,
    packet_data::{
        MAX_PACKET_SIZE, MAX_RECV_PACKET_SIZE as RECV_BUF_SIZE, PacketData, SymmetricAES,
    },
    peer_connection::{InboundPacket, PeerConnection, RemoteConnection, initial_paced_rate},
    sent_packet_tracker::SentPacketTracker,
    symmetric_message::{SymmetricMessage, SymmetricMessagePayload},
    token_bucket::TokenBucket,
};
use crate::simulation::{RealTime, TimeSource, VirtualTime};
use crate::transport::in_memory_socket::get_socket_virtual_time;
use crate::transport::metrics::NatAttemptOrigin;
use crate::transport::ramp::{RestartRamp, gw_ramp_rate};
use stray_intro::RecentTraversalFailures;

// Constants for interval increase
const INITIAL_INTERVAL: Duration = Duration::from_millis(50);

/// Capacity of the inbound packet channel from connection_handler to PeerConnection.
///
/// At FixedRate 10 Mbps (~892 packets/sec), 2048 packets provides ~2.3 seconds
/// of buffer headroom, up from ~1.1 seconds at capacity 1000.
const INBOUND_CHANNEL_CAPACITY: usize = 2048;

/// Capacity of the channel the listener uses to forward a remote's packets to
/// the handshake task waiting for its ack (`gateway_connection`: a gateway
/// admitting a joiner, or any peer accepting a restarted peer).
const GATEWAY_HANDSHAKE_CHANNEL_CAPACITY: usize = 100;

/// How long a handshake task (`gateway_connection`) waits, after sending its
/// ack, for a packet under the inbound key the ack carried.
const GATEWAY_HANDSHAKE_DEADLINE: Duration = Duration::from_secs(5);

/// Packets from an address with a pending restart handshake that the listener
/// may try under the handshake's inbound key before handing them to the
/// established session, as a burst. The budget refills at
/// [`RESTART_TRIAL_REFILL_PER_SEC`]; a packet that arrives while it is empty
/// goes to the established session without a try. So one pending restart
/// costs the listener at most `RESTART_TRIAL_BURST` +
/// `RESTART_TRIAL_REFILL_PER_SEC` x 5 s extra symmetric decrypts over its
/// deadline ([`GATEWAY_HANDSHAKE_DEADLINE`]). A replacement starts with a
/// fresh burst and takes the address's 1/s intro slot, so any one-second
/// window, which can hold the replaced handshake's burst and the new one's,
/// sees at most 2 x `RESTART_TRIAL_BURST` + `RESTART_TRIAL_REFILL_PER_SEC`
/// such decrypts from an address. Traffic from the address below the refill rate never
/// empties the budget, so the remote's answer under that key is tried;
/// sustained traffic above it while a restart is pending can leave the
/// answer untried.
const RESTART_TRIAL_BURST: u32 = 16;

/// Refill rate of the restart trial budget ([`RESTART_TRIAL_BURST`]), in
/// packets per second.
const RESTART_TRIAL_REFILL_PER_SEC: u64 = 200;

/// Minimum interval between asymmetric decryption attempts for the same address.
/// Prevents CPU exhaustion from attackers sending intro-sized packets.
/// Note: X25519 decryption is ~100x faster than RSA-2048, so this is very conservative.
const ASYM_DECRYPTION_RATE_LIMIT: Duration = Duration::from_secs(1);

/// Interval for cleaning up expired rate limit entries.
/// This prevents unbounded growth of the last_asym_attempt HashMap.
const RATE_LIMIT_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

/// Bounds on the work and state a gateway spends on legacy-UDP intros from
/// senders it has not authenticated.
///
/// Per-sender counts are keyed by [`intro_group`], not by `IP:port`: IPv4
/// senders share one count per address, IPv6 senders one per /64 (test builds
/// count a loopback or unspecified sender per socket address; see
/// `IntroGroup::Exact`).
///
/// Smallest intro a released node sends: packet type (1), ephemeral X25519
/// key (32), Poly1305 tag (16), protocol version (8) and session key (16).
/// Anything shorter cannot start a handshake, so it is dropped before any
/// decrypt.
const GW_MIN_INTRO_LEN: usize = crate::transport::crypto::PACKET_TYPE_SIZE
    + crate::transport::crypto::X25519_PUBLIC_KEY_SIZE
    + 16
    + PROTOC_VERSION.len()
    + 16;
/// Intro decrypts per second, across all senders. Every intro that reaches
/// the X25519 operation takes a token first, whether or not it decrypts, so
/// this bounds the listener's asymmetric work. The bucket has no key, so no
/// sender's share depends on whose address it is. It also bounds how fast
/// handshakes can be admitted, which is what makes evicting the oldest pending
/// handshake safe (see [`GW_MAX_PENDING_HANDSHAKES`]).
const GW_INTRO_DECRYPTS_PER_SEC: u64 = 400;
/// Most decrypt tokens the bucket holds.
const GW_INTRO_DECRYPT_BURST: u64 = 100;
/// Decrypts one group may cause per [`GW_INTRO_COUNT_WINDOW`] before it is
/// demoted. Every decrypt counts, whether it succeeded or not; retransmitted
/// copies of a pending handshake's intro are dropped before the decrypt and
/// do not. Demotion never stops a group entirely: it may take a decrypt
/// token while the bucket is at least half full and, below that, one every
/// [`GW_DEMOTED_LOW_TOKEN_INTERVAL`]. Demotion does not touch the restart
/// ramp, where every group, demoted or not, takes at most half of each
/// window, so the ramp can refuse a group for the rest of a window.
const GW_INTRO_DEMOTE_AFTER: u32 = 32;
/// A demoted group may still take one token from the lower half of the
/// bucket this often, so it competes like any other sender for at least one
/// intro per interval.
const GW_DEMOTED_LOW_TOKEN_INTERVAL: Duration = Duration::from_secs(1);
/// Window over which [`GW_INTRO_DEMOTE_AFTER`] is counted.
const GW_INTRO_COUNT_WINDOW: Duration = Duration::from_secs(10);
/// Most groups whose decrypt count is tracked at once.
/// The least recently charged group is forgotten at the limit, which only
/// resets that group's count.
const GW_MAX_TRACKED_INTRO_GROUPS: usize = 16_384;
/// Gateway handshakes in progress at once, across all senders. At the limit
/// the oldest pending handshake is evicted to admit a new one, never the new
/// one refused. Admissions are capped by the decrypt bucket, and an entry is
/// evicted only after this many newer admissions, so an admitted handshake
/// lives at least `(1024 - 100) / 400 = 2.3 s` however fast intros arrive:
/// longer than a joiner needs to answer the gateway's ack.
const GW_MAX_PENDING_HANDSHAKES: usize = 1024;
/// Most addresses remembered as running an incompatible version. The least
/// recently added is forgotten at the limit, which only sends that address
/// through the normal handshake path again.
const MAX_OUTDATED_PEERS: usize = 4096;

/// Duration to keep connections in RecentlyClosed state.
/// Allows in-flight packets to drain without triggering asymmetric decryption.
const RECENTLY_CLOSED_DURATION: Duration = Duration::from_secs(2);

// Gateway restart join ramp: the constants, `gw_ramp_rate` and the native
// path's own ramp are in `super::ramp`.

/// How long to remember an address refused for its protocol version (10 minutes).
/// Until then the listener drops its packets, except a compatible intro and,
/// while this node is dialling the address or has a session there, non-intros.
const OUTDATED_PEER_EXPIRY: Duration = Duration::from_secs(600);

/// Window used to sample the congestion controller's current rate when
/// initializing a token bucket. Must stay in sync with `MIN_BUCKET_CAPACITY_BYTES`:
/// the bucket holds exactly one window's worth of tokens at the initial rate
/// (`initial_rate / 10` == `initial_rate * TOKEN_BUCKET_WINDOW`).
const TOKEN_BUCKET_WINDOW: Duration = Duration::from_millis(100);

/// Minimum token bucket capacity in bytes (8 KiB floor).
///
/// Prevents the bucket from becoming so small that a single max-size packet
/// (~1200 bytes) cannot be admitted, stalling connections at very low rates.
/// 8 KiB (~6–7 max-size packets) provides enough headroom for burst handling
/// without allowing large uncontrolled bursts.
pub(in crate::transport) const MIN_BUCKET_CAPACITY_BYTES: usize = 8192;

pub type SerializedMessage = Vec<u8>;

type GatewayConnectionFuture<S, T> =
    BoxFuture<'static, Result<(RemoteConnection<S, T>, InboundRemoteConnection), TransportError>>;

type TraverseNatFuture<S, T> =
    BoxFuture<'static, Result<(RemoteConnection<S, T>, InboundRemoteConnection), TransportError>>;

/// Maximum retries for socket binding in case of transient port conflicts.
/// This handles race conditions in test environments where ports are released
/// and rebound quickly.
const SOCKET_BIND_MAX_RETRIES: usize = 5;

/// Backoff configuration for socket bind retries.
/// Base delay of 50ms, max delay of 1s (exponential backoff: 50ms, 100ms, 200ms, 400ms, 800ms).
const SOCKET_BIND_BACKOFF: ExponentialBackoff =
    ExponentialBackoff::new(Duration::from_millis(50), Duration::from_secs(1));

/// Create a pair of connection handlers for managing transport connections.
///
/// This is the main entry point for establishing UDP connections with NAT traversal.
/// Returns an outbound handler (for initiating connections) and inbound handler
/// (for receiving connection notifications).
///
/// # Arguments
/// * `keypair` - X25519 keypair for this peer
/// * `listen_host` - IP address to bind to (default `::` for dual-stack on all interfaces)
/// * `listen_port` - UDP port to bind to
/// * `is_gateway` - Whether this peer acts as a gateway
/// * `bandwidth_limit` - Optional per-connection bandwidth limit in bytes/sec
/// * `global_bandwidth` - Optional shared bandwidth manager
/// * `ledbat_min_ssthresh` - Optional minimum slow-start threshold for LEDBAT
/// * `congestion_config` - Optional congestion control config (defaults to FixedRate)
#[allow(clippy::too_many_arguments)]
pub async fn create_connection_handler<S: Socket>(
    keypair: TransportKeypair,
    listen_host: IpAddr,
    listen_port: u16,
    is_gateway: bool,
    bandwidth_limit: Option<usize>,
    global_bandwidth: Option<Arc<GlobalBandwidthManager>>,
    ledbat_min_ssthresh: Option<usize>,
    congestion_config: Option<CongestionControlConfig>,
    ack_version_floor_override: Option<(u8, u8, u16)>,
) -> Result<
    (
        OutboundConnectionHandler<DemuxSocket<S>>,
        InboundConnectionHandler<DemuxSocket<S>>,
        tokio::task::JoinHandle<TransportError>,
    ),
    TransportError,
> {
    bind_udp_listener::<S>(
        keypair,
        listen_host,
        listen_port,
        is_gateway,
        UdpTransportConfig {
            bandwidth_limit,
            global_bandwidth,
            ledbat_min_ssthresh,
            congestion_config,
            ack_version_floor_override,
            legacy_responder_override: None,
            // `create_connection_handler` is the test and tool entry point;
            // the node opens the transport through `open_udp_transport`.
            quic: None,
            quic_policy: None,
            advertised_version_override: None,
            task_registrar: None,
            link_quality: None,
        },
    )
    .await
}

/// The UDP transport's tuning knobs, passed by name so that two knobs of the
/// same type cannot be swapped by position.
#[derive(Default)]
pub(crate) struct UdpTransportConfig {
    /// Per-connection bandwidth limit in bytes/sec.
    pub(crate) bandwidth_limit: Option<usize>,
    /// Shared bandwidth manager.
    pub(crate) global_bandwidth: Option<Arc<GlobalBandwidthManager>>,
    /// Minimum slow-start threshold for LEDBAT.
    pub(crate) ledbat_min_ssthresh: Option<usize>,
    /// Congestion control config (defaults to FixedRate).
    pub(crate) congestion_config: Option<CongestionControlConfig>,
    /// The #5161 version-carrying-ack floor override; `None` in production.
    pub(crate) ack_version_floor_override: Option<(u8, u8, u16)>,
    /// Test override for `legacy_responder::LEGACY_RESPONDER_ENABLED`:
    /// `Some(version)` turns the responder on and names that version in its
    /// reply. `None` uses the constant.
    pub(crate) legacy_responder_override: Option<String>,
    /// QUIC endpoint settings when `transport-quic` is on, `None` (no
    /// endpoint, no QUIC ingress) when it is off. See `transport::quic`.
    pub(crate) quic: Option<super::quic::QuicSettings>,
    /// Where the QUIC paths record per-peer packet counts for routing
    /// (`ring::link_quality`); the node passes its ring's table. `None` (tools
    /// and tests) records nothing.
    pub(crate) link_quality: Option<Arc<crate::ring::link_quality::LinkQuality>>,
    /// What the node's upgrade policy reads from its configuration. Without it,
    /// or without [`Self::task_registrar`], the node never upgrades a session,
    /// whatever `quic` says, as for tools and tests that open only an endpoint.
    pub(crate) quic_policy: Option<super::quic::upgrade::policy::QuicPolicyConfig>,
    /// Simulation-only: the version this node advertises in its handshakes
    /// (the intro packet and `AckConnectionV2`), so a simulation can emulate
    /// an older peer. Only what the node TELLS its peers changes; the node
    /// still checks compatibility with its real version and still decodes
    /// everything the real binary decodes. `None` (the real version) in
    /// production.
    pub(crate) advertised_version_override: Option<(u8, u8, u16)>,
    /// Registers the tasks the transport starts once it is open (the QUIC
    /// accept loop) with the node's background-task monitor. The node
    /// passes one; `None` (tools and tests) starts no accept loop.
    pub(crate) task_registrar: Option<crate::node::background_task_monitor::LateRegistrar>,
}

pub(super) type UdpListenerParts<S> = (
    OutboundConnectionHandler<S>,
    InboundConnectionHandler<S>,
    tokio::task::JoinHandle<TransportError>,
);

/// Bind the UDP socket and start its listener.
///
/// This is the one place the transport binds its socket, for the real UDP
/// sockets and `SimulationSocket` alike, so it is where the socket is wrapped
/// in [`DemuxSocket`]: everything the listener receives has passed through the
/// first-byte split.
pub(super) async fn bind_udp_listener<S: Socket>(
    keypair: TransportKeypair,
    listen_host: IpAddr,
    listen_port: u16,
    is_gateway: bool,
    config: UdpTransportConfig,
) -> Result<UdpListenerParts<DemuxSocket<S>>, TransportError> {
    // Bind the UDP socket to the specified port with retry for transient failures
    let bind_addr: SocketAddr = (listen_host, listen_port).into();
    tracing::debug!(
        target: "freenet_core::transport::send_debug",
        bind_addr = %bind_addr,
        is_gateway,
        "Binding UDP socket"
    );

    // In simulation the QUIC endpoint runs on the network's `VirtualTime`,
    // so quinn's timers (handshake, loss detection, idle) follow the
    // simulated clock and a seeded run repeats. `None` outside simulation,
    // where it runs on `RealTime`.
    let quic_virtual_time = config
        .quic
        .as_ref()
        .and_then(|_| get_socket_virtual_time(&bind_addr));
    // The node-wide egress cap is built whenever `global_bandwidth` is present,
    // starting disabled (`rate == 0`) on uncapped nodes so the local dashboard
    // can toggle a cap live without restarting (#6375). When disabled,
    // `DemuxSocket::egress_cap()` returns `None` after a single relaxed load so
    // uncapped sends skip bucket accounting completely.
    //
    // The QUIC endpoint must run on the cap's clock: a hold's age is
    // measured on the path's clock against a bound in the cap's time (see
    // `QuicEndpoint::bind`). So a simulated node with QUIC builds the cap
    // on the same `VirtualTime` as its endpoint; the cap's clock and its
    // cancelable timers are then simulated time, and a seeded run repeats.
    // If the endpoint then fails to bind (`bind_or_warn`), the cap stays on
    // `VirtualTime` with no endpoint. Everywhere else, in production and in a simulated node
    // without QUIC, the cap runs on `RealTime`, as the listener built below
    // does: UDP stream senders sleep and time out on the connection's own
    // time source, and a cap on `VirtualTime` would compute their deficits
    // on another clock.
    let egress_cap = config.global_bandwidth.as_ref().map(|manager| {
        let initial_rate = manager.total_limit() as u64;
        Arc::new(match quic_virtual_time.clone() {
            Some(time) => super::egress_cap::EgressCap::new_live(initial_rate, time),
            None => super::egress_cap::EgressCap::new_live(initial_rate, RealTime::new()),
        })
    });
    let socket = Arc::new(
        bind_socket_with_retry::<DemuxSocket<S>>(bind_addr, SOCKET_BIND_MAX_RETRIES)
            .await?
            .with_shared_egress_cap(egress_cap),
    );
    #[cfg(test)]
    super::in_memory_socket::record_egress_cap_probe(bind_addr, Arc::downgrade(&socket));
    // With `transport-quic` off nothing is built and no QUIC ingress is
    // enabled, so QUIC-class datagrams stay `quic_ingress_no_ingress`. With
    // it on the endpoint runs on the egress cap's clock (`RealTime`, or the
    // simulation's `VirtualTime` in a simulation, see above), authenticates
    // with this node's transport key, and has an empty allow-set: nothing reaches it until an upgrade path allows a peer.
    // Each QUIC connection's window is capped at the rate the UDP token
    // bucket paces a connection at (`quic::recycle::CappedCubic`).
    let quic_settings = config
        .quic
        .clone()
        .map(|settings| super::quic::QuicSettings {
            // The native Hello advertises what the UDP intro packet does.
            hello_version: config
                .advertised_version_override
                .map(version_cmp::encode_version),
            link_quality: config.link_quality.clone(),
            rate_limit: super::quic::config::QuicRateLimit::new(
                config.bandwidth_limit,
                config.global_bandwidth.clone(),
            ),
            ..settings
        });
    let quic_endpoint = quic_settings.as_ref().and_then(|settings| {
        let socket = socket.clone();
        match quic_virtual_time.clone() {
            // Building the endpoint draws quinn's RNG seed from `GlobalRng`.
            // A side stream (named by the bind address) keeps that draw out
            // of the run's main stream, so an endpoint that is bound and idle
            // does not change any later random choice of the run. Once it
            // opens connections, quinn's connection-ID draws (the
            // `initial_dst_cid_provider` in `quic::config` and the CID
            // generator) take from the main stream inside quinn's tasks.
            Some(time) => GlobalRng::with_side_stream(side_stream_of(bind_addr), || {
                super::quic::QuicEndpoint::bind_or_warn(socket, bind_addr, time, settings, &keypair)
            }),
            None => super::quic::QuicEndpoint::bind_or_warn(
                socket,
                bind_addr,
                RealTime::new(),
                settings,
                &keypair,
            ),
        }
    });

    // A node whose QUIC endpoint cannot be built, with no UDP to fall back to
    // (`breaker::UDP_FALLBACK` is true today, so this never fires), has no
    // transport: it exits after the update check, so the release that fixes it
    // is staged first (`quic::fatal_exit`, W-S6).
    #[cfg(feature = "testing")]
    let quic_endpoint =
        if quic_endpoint.is_some() && std::env::var_os(TEST_QUIC_BIND_FAILS_ENV).is_some() {
            tracing::warn!("Test build: the QUIC endpoint is treated as not built");
            None
        } else {
            quic_endpoint
        };
    if quic_settings.is_some()
        && quic_endpoint.is_none()
        && super::quic::fatal_exit::bind_failure_is_fatal()
    {
        crate::node::exit_for_quic_bind_failure().await;
    }

    // Native joins carry application data at once, which `shadow` promises to
    // keep on UDP, and respect `quic-max-paths` and the crash-loop breaker.
    // Only a node whose policy allows native connections admits them.
    let admits_native = config
        .quic_policy
        .as_ref()
        .is_some_and(|policy| policy.allows_native());
    // Gateway admission of native joins from sources nobody named (#5940
    // A7b), on the endpoint's clock. On for every gateway since the floor
    // release (`admission::enabled_at`; a test can turn it off or on for one
    // listener). On a non-gateway, or with admission off, the only additions
    // are an idle queue and its poll, one atomic load per datagram from a
    // source not on the allow-set, and counters that stay 0.
    // The native path's restart join ramp starts here, at bind, and is the
    // one every rebuilt endpoint uses (`ramp::RestartRamp`).
    let native_ramp = match quic_virtual_time.clone() {
        Some(clock) => RestartRamp::on(clock),
        None => RestartRamp::on(RealTime::new()),
    };
    admit_native_joins_if_on(
        quic_endpoint.as_ref(),
        is_gateway,
        admits_native,
        bind_addr,
        quic_virtual_time.clone(),
        &native_ramp,
    );
    // What a node that rebuilds its endpoint when it dies (`quic::rebuild`)
    // builds in place of the dead one: the same build, on this socket.
    let rebuild_endpoint = quic_endpoint
        .as_ref()
        .and(quic_settings.clone())
        .map(|settings| {
            endpoint_rebuilder(
                socket.clone(),
                bind_addr,
                keypair.clone(),
                is_gateway,
                admits_native,
                settings,
                quic_virtual_time.clone(),
                native_ramp.clone(),
            )
        });

    // Test builds only: kill the endpoint after the delay this variable
    // names, through a caught socket adapter panic, so a real-process test can
    // drive the node's reaction to endpoint death
    // (`tests/graceful_shutdown_exit_code.rs`). `testing` is not a release
    // feature: the release workflows build `-p freenet` without it. A
    // workspace-wide build does get it, because fdev enables it, so such a
    // binary obeys this variable too; nothing sets it outside the tests.
    #[cfg(feature = "testing")]
    if let Some(endpoint) = &quic_endpoint {
        fail_endpoint_from_env(endpoint);
    }
    if let (Some(_), Some(settings)) = (&quic_endpoint, &quic_settings) {
        super::TRANSPORT_METRICS.set_quic_flow_control_window_bytes(settings.window_bytes());
    }
    #[cfg(any(test, feature = "testing"))]
    if let Some(endpoint) = &quic_endpoint {
        super::in_memory_socket::record_quic_endpoint_clock(bind_addr, endpoint.clock_type());
    }
    tracing::info!(
        target: "freenet_core::transport::send_debug",
        bind_addr = %bind_addr,
        is_gateway,
        "UDP socket bound successfully"
    );
    OutboundConnectionHandler::config_listener(
        socket,
        keypair,
        is_gateway,
        (listen_host, listen_port).into(),
        config,
        quic_endpoint,
        rebuild_endpoint,
    )
}

/// Admit native joins from sources nobody named on `endpoint`, on the
/// endpoint's clock, when this gateway does (`quic::admission`) and its policy
/// allows native connections (`allows_native`: `prefer` mode,
/// `quic-max-paths > 0`, and unsuppressed breaker).
fn admit_native_joins_if_on(
    endpoint: Option<&super::quic::QuicEndpoint>,
    is_gateway: bool,
    allows_native: bool,
    bind_addr: SocketAddr,
    quic_virtual_time: Option<VirtualTime>,
    ramp: &Arc<RestartRamp>,
) {
    if let Some(endpoint) = endpoint.filter(|_| allows_native) {
        if super::quic::admission::enabled_at(is_gateway, bind_addr) {
            let enabled = match quic_virtual_time {
                Some(time) => endpoint.enable_gateway_admission(time, ramp.clone()),
                None => endpoint.enable_gateway_admission(RealTime::new(), ramp.clone()),
            };
            tracing::info!(enabled, "QUIC gateway admission of native joins");
        }
    }
}

/// How a node that rebuilds its endpoint (`quic::rebuild`) builds one in
/// place of a dead one: as `bind_udp_listener` built the first, on the same
/// socket, clock (and `GlobalRng` side stream, in a simulation), settings and
/// key, with the same admission, replacing the socket's QUIC ingress
/// (`QuicEndpoint::rebuild`). The test-only faults of the first build (the
/// endpoint-down variable, the trace's `fail_endpoint_at`) are not set again.
// Each argument is something a rebuilt endpoint needs from the first build.
#[allow(clippy::too_many_arguments)]
fn endpoint_rebuilder<S: Socket>(
    socket: Arc<DemuxSocket<S>>,
    bind_addr: SocketAddr,
    keypair: TransportKeypair,
    is_gateway: bool,
    allows_native: bool,
    settings: super::quic::QuicSettings,
    quic_virtual_time: Option<VirtualTime>,
    native_ramp: Arc<RestartRamp>,
) -> super::quic::rebuild::EndpointFactory {
    use super::quic::QuicEndpoint;
    Box::new(move || {
        let built = match quic_virtual_time.clone() {
            Some(time) => GlobalRng::with_side_stream(side_stream_of(bind_addr), || {
                QuicEndpoint::rebuild(socket.clone(), bind_addr, time, &settings, &keypair)
            }),
            None => QuicEndpoint::rebuild(
                socket.clone(),
                bind_addr,
                RealTime::new(),
                &settings,
                &keypair,
            ),
        };
        let endpoint = match built {
            Ok(endpoint) => endpoint,
            Err(error) => {
                tracing::warn!(%error, %bind_addr, "Could not rebuild the QUIC endpoint");
                return None;
            }
        };
        admit_native_joins_if_on(
            Some(&endpoint),
            is_gateway,
            allows_native,
            bind_addr,
            quic_virtual_time.clone(),
            &native_ramp,
        );
        Some(endpoint)
    })
}

/// What runs on one QUIC endpoint besides quinn's own drivers, held by the
/// listener for as long as it reads the socket that feeds the endpoint. The
/// node replaces all of it when it rebuilds its endpoint (`quic::rebuild`).
pub(super) struct QuicStack {
    /// The endpoint, with its allow-set empty until an upgrade allows a peer
    /// (#5940). Read only by tests; held for its owner share.
    #[cfg_attr(not(test), allow(dead_code))]
    endpoint: super::quic::QuicEndpoint,
    /// The connection attempts the endpoint's accept loop hands on, when it
    /// runs (`UdpTransportConfig::task_registrar` was set) and the node has no
    /// upgrades to route them to (`upgrades`): nothing allows a peer then,
    /// so no attempt is handed on. Each queued attempt would keep quinn's
    /// endpoint alive until drained or dropped.
    _attempts: Option<mpsc::Receiver<super::quic::EndpointAttempt>>,
    /// The node's upgrades on this endpoint. Holds an endpoint share, and
    /// every connection holds these while it lives; the router and the
    /// listener's `upgrade_site` hold them weakly.
    upgrades: Option<Arc<super::quic::upgrade::driver::QuicUpgrades>>,
}

/// Where a task of a QUIC stack is handed when it starts.
type RegisterTask<'a> = &'a mut dyn FnMut(&'static str, tokio::task::JoinHandle<()>);

/// Start what runs on `endpoint`: its accept loop and, with a policy, the
/// upgrades and their attempt router, handing each task to `register` (the
/// node's monitor, or the rebuild loop). Without `register` (tools and tests)
/// no accept loop is started. `permits` are the node's path permits when an
/// earlier endpoint's upgrades had them, so the cap holds across a rebuild.
/// `arm_faults` sets the test-only faults of the first build.
#[allow(clippy::too_many_arguments)]
fn start_quic_stack(
    endpoint: super::quic::QuicEndpoint,
    mut register: Option<RegisterTask<'_>>,
    policy: Option<super::quic::upgrade::policy::QuicPolicyConfig>,
    permits: Option<super::quic::upgrade::policy::QuicPathPermits>,
    local_key: TransportPublicKey,
    socket_addr: SocketAddr,
    native_rate: super::quic::config::QuicRateLimit,
    join_handoff: Option<
        mpsc::Sender<super::peer_connection::native_connection::NativePeerConnection>,
    >,
    arm_faults: bool,
) -> QuicStack {
    // The endpoint's accept loop runs from the start. Its allow-set is empty
    // until an upgrade allows a peer. The upgrades' router consumes its queue.
    let attempts = register.as_mut().and_then(|register| {
        let (attempts, attempts_rx) = mpsc::channel(super::quic::config::MAX_INCOMING);
        let started = endpoint.spawn_accept_loop_with(&mut **register, attempts);
        #[cfg(any(test, feature = "testing"))]
        if started {
            super::in_memory_socket::record_quic_accept_loop(socket_addr);
        }
        started.then_some(attempts_rx)
    });
    let time_source = RealTime::new();
    let upgrades = build_quic_upgrades(
        Some(&endpoint),
        policy,
        register.is_some(),
        permits,
        local_key,
        socket_addr,
        &time_source,
        native_rate,
        arm_faults,
    );
    // Completed gateway joins go to the node's inbound connections
    // (`InboundConnectionHandler`); without a hand-off they are closed.
    if let (Some(upgrades), Some(to_node)) = (&upgrades, join_handoff) {
        upgrades.set_join_handoff(to_node);
    }
    // With upgrades the router takes the queue; without them the listener
    // holds it, so the accept loop still has a live consumer.
    let attempts = match (&upgrades, register, attempts) {
        (Some(upgrades), Some(register), Some(attempts)) => {
            upgrades.spawn_attempt_router_with(register, attempts);
            None
        }
        (_, _, attempts) => attempts,
    };
    QuicStack {
        endpoint,
        _attempts: attempts,
        upgrades,
    }
}

/// The listener's QUIC stack, shared with the rebuild loop (weakly).
type QuicStackSlot = Arc<parking_lot::Mutex<Option<QuicStack>>>;

/// What a node that rebuilds its endpoint (`quic::rebuild`) needs to start
/// a new stack on the new endpoint, as `new_listener` started the first.
struct StackInputs {
    policy: Option<super::quic::upgrade::policy::QuicPolicyConfig>,
    local_key: TransportPublicKey,
    socket_addr: SocketAddr,
    native_rate: super::quic::config::QuicRateLimit,
    /// Where completed gateway joins go (#5940, phase B).
    join_handoff:
        Option<mpsc::Sender<super::peer_connection::native_connection::NativePeerConnection>>,
}

/// Start the task that rebuilds the endpoint whenever it dies
/// (`quic::rebuild::run`), registered with the node's monitor, handing it
/// `first_tasks`, those serving the first endpoint. Each rebuild
/// builds an endpoint with `factory`, starts its stack, points `site` at
/// its upgrades and swaps it into `slot`, dropping the dead stack. The task
/// holds `slot` weakly and stops when `stop` resolves (the listener holds
/// its sender), then drops everything it holds and parks, as the accept
/// loop does, since the monitor reads any end as a failure. It ends only
/// when a task serving the endpoint ends while the endpoint stays up, which
/// the monitor then reports.
#[allow(clippy::too_many_arguments)]
fn spawn_endpoint_rebuild(
    registrar: &crate::node::background_task_monitor::LateRegistrar,
    mut factory: super::quic::rebuild::EndpointFactory,
    slot: std::sync::Weak<parking_lot::Mutex<Option<QuicStack>>>,
    site: super::quic::upgrade::driver::UpgradeSite,
    first: super::quic::QuicAvailabilityWatch,
    first_tasks: Vec<(&'static str, tokio::task::JoinHandle<()>)>,
    node: tokio::sync::watch::Sender<super::quic::QuicAvailability>,
    stop: oneshot::Receiver<()>,
    inputs: StackInputs,
) {
    use super::quic::rebuild::{self, RebuildEnd, Rebuilt};
    use super::quic::upgrade::driver::PathClock;
    let clock = get_socket_virtual_time(&inputs.socket_addr)
        .map_or_else(|| PathClock::Real(RealTime::new()), PathClock::Virtual);
    #[cfg(any(test, feature = "testing"))]
    let trace = super::in_memory_socket::quic_upgrade_trace_at(inputs.socket_addr);
    #[cfg(any(test, feature = "testing"))]
    let trace_clock = clock.clone();
    let rebuild = move || {
        // The listener is gone: the node is stopping, and `stop` ends the loop.
        let slot = slot.upgrade()?;
        let endpoint = factory()?;
        let availability = endpoint.availability();
        let permits = slot
            .lock()
            .as_ref()
            .and_then(|stack| stack.upgrades.as_ref())
            .map(|upgrades| upgrades.permits().clone());
        let mut tasks = Vec::new();
        let stack = start_quic_stack(
            endpoint,
            Some(
                &mut |name: &'static str, handle: tokio::task::JoinHandle<()>| {
                    tasks.push((name, handle))
                },
            ),
            inputs.policy,
            permits,
            inputs.local_key.clone(),
            inputs.socket_addr,
            inputs.native_rate.clone(),
            inputs.join_handoff.clone(),
            false,
        );
        site.replace(stack.upgrades.as_ref());
        let dead = slot.lock().replace(stack);
        // Dropped outside the lock: the dead endpoint, its upgrades and its
        // queued attempts.
        drop(dead);
        super::TRANSPORT_METRICS
            .record_quic_endpoint_rebuilt(availability.get() == super::quic::QuicAvailability::Up);
        #[cfg(any(test, feature = "testing"))]
        if let Some(trace) = &trace {
            let ms = trace_clock.now_nanos() / 1_000_000;
            trace.record(trace.addr(), 0, format!("rebuilt the endpoint at {ms} ms"));
        }
        Some(Rebuilt {
            availability,
            tasks,
        })
    };
    let handle = GlobalExecutor::spawn(async move {
        // A `let`, so the loop's future, and the socket its factory holds,
        // are dropped before the park below.
        let end = rebuild::run(
            clock,
            first,
            first_tasks,
            node,
            rebuild,
            rebuild::jitter_sample,
            stop,
        )
        .await;
        match end {
            RebuildEnd::Stopped => {
                tracing::debug!("QUIC endpoint rebuild stopped; parking");
                std::future::pending::<()>().await;
            }
            RebuildEnd::TaskEnded(task) => {
                tracing::error!(task, "A task serving the rebuilt QUIC endpoint ended");
            }
        }
    });
    registrar.register("quic_endpoint_rebuild", handle);
}

/// The node's QUIC upgrades, when it has what they need: an endpoint, a policy
/// and a registrar for the attempt router. `permits` are the node's path
/// permits from an earlier endpoint's upgrades, if any (`quic::rebuild`).
/// `arm_faults` sets the trace's endpoint fault (tests): only for the first
/// endpoint, since one rebuilt after it would be failed again at once.
#[allow(clippy::too_many_arguments)]
fn build_quic_upgrades(
    endpoint: Option<&super::quic::QuicEndpoint>,
    policy: Option<super::quic::upgrade::policy::QuicPolicyConfig>,
    has_registrar: bool,
    permits: Option<super::quic::upgrade::policy::QuicPathPermits>,
    local_key: TransportPublicKey,
    socket_addr: SocketAddr,
    time_source: &RealTime,
    native_rate: super::quic::config::QuicRateLimit,
    arm_faults: bool,
) -> Option<Arc<super::quic::upgrade::driver::QuicUpgrades>> {
    use super::quic::upgrade::driver::{PathClock, QuicUpgrades};
    #[cfg(not(any(test, feature = "testing")))]
    let _ = arm_faults;
    let (endpoint, policy) = (endpoint?, policy?);
    if !has_registrar {
        return None;
    }
    let policy =
        super::quic::upgrade::policy::QuicPolicy::from_config(policy, endpoint.availability());
    let policy = match permits {
        Some(permits) => policy.sharing_permits(permits),
        None => policy,
    };
    // The clock quinn runs on (`bind_udp_listener`).
    let path_clock = get_socket_virtual_time(&socket_addr)
        .map_or_else(|| PathClock::Real(time_source.clone()), PathClock::Virtual);
    let wall = path_clock.clone();
    super::TRANSPORT_METRICS
        .quic_data
        .set_share(policy.share_source(Box::new(move || wall.wall_now())));
    #[cfg(any(test, feature = "testing"))]
    let trace = super::in_memory_socket::quic_upgrade_trace_at(socket_addr);
    #[cfg(any(test, feature = "testing"))]
    if let Some(at) = trace
        .as_ref()
        .filter(|_| arm_faults)
        .and_then(|trace| trace.down_at())
    {
        let failing = endpoint.clone();
        let clock = path_clock.clone();
        let noted = trace.clone();
        // Bounded by `at`, and holds an endpoint share only until then.
        drop(GlobalExecutor::spawn(async move {
            clock.sleep(at).await;
            failing.fail_driver();
            // Recorded so a test can check the fault ran rather than infer it,
            // with the time on the clock the fault was set on: a record's `at`
            // is on the recording host's own clock.
            if let Some(trace) = noted {
                let ms = clock.now_nanos() / 1_000_000;
                trace.record(trace.addr(), 0, format!("failed the endpoint at {ms} ms"));
            }
        }));
    }
    Some(QuicUpgrades::new(
        endpoint.clone(),
        policy,
        local_key,
        path_clock,
        native_rate,
        #[cfg(any(test, feature = "testing"))]
        trace,
    ))
}

/// A `GlobalRng` side-stream id for `addr`: the same address gives the same
/// id in every run (FNV-1a over its text form).
fn side_stream_of(addr: SocketAddr) -> u64 {
    addr.to_string()
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        })
}

/// Open the UDP transport and return it as the node's [`TransportHandle`]
/// (`super::TransportHandle`). Binds the same way as
/// [`create_connection_handler`].
pub(crate) async fn open_udp_transport<S: Socket>(
    keypair: TransportKeypair,
    listen_host: IpAddr,
    listen_port: u16,
    is_gateway: bool,
    config: UdpTransportConfig,
) -> Result<super::TransportHandle, TransportError> {
    let task_registrar = config.task_registrar.clone();
    let (outbound, inbound, listen_task) =
        bind_udp_listener::<S>(keypair, listen_host, listen_port, is_gateway, config).await?;
    // The QUIC crash-loop breaker (#5940) arms only now, with the socket
    // bound and the endpoint built, so a failed start leaves no marker. In the
    // binary the signal handlers are ready before the transport opens, so
    // arming follows the endpoint immediately.
    super::quic::breaker::arm_if_quic_up(
        outbound.quic_availability().get() == super::quic::liveness::QuicAvailability::Up,
        task_registrar.as_ref(),
    );
    // A supervised gateway exits for its supervisor to restart it when that
    // restores QUIC (#5940): its endpoint died, or the crash-breaker
    // cooldown that kept QUIC off for this run ended. With no UDP to fall
    // back to (#6151) a supervised peer exits for an endpoint death too.
    // Every other node keeps running over UDP.
    let restart = gateway_quic_restart(
        super::quic::liveness::restarts_for_quic(is_gateway),
        super::quic::liveness::gateway_quic_restarts(is_gateway),
        super::quic::liveness::gateway_supervisor_unverified(),
        outbound.quic_availability(),
        super::quic::breaker::quic_restore_at(),
        std::time::SystemTime::now(),
    );
    Ok(udp_transport_handle(
        outbound,
        inbound,
        listen_task,
        restart,
    ))
}

/// Test builds only: when set, the QUIC endpoint is treated as not built, as
/// a failed bind leaves it, so a real-process test can drive the node's
/// reaction (`tests/graceful_shutdown_exit_code.rs`).
#[cfg(feature = "testing")]
const TEST_QUIC_BIND_FAILS_ENV: &str = "FREENET_TEST_QUIC_BIND_FAILS";

/// The variable [`fail_endpoint_from_env`] reads: seconds after the bind.
#[cfg(feature = "testing")]
const TEST_QUIC_ENDPOINT_DOWN_ENV: &str = "FREENET_TEST_QUIC_ENDPOINT_DOWN_AFTER_SECS";

/// Kill `endpoint` [`TEST_QUIC_ENDPOINT_DOWN_ENV`] seconds from now, if set.
#[cfg(feature = "testing")]
fn fail_endpoint_from_env(endpoint: &super::quic::QuicEndpoint) {
    let Some(secs) = std::env::var(TEST_QUIC_ENDPOINT_DOWN_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
    else {
        return;
    };
    tracing::warn!(secs, "Test build: the QUIC endpoint will be failed");
    let endpoint = endpoint.clone();
    drop(GlobalExecutor::spawn(async move {
        tokio::time::sleep(Duration::from_secs(secs)).await;
        endpoint.panic_adapter();
    }));
}

/// The least time a gateway runs before it restarts at the end of a
/// crash-breaker cooldown. Longer than the binary's startup update-check
/// jitter (up to 60 s, `bin/freenet.rs`), so that check has run before the
/// exit; the binary pins the ordering in a test. The exit code is 42 at any
/// uptime (`node::p2p_impl::listener_exit_code`).
#[doc(hidden)]
pub const QUIC_RESTORE_MIN_UPTIME: Duration = Duration::from_secs(90);

/// When a gateway exits to restore QUIC.
#[derive(Debug, Default)]
pub(crate) struct GatewayQuicRestartWatch {
    /// The endpoint whose death ends the run.
    pub endpoint: Option<super::quic::liveness::QuicAvailabilityWatch>,
    /// How long until the breaker cooldown that kept QUIC off ends.
    pub restore_after: Option<Duration>,
}

/// What the listener of this node watches to restore QUIC. `enabled` is the
/// binary's switch (`liveness::gateway_quic_restarts`), `unverified` whether
/// the binary runs under systemd without its own unit's marker
/// (`liveness::gateway_supervisor_unverified`), `restore_at` the end of a
/// cooldown that keeps QUIC off for this run (`breaker::quic_restore_at`).
/// `None` for a peer and for a gateway without the switch, which logs a WARN
/// when its supervisor is unverified and an ERROR when its QUIC stays off
/// until it restarts. The endpoint is watched when it is up, and when it is
/// already down at open (a death between the bind and here).
pub(in crate::transport) fn gateway_quic_restart(
    is_gateway: bool,
    enabled: bool,
    unverified: bool,
    availability: super::quic::liveness::QuicAvailabilityWatch,
    restore_at: Option<std::time::SystemTime>,
    now: std::time::SystemTime,
) -> Option<GatewayQuicRestartWatch> {
    use super::quic::liveness::QuicAvailability;
    if !is_gateway {
        return None;
    }
    if !enabled && unverified {
        tracing::warn!(
            "This node runs under systemd, but its unit does not set FREENET_SUPERVISED=1, \
             so it does not restart itself to restore QUIC: if its QUIC endpoint dies or a \
             crash-breaker cooldown keeps QUIC off, it keeps running until it is restarted, \
             over UDP while UDP exists and with no transport once it is gone. Set FREENET_SUPERVISED=1 in the unit if it restarts the node on exit \
             code 42 (units written by `freenet service install` do)"
        );
    }
    if !enabled {
        if let Some(at) = restore_at {
            tracing::error!(
                cooldown_end = %chrono::DateTime::<chrono::Utc>::from(at).to_rfc3339(),
                "QUIC is off on this gateway until it restarts: the crash-breaker cooldown \
                 ends at the time shown, but this gateway is not run with \
                 FREENET_SUPERVISED=1, so it does not restart itself. Restart it after that time \
                 to turn QUIC back on"
            );
        }
        return None;
    }
    let endpoint = matches!(
        availability.get(),
        QuicAvailability::Up | QuicAvailability::Down
    )
    .then_some(availability);
    let restore_after = restore_at.map(|at| {
        at.duration_since(now)
            .unwrap_or(Duration::ZERO)
            .max(QUIC_RESTORE_MIN_UPTIME)
    });
    (endpoint.is_some() || restore_after.is_some()).then_some(GatewayQuicRestartWatch {
        endpoint,
        restore_after,
    })
}

/// Assemble the handle from the UDP transport's parts: the outbound handler
/// is the connector and the inbound handler the acceptor. With `restart`, the
/// listener also ends when the gateway should restart to restore QUIC
/// ([`listener_liveness`]).
pub(crate) fn udp_transport_handle<S: Socket>(
    outbound: OutboundConnectionHandler<S>,
    inbound: InboundConnectionHandler<S>,
    listen_task: tokio::task::JoinHandle<TransportError>,
    restart: Option<GatewayQuicRestartWatch>,
) -> super::TransportHandle {
    if restart
        .as_ref()
        .is_some_and(|watch| watch.endpoint.is_some())
    {
        super::quic::liveness::exit_for_endpoint_death();
    }
    let egress_cap = outbound.egress_cap_handle();
    super::TransportHandle {
        quic_endpoint: outbound.quic_availability().get()
            != super::quic::liveness::QuicAvailability::Disabled,
        quic_availability: outbound.quic_availability(),
        egress_cap,
        connector: Arc::new(outbound),
        acceptor: Box::new(inbound),
        listener: Box::pin(listener_liveness(
            listen_task,
            restart,
            super::quic::breaker::note_endpoint_down_exit_once,
        )),
    }
}

/// The transport's listener liveness: the listen task's end, or, with
/// `restart`, the death of the watched QUIC endpoint
/// ([`super::ListenerExit::QuicEndpointDown`]) or the end of the breaker
/// cooldown ([`super::ListenerExit::QuicCooldownEnded`]), whichever comes
/// first. A death ends it only once `record` noted it in the crash-loop
/// breaker's marker (`breaker::note_endpoint_down_exit`), so the next start
/// can count it; a death that cannot be noted leaves the node running.
pub(in crate::transport) async fn listener_liveness(
    mut listen_task: tokio::task::JoinHandle<TransportError>,
    restart: Option<GatewayQuicRestartWatch>,
    record: fn(std::time::SystemTime) -> bool,
) -> super::ListenerExit {
    let Some(GatewayQuicRestartWatch {
        endpoint,
        restore_after,
    }) = restart
    else {
        return super::ListenerExit::from_join(listen_task.await);
    };
    // Resolves when the endpoint died and the exit is recorded in the
    // crash-breaker marker. Unrecorded (the breaker overridden, or no marker
    // to write), the next start could not count the exit, and a death that
    // repeats at every start would restart the node without bound, so the
    // node keeps running over UDP instead. `record` logs which case it is.
    let died = async move {
        match endpoint {
            Some(availability) => availability.died().await,
            None => std::future::pending().await,
        }
        if record(std::time::SystemTime::now()) {
            return;
        }
        std::future::pending::<()>().await
    };
    let cooled = async move {
        match restore_after {
            // Only the binary enables this, so the clock is real here.
            Some(after) => tokio::time::sleep(after).await,
            None => std::future::pending().await,
        }
    };
    crate::deterministic_select! {
        ended = &mut listen_task => super::ListenerExit::from_join(ended),
        () = died => super::ListenerExit::QuicEndpointDown,
        () = cooled => super::ListenerExit::QuicCooldownEnded,
    }
}

/// Bind a socket with retry logic for transient "Address in use" errors.
///
/// In test environments with parallel tests, there can be a brief window between
/// releasing a reserved port and rebinding where another process grabs it.
/// This retry logic handles such transient conflicts gracefully.
async fn bind_socket_with_retry<S: Socket>(
    addr: SocketAddr,
    max_retries: usize,
) -> Result<S, TransportError> {
    let mut last_err = None;

    for attempt in 0..max_retries {
        match S::bind(addr).await {
            Ok(socket) => return Ok(socket),
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && attempt + 1 < max_retries => {
                let delay = SOCKET_BIND_BACKOFF.delay(attempt as u32);
                tracing::debug!(
                    bind_addr = %addr,
                    attempt = attempt + 1,
                    max_retries,
                    delay_ms = delay.as_millis(),
                    "Socket bind failed with AddrInUse, retrying after delay"
                );
                last_err = Some(e);
                tokio::time::sleep(delay).await;
            }
            Err(e) => return Err(e.into()),
        }
    }

    Err(last_err.map(TransportError::from).unwrap_or_else(|| {
        TransportError::from(std::io::Error::from(std::io::ErrorKind::AddrInUse))
    }))
}

/// Receives  new inbound connections from the network.
pub struct InboundConnectionHandler<S = UdpSocket, TS: TimeSource = RealTime> {
    new_connection_notifier: mpsc::Receiver<PeerConnection<S, TS>>,
    /// Gateway joins completed over QUIC (#5940, phase B), handed over by
    /// every QUIC stack this listener runs (the first and each rebuilt one).
    /// `Some` whenever the node has a QUIC endpoint; `None` without one, or
    /// once every sender is gone.
    native_joins:
        Option<mpsc::Receiver<super::peer_connection::native_connection::NativePeerConnection>>,
    /// Which channel [`super::InboundAcceptor::next_connection`] checks first:
    /// the one that did not deliver the last connection ([`next_of_two`]).
    native_first: bool,
}

/// Completed QUIC gateway joins waiting for the node to take them; the
/// upgrades close one that finds the queue full (`handoff_full`).
const NATIVE_JOIN_HANDOFF: usize = 64;

/// Completed inbound UDP gateway handshakes waiting for the node to take them;
/// the listener drops one that finds the queue full without stalling.
const INBOUND_CONNECTION_HANDOFF: usize = 64;

impl<S: Send + Sync, TS: TimeSource> InboundConnectionHandler<S, TS> {
    pub async fn next_connection(&mut self) -> Option<PeerConnection<S, TS>> {
        self.new_connection_notifier.recv().await
    }
}

impl<S: Socket> super::InboundAcceptor for InboundConnectionHandler<S> {
    fn next_connection(&mut self) -> super::NextConnection<'_> {
        // `mpsc::Receiver::recv` is cancel-safe, so the boxed future is too:
        // a connection is taken from a channel only by the branch that
        // returns it.
        Box::pin(async move {
            match next_of_two(
                &mut self.new_connection_notifier,
                &mut self.native_joins,
                &mut self.native_first,
            )
            .await?
            {
                Delivered::Udp(conn) => Some(Box::new(conn) as Box<dyn super::PeerConnectionApi>),
                Delivered::Native(conn) => {
                    Some(Box::new(conn) as Box<dyn super::PeerConnectionApi>)
                }
            }
        })
    }
}

/// Which of [`next_of_two`]'s channels delivered.
#[derive(Debug, PartialEq, Eq)]
enum Delivered<U, N> {
    Udp(U),
    Native(N),
}

/// The next connection from the UDP listener or the native join hand-off,
/// `None` once the UDP listener is gone. A closed `native` is set to `None`
/// and the wait goes on with UDP alone.
///
/// Biased, with the preference in `native_first`: an unbiased select takes
/// its first arm from tokio's runtime RNG, which a simulation does not seed,
/// so one seed took different paths. The preference changes only when a
/// connection is delivered, to the channel that did NOT deliver, so a steady
/// stream on one channel cannot keep the other waiting, and a call dropped
/// before it delivers (its caller's select chose another arm) changes
/// nothing. Cancellation: both receivers are cancel-safe, and a connection is
/// taken from a channel only by the arm that returns it.
async fn next_of_two<U, N>(
    udp: &mut mpsc::Receiver<U>,
    native: &mut Option<mpsc::Receiver<N>>,
    native_first: &mut bool,
) -> Option<Delivered<U, N>> {
    enum Got<U, N> {
        Udp(Option<U>),
        Native(Option<N>),
    }
    loop {
        let got = {
            let udp = udp.recv();
            let native = async {
                match native.as_mut() {
                    Some(native) => native.recv().await,
                    None => std::future::pending().await,
                }
            };
            if *native_first {
                tokio::select! {
                    biased;
                    joined = native => Got::Native(joined),
                    conn = udp => Got::Udp(conn),
                }
            } else {
                tokio::select! {
                    biased;
                    conn = udp => Got::Udp(conn),
                    joined = native => Got::Native(joined),
                }
            }
        };
        match got {
            Got::Udp(Some(conn)) => {
                *native_first = true;
                return Some(Delivered::Udp(conn));
            }
            Got::Udp(None) => return None,
            Got::Native(Some(conn)) => {
                *native_first = false;
                return Some(Delivered::Native(conn));
            }
            // The upgrades are gone: only the UDP listener is left.
            Got::Native(None) => *native = None,
        }
    }
}

/// Maximum time `OutboundConnectionHandler` waits for room in the UDP
/// listener's bounded `send_queue` (`mpsc::channel(100)`) before failing a
/// connect attempt (#5947). Long enough to ride out a brief connect burst when
/// the listener is healthy, short enough that neither the handshake driver nor
/// direct callers can hang forever if the listener stalls. Must stay well below
/// `OUTBOUND_CONNECT_TIMEOUT` (10 s) and the worst-case gateway fallback
/// remainder (7 s) so transient backpressure still leaves room for the 3 s
/// `NAT_TRAVERSAL_DEADLINE`.
pub(crate) const CONNECT_ENQUEUE_TIMEOUT: Duration = Duration::from_secs(2);

/// Requests a new outbound connection to a remote peer.
pub struct OutboundConnectionHandler<S = UdpSocket, TS: TimeSource = RealTime> {
    send_queue: mpsc::Sender<(SocketAddr, ConnectionEvent<S, TS>)>,
    /// Clock used to bound waiting on `send_queue` (`CONNECT_ENQUEUE_TIMEOUT`),
    /// so `VirtualTime` tests and benchmarks stay deterministic.
    time_source: TS,
    /// Whether this transport's QUIC endpoint is alive; `Disabled` when it
    /// has none (`transport-quic` off).
    quic_availability: super::quic::QuicAvailabilityWatch,
    /// How a new connection joins the node's QUIC upgrades.
    upgrade_site: super::quic::upgrade::driver::UpgradeSite,
    /// Shared live-reconfigurable egress cap handle from the bound socket.
    egress_cap: Option<Arc<super::egress_cap::EgressCap>>,
    /// The listener's QUIC endpoint, so tests can fail its driver.
    #[cfg(test)]
    quic_endpoint: Option<super::quic::QuicEndpoint>,
    /// The listener's QUIC stack, so tests can reach a rebuilt endpoint.
    #[cfg(test)]
    quic_stack: std::sync::Weak<parking_lot::Mutex<Option<QuicStack>>>,
}

impl<S, TS: TimeSource> Clone for OutboundConnectionHandler<S, TS> {
    fn clone(&self) -> Self {
        Self {
            send_queue: self.send_queue.clone(),
            time_source: self.time_source.clone(),
            quic_availability: self.quic_availability.clone(),
            upgrade_site: self.upgrade_site.clone(),
            egress_cap: self.egress_cap.clone(),
            #[cfg(test)]
            quic_endpoint: self.quic_endpoint.clone(),
            #[cfg(test)]
            quic_stack: self.quic_stack.clone(),
        }
    }
}

impl<S, TS: TimeSource> OutboundConnectionHandler<S, TS> {
    /// Reserve a slot in the listener's bounded `send_queue` within
    /// [`CONNECT_ENQUEUE_TIMEOUT`] and enqueue `ConnectionStart`.
    ///
    /// Fast-paths with `try_reserve()` so uncontended connects allocate no
    /// timer. When the queue is full, waits on `self.time_source` (keeping
    /// `VirtualTime` deterministic) and returns
    /// [`TransportError::ConnectQueueFull`] on expiry so callers can release
    /// pending-connect bookkeeping without penalizing the remote peer.
    ///
    /// Reserving first keeps both failure and external cancellation (e.g. the
    /// handshake driver's outer timeout) clean: `mpsc::Sender::reserve` is
    /// cancel-safe, and an attempt that never gets a slot queues nothing.
    async fn enqueue_connection_start(
        &self,
        remote_public_key: TransportPublicKey,
        remote_addr: SocketAddr,
        origin: NatAttemptOrigin,
    ) -> Result<oneshot::Receiver<Result<RemoteConnection<S, TS>, TransportError>>, TransportError>
    {
        let permit = match self.send_queue.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(TransportError::ChannelClosed);
            }
            Err(mpsc::error::TrySendError::Full(())) => {
                let mut deadline = self.time_source.sleep_cancelable(CONNECT_ENQUEUE_TIMEOUT);
                // `biased;` arm order: poll `reserve()` before `deadline` so a
                // slot that opens on the same tick as expiry wins over
                // `ConnectQueueFull`. Nothing can starve because this select
                // runs once per call (not in a loop), and both arms
                // (`mpsc::Sender::reserve` and `sleep_cancelable`) are
                // cancellation-safe.
                tokio::select! {
                    biased;
                    reserved = self.send_queue.reserve() => match reserved {
                        Ok(permit) => permit,
                        Err(_) => return Err(TransportError::ChannelClosed),
                    },
                    () = &mut deadline => {
                        tracing::warn!(
                            peer_addr = %remote_addr,
                            timeout_secs = CONNECT_ENQUEUE_TIMEOUT.as_secs(),
                            "Outbound connection send queue full; failing connect attempt"
                        );
                        return Err(TransportError::ConnectQueueFull(remote_addr));
                    }
                }
            }
        };
        let (open_connection, recv_connection) = oneshot::channel();
        permit.send((
            remote_addr,
            ConnectionEvent::ConnectionStart {
                remote_public_key,
                open_connection,
                origin,
            },
        ));
        Ok(recv_connection)
    }

    /// Whether this transport can use QUIC: `Disabled` with
    /// `transport-quic` off (no endpoint is built), else whether its
    /// endpoint is alive. e5 reads it before upgrading a connection.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn quic_availability(&self) -> super::quic::QuicAvailabilityWatch {
        self.quic_availability.clone()
    }

    /// Shared live-reconfigurable egress cap attached to this transport's socket.
    pub(crate) fn egress_cap_handle(&self) -> Option<Arc<super::egress_cap::EgressCap>> {
        self.egress_cap.clone()
    }

    /// The listener's QUIC endpoint, if it has one (tests).
    #[cfg(test)]
    pub(crate) fn quic_endpoint(&self) -> Option<&super::quic::QuicEndpoint> {
        self.quic_endpoint.as_ref()
    }

    /// The path permits of the listener's current upgrades, when it has
    /// some (tests).
    #[cfg(test)]
    pub(crate) fn current_quic_permits(
        &self,
    ) -> Option<super::quic::upgrade::policy::QuicPathPermits> {
        let stack = self.quic_stack.upgrade()?;
        let stack = stack.lock();
        let upgrades = stack.as_ref()?.upgrades.as_ref()?;
        Some(upgrades.permits().clone())
    }

    /// The listener's current QUIC endpoint: the one it rebuilt last, or the
    /// first (tests). `None` once the listener is gone.
    #[cfg(test)]
    pub(crate) fn current_quic_endpoint(&self) -> Option<super::quic::QuicEndpoint> {
        let stack = self.quic_stack.upgrade()?;
        let stack = stack.lock();
        stack.as_ref().map(|stack| stack.endpoint.clone())
    }
}

/// Return type for `config_listener`: the outbound handler, inbound connection handler,
/// and the JoinHandle for the UDP listen task (must be monitored for unexpected exits).
type ListenerSetup<S> = (
    OutboundConnectionHandler<S>,
    InboundConnectionHandler<S>,
    tokio::task::JoinHandle<TransportError>,
);

#[allow(private_bounds)]
impl<S: Socket> OutboundConnectionHandler<S> {
    fn config_listener(
        socket: Arc<S>,
        keypair: TransportKeypair,
        is_gateway: bool,
        socket_addr: SocketAddr,
        config: UdpTransportConfig,
        quic_endpoint: Option<super::quic::QuicEndpoint>,
        rebuild_endpoint: Option<super::quic::rebuild::EndpointFactory>,
    ) -> Result<ListenerSetup<S>, TransportError> {
        let (mut transport, connection_handler, inbound) = Self::new_listener(
            socket,
            keypair,
            is_gateway,
            socket_addr,
            config,
            quic_endpoint,
            rebuild_endpoint,
        );
        // Packets are now sent directly to socket from each connection,
        // bypassing the centralized rate limiter that was causing serialization bottlenecks.
        // Per-connection rate limiting is handled by TokenBucket and LEDBAT in RemoteConnection.
        transport.accepted_keys = AcceptedKeys::for_new_listener();
        let listen_handle = GlobalExecutor::spawn(transport.listen());

        Ok((connection_handler, inbound, listen_handle))
    }

    /// Build the listener (not yet running) and the handles onto it.
    #[allow(clippy::type_complexity)]
    fn new_listener(
        socket: Arc<S>,
        keypair: TransportKeypair,
        is_gateway: bool,
        socket_addr: SocketAddr,
        config: UdpTransportConfig,
        quic_endpoint: Option<super::quic::QuicEndpoint>,
        rebuild_endpoint: Option<super::quic::rebuild::EndpointFactory>,
    ) -> (
        UdpPacketsListener<S>,
        OutboundConnectionHandler<S>,
        InboundConnectionHandler<S>,
    ) {
        let UdpTransportConfig {
            bandwidth_limit,
            global_bandwidth,
            ledbat_min_ssthresh,
            congestion_config,
            ack_version_floor_override,
            legacy_responder_override,
            // Used by `bind_udp_listener`, which built `quic_endpoint` from it.
            quic: _,
            // Likewise: it went into the endpoint's settings.
            link_quality: _,
            quic_policy,
            advertised_version_override,
            task_registrar,
        } = config;
        let (conn_handler_sender, conn_handler_receiver) = mpsc::channel(100);
        let (new_connection_sender, new_connection_notifier) =
            mpsc::channel(INBOUND_CONNECTION_HANDOFF);
        let endpoint_availability = quic_endpoint.as_ref().map_or_else(
            super::quic::QuicAvailabilityWatch::disabled,
            super::quic::QuicEndpoint::availability,
        );
        #[cfg(test)]
        let test_quic_endpoint = quic_endpoint.clone();
        let local_key = keypair.public().clone();
        let native_rate =
            super::quic::config::QuicRateLimit::new(bandwidth_limit, global_bandwidth.clone());
        // A node that does not exit for its supervisor when its endpoint dies
        // rebuilds it in process, when that is on (`quic::rebuild`; dark).
        // Its connector and the node then read the node's own view of the
        // endpoint, which goes `Up` again after a rebuild; every other node
        // reads the endpoint's own availability, as before.
        let rebuild = rebuild_endpoint
            .zip(task_registrar.as_ref())
            .filter(|_| endpoint_availability.get() != super::quic::QuicAvailability::Disabled)
            .filter(|_| {
                super::quic::rebuild::enabled_at(
                    super::quic::liveness::gateway_quic_restarts(is_gateway),
                    socket_addr,
                )
            });
        // The endpoint's accept loop and router are registered with the
        // node's monitor (`start_quic_stack`), or, on a node that rebuilds
        // its endpoint, handed to the rebuild loop, which owns them as it
        // owns a rebuilt endpoint's: one that ends as the endpoint dies (a
        // quinn driver panic poisons quinn's lock for every task that still
        // reaches it, #6184) is that death, which the loop repairs, not a
        // failure that ends the node.
        let mut first_tasks = Vec::new();
        let mut keep_for_rebuild = |name: &'static str, handle: tokio::task::JoinHandle<()>| {
            first_tasks.push((name, handle))
        };
        // Gateway joins completed over QUIC reach the node beside the UDP
        // listener's new connections (#5940, phase B). Every stack on this
        // listener, the first and each rebuilt one, hands its joins here.
        let (join_handoff, native_joins) = if quic_endpoint.is_some() {
            let (to_node, native_joins) = mpsc::channel(NATIVE_JOIN_HANDOFF);
            // A simulation can stand in for a release without the hand-off,
            // which closes every completed join after its Hello.
            #[cfg(any(test, feature = "testing"))]
            let to_node = (!super::in_memory_socket::gateway_closes_native_joins(socket_addr))
                .then_some(to_node);
            #[cfg(not(any(test, feature = "testing")))]
            let to_node = Some(to_node);
            (to_node, Some(native_joins))
        } else {
            (None, None)
        };
        let mut register_with_monitor = task_registrar.clone().map(|registrar| {
            move |name: &'static str, handle: tokio::task::JoinHandle<()>| {
                registrar.register(name, handle)
            }
        });
        let register: Option<RegisterTask<'_>> = if rebuild.is_some() {
            Some(&mut keep_for_rebuild)
        } else {
            register_with_monitor
                .as_mut()
                .map(|register| register as RegisterTask<'_>)
        };
        let quic_stack = quic_endpoint.map(|endpoint| {
            start_quic_stack(
                endpoint,
                register,
                quic_policy,
                None,
                local_key.clone(),
                socket_addr,
                native_rate.clone(),
                join_handoff.clone(),
                true,
            )
        });
        let upgrade_site = super::quic::upgrade::driver::UpgradeSite::new(
            quic_stack
                .as_ref()
                .and_then(|stack| stack.upgrades.as_ref()),
            socket_addr,
        );
        let quic_stack: QuicStackSlot = Arc::new(parking_lot::Mutex::new(quic_stack));
        let (quic_availability, quic_rebuild_stop) = match rebuild {
            Some((factory, registrar)) => {
                let (node, availability) =
                    super::quic::QuicAvailabilityWatch::settable(endpoint_availability.get());
                let (stop, stopped) = oneshot::channel();
                spawn_endpoint_rebuild(
                    registrar,
                    factory,
                    Arc::downgrade(&quic_stack),
                    upgrade_site.clone(),
                    endpoint_availability,
                    first_tasks,
                    node,
                    stopped,
                    StackInputs {
                        policy: quic_policy,
                        local_key: local_key.clone(),
                        socket_addr,
                        native_rate,
                        join_handoff,
                    },
                );
                (availability, Some(stop))
            }
            None => (endpoint_availability, None),
        };
        let time_source = RealTime::new();
        let egress_cap = socket.egress_cap_handle();
        let transport = UdpPacketsListener {
            accepted_keys: AcceptedKeys::default(),
            is_gateway,
            socket_listener: socket,
            this_peer_keypair: keypair,
            connections: ConnectionStateManager::new(time_source.clone()).for_gateway(is_gateway),
            connection_handler: conn_handler_receiver,
            new_connection_notifier: new_connection_sender,
            this_addr: socket_addr,
            dropped_packets: HashMap::new(),
            last_drop_warning_nanos: time_source.now_nanos(),
            bandwidth_limit,
            global_bandwidth,
            ledbat_min_ssthresh,
            recent_traversal_failures: RecentTraversalFailures::default(),
            // In simulation the admission ramp must advance with the network's
            // VirtualTime, not only the RealTime source this handler is built with
            // (see `GatewayConnectionRateLimiter::effective_elapsed_nanos`).
            // `get_socket_virtual_time` returns `Some` only when a SimNetwork has
            // registered a VirtualTime for this address, and `None` in production
            // (where the ramp stays on real wall-clock exactly as before).
            gw_rate_limiter: GatewayConnectionRateLimiter::new(
                time_source.clone(),
                get_socket_virtual_time(&socket_addr),
            ),
            legacy_responder: legacy_responder::build(
                time_source.clone(),
                legacy_responder_override,
            ),
            // The decrypt bucket and the demotion windows run on this
            // handler's `time_source` alone (real time in production and in a
            // SimNetwork node), unlike the ramp above, which also follows the
            // network's VirtualTime. In a simulation whose VirtualTime runs
            // ahead of real time, they refill and expire slower per simulated
            // second, so they can only admit fewer intros than production
            // would, never more.
            gw_decrypt_bucket: legacy_responder::DecryptBucket::new(
                time_source.clone(),
                GW_INTRO_DECRYPTS_PER_SEC,
                GW_INTRO_DECRYPT_BURST,
            ),
            time_source,
            congestion_config: Some(congestion_config.unwrap_or_default()),
            ack_version_floor_override,
            advertised_version: advertised_version_override
                .map_or(PROTOC_VERSION, version_cmp::encode_version),
            #[cfg(test)]
            quic_stack_for_test: Arc::downgrade(&quic_stack),
            _quic_rebuild_stop: quic_rebuild_stop,
            _quic_stack: quic_stack,
            upgrade_site: upgrade_site.clone(),
        };
        let connection_handler = OutboundConnectionHandler {
            send_queue: conn_handler_sender,
            time_source: transport.time_source.clone(),
            quic_availability,
            upgrade_site,
            egress_cap,
            #[cfg(test)]
            quic_endpoint: test_quic_endpoint,
            #[cfg(test)]
            quic_stack: transport.quic_stack_for_test.clone(),
        };
        (
            transport,
            connection_handler,
            InboundConnectionHandler {
                new_connection_notifier,
                native_joins,
                native_first: false,
            },
        )
    }

    #[cfg(any(test, feature = "bench"))]
    pub(crate) fn new_test(
        socket_addr: SocketAddr,
        socket: Arc<S>,
        keypair: TransportKeypair,
        is_gateway: bool,
    ) -> Result<(Self, mpsc::Receiver<PeerConnection<S>>), TransportError> {
        Self::new_test_with_options(socket_addr, socket, keypair, is_gateway, None, None)
    }

    /// [`Self::new_test`] with every knob a mock peer can set, so no two of them
    /// are mutually exclusive.
    ///
    /// `ack_version_floor_override` is the #5161 gate: `Some(floor)` lets a test
    /// exercise `AckConnectionV2` before the crate version reaches
    /// `GATEWAY_ACK_VERSION_MIN_VERSION`, `None` is production behaviour.
    ///
    /// It takes `bandwidth_limit` too rather than hardcoding `None`. An earlier
    /// shape had the caller branch between this and a bandwidth-only
    /// constructor, which meant passing a floor override silently discarded any
    /// bandwidth limit — a trap that would have surfaced as a throughput test
    /// which mysteriously failed to throttle. That second constructor is gone;
    /// this is the one knob-bearing test constructor.
    #[cfg(any(test, feature = "bench"))]
    pub(crate) fn new_test_with_options(
        socket_addr: SocketAddr,
        socket: Arc<S>,
        keypair: TransportKeypair,
        is_gateway: bool,
        bandwidth_limit: Option<usize>,
        ack_version_floor_override: Option<(u8, u8, u16)>,
    ) -> Result<(Self, mpsc::Receiver<PeerConnection<S>>), TransportError> {
        let (handler, inbound, _listen_handle) = Self::config_listener(
            socket,
            keypair,
            is_gateway,
            socket_addr,
            UdpTransportConfig {
                bandwidth_limit,
                ack_version_floor_override,
                ..UdpTransportConfig::default()
            },
            None,
            None,
        )?;
        // No QUIC endpoint here (`None` above), so no native joins.
        Ok((handler, inbound.new_connection_notifier))
    }

    /// Test-only: builds a real `OutboundConnectionHandler` whose 1-slot
    /// `send_queue` is already full and whose receiver is kept alive in the
    /// returned guard (so outbound connects hit `CONNECT_ENQUEUE_TIMEOUT`
    /// rather than `ChannelClosed`).
    #[cfg(test)]
    pub(crate) fn with_full_queue_for_test() -> (Self, Box<dyn Send>) {
        let (send_queue, queue) = mpsc::channel(1);
        let (open_connection, _recv) = oneshot::channel();
        send_queue
            .try_send((
                "192.0.2.1:31337".parse().unwrap(),
                ConnectionEvent::ConnectionStart {
                    remote_public_key: TransportKeypair::new().public().clone(),
                    open_connection,
                    origin: NatAttemptOrigin::RingPeerNoTransport,
                },
            ))
            .expect("1-slot queue accepts the sentinel item");
        let handler = OutboundConnectionHandler {
            send_queue,
            time_source: RealTime::new(),
            quic_availability: super::quic::QuicAvailabilityWatch::disabled(),
            upgrade_site: Default::default(),
            egress_cap: None,
            quic_endpoint: None,
            quic_stack: std::sync::Weak::new(),
        };
        (handler, Box::new(queue))
    }

    /// Connect with no node-level origin (tests, benchmarks); the attempt
    /// is tagged [`NatAttemptOrigin::RingPeerNoTransport`]. The node connects through
    /// [`super::OutboundConnector::connect`], which carries the real origin.
    pub async fn connect(
        &mut self,
        remote_public_key: TransportPublicKey,
        remote_addr: SocketAddr,
    ) -> Pin<Box<dyn Future<Output = Result<PeerConnection<S>, TransportError>> + Send>> {
        self.connect_with_origin(
            remote_public_key,
            remote_addr,
            NatAttemptOrigin::RingPeerNoTransport,
        )
        .await
    }

    /// `OutboundConnector::connect` calls this on a clone, so it must only
    /// touch `Arc`-shared state.
    pub(crate) async fn connect_with_origin(
        &mut self,
        remote_public_key: TransportPublicKey,
        remote_addr: SocketAddr,
        origin: NatAttemptOrigin,
    ) -> Pin<Box<dyn Future<Output = Result<PeerConnection<S>, TransportError>> + Send>> {
        let upgrade_site = self.upgrade_site.clone();
        let dialled_key = remote_public_key.clone();
        let recv_connection = match self
            .enqueue_connection_start(remote_public_key, remote_addr, origin)
            .await
        {
            Ok(recv) => recv,
            Err(err) => return async move { Err(err) }.boxed(),
        };
        recv_connection
            .map(move |res| match res {
                Ok(Ok(remote_conn)) => Ok(PeerConnection::new(remote_conn)
                    .with_upgrade_site(&upgrade_site)
                    .with_dialled_key(dialled_key)),
                Ok(Err(e)) => Err(e),
                Err(_) => Err(TransportError::ConnectionEstablishmentFailure {
                    cause: "Failed to establish connection".into(),
                }),
            })
            .boxed()
    }
}

impl<S: Socket> super::OutboundConnector for OutboundConnectionHandler<S> {
    // Yielding a future from an async block is the point: the first stage
    // queues the attempt and the second awaits the handshake (see the trait).
    #[allow(clippy::async_yields_async)]
    fn connect(
        &self,
        remote_public_key: TransportPublicKey,
        remote_addr: SocketAddr,
        origin: NatAttemptOrigin,
    ) -> Pin<Box<dyn Future<Output = super::PendingConnection> + Send + '_>> {
        // The inherent `connect` takes `&mut self` but mutates nothing; a
        // clone shares the send queue.
        let mut handler = self.clone();
        Box::pin(async move {
            let pending = OutboundConnectionHandler::<S>::connect_with_origin(
                &mut handler,
                remote_public_key,
                remote_addr,
                origin,
            )
            .await;
            let pending: super::PendingConnection = Box::pin(pending.map(|result| {
                result.map(|conn| Box::new(conn) as Box<dyn super::PeerConnectionApi>)
            }));
            pending
        })
    }

    fn connect_native(&self, dial: super::NativeDial) -> super::boundary::NativeConnectFuture<'_> {
        let upgrades = self.upgrade_site.upgrades();
        Box::pin(async move {
            let Some(upgrades) = upgrades else {
                // A gateway join is counted by its caller, not here.
                if !dial.join {
                    super::TRANSPORT_METRICS.record_connect_native_setup(
                        super::NativeSetupOutcome::Unavailable,
                        dial.addr,
                    );
                }
                return Err(super::NativeSetupOutcome::Unavailable);
            };
            upgrades
                .setup_native(dial)
                .await
                .map(|conn| Box::new(conn) as Box<dyn super::PeerConnectionApi>)
        })
    }
}

// VirtualTime-specific impl block for instant benchmark simulation (test/bench only)
//
// This impl block provides methods for creating and using OutboundConnectionHandler with VirtualTime.
// By being specific to VirtualTime (not generic over TimeSource), it avoids conflicting with
// the OutboundConnectionHandler<S> impl which uses RealTime by default.
#[cfg(any(test, feature = "bench"))]
#[allow(private_bounds)]
impl<S: Socket> OutboundConnectionHandler<S, crate::simulation::VirtualTime> {
    /// Build the VirtualTime listener (not yet running) and its handles.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn new_listener_with_virtual_time(
        socket: Arc<S>,
        keypair: TransportKeypair,
        is_gateway: bool,
        socket_addr: SocketAddr,
        bandwidth_limit: Option<usize>,
        global_bandwidth: Option<Arc<GlobalBandwidthManager>>,
        ledbat_min_ssthresh: Option<usize>,
        time_source: crate::simulation::VirtualTime,
        congestion_config: Option<CongestionControlConfig>,
    ) -> (
        UdpPacketsListener<S, crate::simulation::VirtualTime>,
        Self,
        mpsc::Receiver<PeerConnection<S, crate::simulation::VirtualTime>>,
    ) {
        let (conn_handler_sender, conn_handler_receiver) = mpsc::channel(100);
        let (new_connection_sender, new_connection_notifier) =
            mpsc::channel(INBOUND_CONNECTION_HANDOFF);

        let transport = UdpPacketsListener {
            accepted_keys: AcceptedKeys::default(),
            is_gateway,
            socket_listener: socket,
            this_peer_keypair: keypair,
            connections: ConnectionStateManager::new(time_source.clone()).for_gateway(is_gateway),
            connection_handler: conn_handler_receiver,
            new_connection_notifier: new_connection_sender,
            this_addr: socket_addr,
            dropped_packets: HashMap::new(),
            last_drop_warning_nanos: time_source.now_nanos(),
            bandwidth_limit,
            global_bandwidth,
            ledbat_min_ssthresh,
            recent_traversal_failures: RecentTraversalFailures::default(),
            // This listener's `time_source` is already VirtualTime, so the admission
            // clock needs no override.
            gw_rate_limiter: GatewayConnectionRateLimiter::new(time_source.clone(), None),
            legacy_responder: legacy_responder::build(time_source.clone(), None),
            gw_decrypt_bucket: legacy_responder::DecryptBucket::new(
                time_source.clone(),
                GW_INTRO_DECRYPTS_PER_SEC,
                GW_INTRO_DECRYPT_BURST,
            ),
            #[cfg(test)]
            quic_stack_for_test: std::sync::Weak::new(),
            _quic_rebuild_stop: None,
            _quic_stack: Default::default(),
            upgrade_site: Default::default(),
            time_source,
            congestion_config,
            // Benchmarks measure throughput, not handshake encoding; the real
            // floor applies here exactly as in production.
            ack_version_floor_override: None,
            advertised_version: PROTOC_VERSION,
        };
        let connection_handler = OutboundConnectionHandler {
            send_queue: conn_handler_sender,
            time_source: transport.time_source.clone(),
            quic_availability: super::quic::QuicAvailabilityWatch::disabled(),
            upgrade_site: Default::default(),
            egress_cap: None,
            #[cfg(test)]
            quic_endpoint: None,
            #[cfg(test)]
            quic_stack: std::sync::Weak::new(),
        };
        (transport, connection_handler, new_connection_notifier)
    }

    /// Configure listener with VirtualTime for instant benchmark execution.
    ///
    /// The time_source is passed through to UdpPacketsListener, RemoteConnection,
    /// and PeerConnection so all timing operations use the same source.
    #[allow(clippy::too_many_arguments)]
    fn config_listener_with_virtual_time(
        socket: Arc<S>,
        keypair: TransportKeypair,
        is_gateway: bool,
        socket_addr: SocketAddr,
        bandwidth_limit: Option<usize>,
        global_bandwidth: Option<Arc<GlobalBandwidthManager>>,
        ledbat_min_ssthresh: Option<usize>,
        time_source: crate::simulation::VirtualTime,
        congestion_config: Option<CongestionControlConfig>,
    ) -> Result<
        (
            Self,
            mpsc::Receiver<PeerConnection<S, crate::simulation::VirtualTime>>,
        ),
        TransportError,
    > {
        let (mut transport, connection_handler, new_connection_notifier) =
            Self::new_listener_with_virtual_time(
                socket,
                keypair,
                is_gateway,
                socket_addr,
                bandwidth_limit,
                global_bandwidth,
                ledbat_min_ssthresh,
                time_source,
                congestion_config,
            );

        // Packets are now sent directly to socket from each connection,
        // bypassing the centralized rate limiter that was causing serialization bottlenecks.
        // Per-connection rate limiting is handled by TokenBucket and LEDBAT in RemoteConnection.
        // Note: In test/bench code, the listen handle is intentionally dropped by callers
        // since mock sockets manage their own lifetimes.
        transport.accepted_keys = AcceptedKeys::for_new_listener();
        let _listen_handle = GlobalExecutor::spawn(transport.listen());

        Ok((connection_handler, new_connection_notifier))
    }

    /// Create a test connection handler with VirtualTime and custom congestion control.
    ///
    /// This allows benchmarks to test with different congestion control algorithms.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_test_with_congestion_config(
        socket_addr: SocketAddr,
        socket: Arc<S>,
        keypair: TransportKeypair,
        is_gateway: bool,
        bandwidth_limit: Option<usize>,
        time_source: crate::simulation::VirtualTime,
        congestion_config: Option<CongestionControlConfig>,
    ) -> Result<
        (
            Self,
            mpsc::Receiver<PeerConnection<S, crate::simulation::VirtualTime>>,
        ),
        TransportError,
    > {
        Self::config_listener_with_virtual_time(
            socket,
            keypair,
            is_gateway,
            socket_addr,
            bandwidth_limit,
            None,
            None,
            time_source,
            congestion_config,
        )
    }

    /// Connect to a remote peer using VirtualTime. Tagged
    /// [`NatAttemptOrigin::RingPeerNoTransport`], like the real-time inherent `connect`.
    pub async fn connect(
        &mut self,
        remote_public_key: TransportPublicKey,
        remote_addr: SocketAddr,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        PeerConnection<S, crate::simulation::VirtualTime>,
                        TransportError,
                    >,
                > + Send,
        >,
    > {
        let dialled_key = remote_public_key.clone();
        let recv_connection = match self
            .enqueue_connection_start(
                remote_public_key,
                remote_addr,
                NatAttemptOrigin::RingPeerNoTransport,
            )
            .await
        {
            Ok(recv) => recv,
            Err(err) => return async move { Err(err) }.boxed(),
        };
        recv_connection
            .map(|res| match res {
                Ok(Ok(remote_conn)) => {
                    Ok(PeerConnection::new(remote_conn).with_dialled_key(dialled_key))
                }
                Ok(Err(e)) => Err(e),
                Err(_) => Err(TransportError::ConnectionEstablishmentFailure {
                    cause: "Failed to establish connection".into(),
                }),
            })
            .boxed()
    }
}

/// Handles UDP transport internally.
struct UdpPacketsListener<S = UdpSocket, T: TimeSource = RealTime> {
    socket_listener: Arc<S>,
    /// Source of the inbound session key for each accepted intro.
    accepted_keys: AcceptedKeys,
    /// Unified state manager for all remote connections.
    /// Ensures atomic state transitions during connection lifecycle
    /// (handshake → established → closed) to prevent race conditions.
    connections: ConnectionStateManager<S, T>,
    connection_handler: mpsc::Receiver<(SocketAddr, ConnectionEvent<S, T>)>,
    this_peer_keypair: TransportKeypair,
    is_gateway: bool,
    new_connection_notifier: mpsc::Sender<PeerConnection<S, T>>,
    this_addr: SocketAddr,
    /// Tracks dropped packet counts per remote address for congestion diagnostics.
    /// Used with `last_drop_warning_nanos` to rate-limit warning logs.
    dropped_packets: HashMap<SocketAddr, u64>,
    /// Timestamp (nanos) of last drop warning to prevent log spam.
    last_drop_warning_nanos: u64,
    /// Per-connection bandwidth limit in bytes/sec.
    /// For global fair-share limiting, use `global_bandwidth` instead.
    bandwidth_limit: Option<usize>,
    /// Global bandwidth manager for fair sharing across all connections.
    /// When set, per-connection rates are derived from total_limit / active_connections.
    global_bandwidth: Option<Arc<GlobalBandwidthManager>>,
    /// Minimum ssthresh floor for LEDBAT timeout recovery.
    /// Prevents ssthresh death spiral on high-latency paths.
    ledbat_min_ssthresh: Option<usize>,
    /// Outbound traversals that timed out (failure kind `NoResponse`,
    /// `Undecryptable` or `Incomplete`) in the last 10 s, to classify stray
    /// intros (telemetry only). Bounded by size and TTL.
    recent_traversal_failures: RecentTraversalFailures,
    time_source: T,
    /// Congestion control configuration for new connections.
    /// When None, uses the default configuration (BBR).
    congestion_config: Option<CongestionControlConfig>,
    /// Rate limiter for gateway connection acceptance after restart.
    /// Ramps up connection acceptance rate to prevent thundering herd.
    /// Only active when `is_gateway` is true.
    gw_rate_limiter: GatewayConnectionRateLimiter<T>,
    /// The stateless reply to a legacy intro, which replaces the gateway
    /// handshake when present. `None` (the handshake runs) until D-8.
    legacy_responder: Option<legacy_responder::LegacyResponder<T>>,
    /// Global budget of gateway intro decrypts, see
    /// [`GW_INTRO_DECRYPTS_PER_SEC`].
    gw_decrypt_bucket: legacy_responder::DecryptBucket<T>,
    /// Test-only override for [`version_cmp::GATEWAY_ACK_VERSION_MIN_VERSION`]
    /// (#5161). `None` in production, where the real floor applies.
    ///
    /// Load-bearing rather than decorative, for the same reason
    /// `NodeConfig::hash_first_summaries_floor_override` is: simulations run
    /// the real transport handshake with the real crate version, which is
    /// BELOW the floor until the release that lifts it. Without an override
    /// the first integration-level run of this path would be the release PR
    /// itself, where a red sim could not be attributed between the feature and
    /// the version bump.
    ack_version_floor_override: Option<(u8, u8, u16)>,
    /// The version this node advertises in its intro packets and
    /// `AckConnectionV2`: `PROTOC_VERSION`, or a simulation's older version
    /// (`UdpTransportConfig::advertised_version_override`). Compatibility
    /// checks still use `PROTOC_VERSION`.
    advertised_version: [u8; 8],
    /// Stops the endpoint rebuild loop (`quic::rebuild`) when dropped, with
    /// the listener. `None` when the node does not rebuild its endpoint.
    _quic_rebuild_stop: Option<oneshot::Sender<()>>,
    /// The QUIC endpoint on this listener's socket and what runs on it, when
    /// `transport-quic` is on ([`QuicStack`]). Held here so it lives as long
    /// as the listener reading the socket that feeds it; a node that
    /// rebuilds its endpoint swaps a new stack in (the rebuild loop holds
    /// this weakly).
    _quic_stack: QuicStackSlot,
    /// The same, for tests to reach the current endpoint.
    #[cfg(test)]
    quic_stack_for_test: std::sync::Weak<parking_lot::Mutex<Option<QuicStack>>>,
    /// How a new connection joins the upgrades.
    upgrade_site: super::quic::upgrade::driver::UpgradeSite,
}

type NatTaskOutput<S, T> = Result<
    (
        RemoteConnection<S, T>,
        InboundRemoteConnection,
        NatAttemptOrigin,
    ),
    (
        TransportError,
        SocketAddr,
        Arc<NatAttemptObservation>,
        NatAttemptOrigin,
    ),
>;

/// A NAT traversal task, tagged with its `remote_addr` so a `JoinError`
/// (panic or cancellation) can clean up `ConnectionState::NatTraversal`
/// immediately without relying on `cleanup_expired` (which would race normal
/// completion, whose result waits here until the listener takes it).
type NatTraversalTask<S, T> = BoxFuture<
    'static,
    (
        SocketAddr,
        Result<NatTaskOutput<S, T>, tokio::task::JoinError>,
    ),
>;

type OngoingConnectionResult<S, T> = Option<(
    SocketAddr,
    Result<NatTaskOutput<S, T>, tokio::task::JoinError>,
)>;

fn tag_nat_task<S: 'static, T: TimeSource>(
    task: tokio::task::JoinHandle<NatTaskOutput<S, T>>,
    remote_addr: SocketAddr,
) -> NatTraversalTask<S, T>
where
    NatTaskOutput<S, T>: Send,
{
    task.map(move |res| (remote_addr, res)).boxed()
}

/// What a gateway handshake task returns.
type GwTaskOutput<S, T> =
    Result<(RemoteConnection<S, T>, InboundRemoteConnection), (TransportError, SocketAddr)>;

/// A gateway handshake task, tagged with its handshake's `seq` (see
/// [`ConnectionStateManager::complete_gateway_handshake`]).
type GwHandshakeTask<S, T> =
    BoxFuture<'static, (u64, Result<GwTaskOutput<S, T>, tokio::task::JoinError>)>;

type GwOngoingConnectionResult<S, T> =
    Option<(u64, Result<GwTaskOutput<S, T>, tokio::task::JoinError>)>;

fn tag_gateway_task<S: 'static, T: TimeSource>(
    task: tokio::task::JoinHandle<GwTaskOutput<S, T>>,
    seq: u64,
) -> GwHandshakeTask<S, T>
where
    GwTaskOutput<S, T>: Send,
{
    task.map(move |res| (seq, res)).boxed()
}

/// Unified connection state for a remote peer.
enum ConnectionState<S, T: TimeSource> {
    /// Gateway is performing asymmetric handshake with a connecting peer.
    GatewayHandshake {
        packet_sender: mpsc::Sender<PacketData<UnknownEncryption>>,
        /// Admission order, the key of this handshake in
        /// `ConnectionStateManager::gw_pending`.
        seq: u64,
        /// Cancels the handshake task when it is evicted. `None` only in
        /// unit tests that start a handshake without a task.
        abort: Option<tokio::task::AbortHandle>,
        /// Set when this was a restart handshake whose established session
        /// ended first: when the session ended. If the handshake then fails,
        /// a non-gateway puts the address back in `RecentlyClosed` from that
        /// time, as if the session had just ended without it.
        session_closed_at_nanos: Option<u64>,
    },
    /// Outbound NAT traversal handshake in progress.
    NatTraversal {
        packet_sender: mpsc::Sender<PacketData<UnknownEncryption>>,
        result_sender: oneshot::Sender<Result<RemoteConnection<S, T>, TransportError>>,
    },
    /// Connection fully established with symmetric encryption.
    Established {
        inbound_packet_sender: mpsc::Sender<InboundPacket>,
        /// A handshake started by a valid intro on this address (the remote
        /// may have restarted). The session above keeps running until the
        /// handshake completes with a packet under its inbound key, and is
        /// replaced only then; if the handshake fails, it is dropped and the
        /// session continues. At most one per address.
        restart: Option<Box<PendingRestart>>,
    },
    /// Connection recently closed - drains in-flight packets.
    /// Allows new intro packets for reconnection.
    RecentlyClosed { closed_at_nanos: u64 },
}

/// A handshake pending on an established address (see
/// [`ConnectionState::Established`]). Counted with the pending gateway
/// handshakes (`gw_pending`) under the same `seq`.
struct PendingRestart {
    packet_sender: mpsc::Sender<PacketData<UnknownEncryption>>,
    seq: u64,
    abort: Option<tokio::task::AbortHandle>,
    /// The inbound key sent in this handshake's ack. A packet under it belongs
    /// to the handshake; any other packet goes to the established session.
    inbound_key: Aes128Gcm,
    /// `inbound_key` as bytes, to answer a repeat of the same intro with the
    /// same key ([`ConnectionStateManager::repeated_restart_intro`]).
    inbound_key_bytes: [u8; 16],
    /// The remote's key carried by the intro that started this handshake.
    /// Every resend of one intro carries the same key.
    intro_key: [u8; 16],
    /// Whether a packet under `inbound_key` has gone to the handshake. Once
    /// one has, the remote holds this handshake's keys and the handshake is
    /// not replaced.
    answered: bool,
    /// Packets that may still be tried under `inbound_key`
    /// ([`RESTART_TRIAL_BURST`]).
    trial_tokens: u32,
    /// When `trial_tokens` was last refilled.
    trials_refilled_at_nanos: u64,
}

impl PendingRestart {
    /// Take one try under `inbound_key` from the refilling budget
    /// ([`RESTART_TRIAL_BURST`], [`RESTART_TRIAL_REFILL_PER_SEC`]).
    fn take_trial(&mut self, now_nanos: u64) -> bool {
        const NANOS_PER_SEC: u64 = 1_000_000_000;
        let elapsed = now_nanos.saturating_sub(self.trials_refilled_at_nanos);
        let refill = elapsed.saturating_mul(RESTART_TRIAL_REFILL_PER_SEC) / NANOS_PER_SEC;
        if refill > 0 {
            let refill = refill.min(u64::from(RESTART_TRIAL_BURST)) as u32;
            self.trial_tokens = (self.trial_tokens + refill).min(RESTART_TRIAL_BURST);
            if self.trial_tokens == RESTART_TRIAL_BURST {
                self.trials_refilled_at_nanos = now_nanos;
            } else {
                self.trials_refilled_at_nanos +=
                    u64::from(refill) * NANOS_PER_SEC / RESTART_TRIAL_REFILL_PER_SEC;
            }
        }
        if self.trial_tokens == 0 {
            return false;
        }
        self.trial_tokens -= 1;
        true
    }

    /// This handshake as an ordinary gateway handshake, for when the
    /// established session it was pending on has ended (at `closed_at_nanos`).
    fn into_gateway_handshake<S, T: TimeSource>(
        self: Box<Self>,
        closed_at_nanos: u64,
    ) -> ConnectionState<S, T> {
        let PendingRestart {
            packet_sender,
            seq,
            abort,
            ..
        } = *self;
        ConnectionState::GatewayHandshake {
            packet_sender,
            seq,
            abort,
            session_closed_at_nanos: Some(closed_at_nanos),
        }
    }
}

impl<S, T: TimeSource> ConnectionState<S, T> {
    /// The `seq` of the handshake this state holds: a gateway handshake, or a
    /// restart handshake pending on an established address.
    fn handshake_seq(&self) -> Option<u64> {
        match self {
            ConnectionState::GatewayHandshake { seq, .. } => Some(*seq),
            ConnectionState::Established {
                restart: Some(restart),
                ..
            } => Some(restart.seq),
            ConnectionState::Established { restart: None, .. }
            | ConnectionState::NatTraversal { .. }
            | ConnectionState::RecentlyClosed { .. } => None,
        }
    }
}

/// Result of `ConnectionStateManager::try_send_nat_traversal` —
/// distinguishes a slow consumer from a vanished one so the listener
/// can log them differently.
enum TrySendNatTraversalOutcome {
    Sent,
    Full,
    Closed,
}

/// Manages connection state with atomic transitions.
/// Single source of truth for all connection states per address.
struct ConnectionStateManager<S, T: TimeSource> {
    states: BTreeMap<SocketAddr, ConnectionState<S, T>>,
    last_asym_attempt: HashMap<SocketAddr, u64>,
    /// Gateway intro decrypts per [`intro_group`], for demotion. Bounded by
    /// [`GW_MAX_TRACKED_INTRO_GROUPS`].
    intro_counts: lru::LruCache<IntroGroup, IntroCount>,
    /// Pending gateway handshakes in admission order (`seq` to address), so
    /// the oldest can be evicted. Every `GatewayHandshake` state has an entry
    /// here; an entry whose state has gone is skipped and removed when met.
    gw_pending: BTreeMap<u64, SocketAddr>,
    next_gw_seq: u64,
    /// Whether this node is a gateway. Only a non-gateway accepts a restart
    /// intro on a `RecentlyClosed` address, so only a non-gateway restores
    /// one when a restart handshake outlives its session and then fails.
    is_gateway: bool,
    time_source: T,
}

/// Intro decrypts counted for one [`intro_group`] in the window starting at
/// `window_start_nanos`, and when the group last took a decrypt token from
/// the lower half of the bucket while demoted.
struct IntroCount {
    window_start_nanos: u64,
    count: u32,
    last_low_token_nanos: Option<u64>,
    /// Restart-ramp slots the group took in the ramp window that started at
    /// `ramp_window_start`.
    ramp_window_start: u64,
    ramp_slots: u64,
}

/// A gateway intro refusal or eviction, counted in [`TRANSPORT_METRICS`].
///
/// [`TRANSPORT_METRICS`]: super::TRANSPORT_METRICS
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum GwIntroEvent {
    /// The global decrypt bucket was empty; not decrypted.
    BucketDrop,
    /// The sender's group is demoted and the bucket was under half full;
    /// not decrypted.
    DemotionDenied,
    /// A pending handshake was evicted to admit a newer one.
    Eviction,
    /// The current restart-ramp window had no slot left; not decrypted.
    RampWindowFull,
    /// The sender's group had used its share of the current ramp window;
    /// not decrypted.
    RampGroupShare,
    /// Decrypted, then refused by the ramp's slot take.
    RampRefusedAfterDecrypt,
    /// Decrypted and admitted by the ramp, but no session key could be drawn.
    NoSessionKey,
}

/// Test-only: the same events, per listener address, so a test can read the
/// counts of its own gateway while other tests run in the same process.
#[cfg(test)]
mod gw_intro_test_counts {
    use super::GwIntroEvent;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::{LazyLock, Mutex};

    static COUNTS: LazyLock<Mutex<HashMap<(SocketAddr, GwIntroEvent), u64>>> =
        LazyLock::new(Default::default);

    pub(super) fn add(listener: SocketAddr, event: GwIntroEvent) {
        *COUNTS.lock().unwrap().entry((listener, event)).or_default() += 1;
    }

    pub(super) fn get(listener: SocketAddr, event: GwIntroEvent) -> u64 {
        COUNTS
            .lock()
            .unwrap()
            .get(&(listener, event))
            .copied()
            .unwrap_or(0)
    }
}

/// Test-only: addresses whose pending restart handshake went on as an
/// ordinary handshake because the listener saw their session had ended
/// (`mark_closed`), so a test can tell that path from a plain replacement.
#[cfg(test)]
mod restart_handoff_test_counts {
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::{LazyLock, Mutex};

    static COUNTS: LazyLock<Mutex<HashMap<SocketAddr, u64>>> = LazyLock::new(Default::default);

    pub(super) fn add(remote: SocketAddr) {
        *COUNTS.lock().unwrap().entry(remote).or_default() += 1;
    }

    pub(super) fn get(remote: SocketAddr) -> u64 {
        COUNTS.lock().unwrap().get(&remote).copied().unwrap_or(0)
    }
}

/// Test-only: per remote address, how many repeated restart intros were
/// answered with the pending handshake's ack.
#[cfg(test)]
mod restart_ack_resend_test_counts {
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::{LazyLock, Mutex};

    static COUNTS: LazyLock<Mutex<HashMap<SocketAddr, u64>>> = LazyLock::new(Default::default);

    pub(super) fn add(remote: SocketAddr) {
        *COUNTS.lock().unwrap().entry(remote).or_default() += 1;
    }

    pub(super) fn get(remote: SocketAddr) -> u64 {
        COUNTS.lock().unwrap().get(&remote).copied().unwrap_or(0)
    }
}

/// Test-only: per remote address, how many session keys and gateway ramp
/// slots intros from it have taken.
#[cfg(test)]
mod intro_cost_test_counts {
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::{LazyLock, Mutex};

    /// (session keys, ramp slots)
    static COUNTS: LazyLock<Mutex<HashMap<SocketAddr, (u64, u64)>>> =
        LazyLock::new(Default::default);

    pub(super) fn add_key(remote: SocketAddr) {
        COUNTS.lock().unwrap().entry(remote).or_default().0 += 1;
    }

    pub(super) fn add_ramp_slot(remote: SocketAddr) {
        COUNTS.lock().unwrap().entry(remote).or_default().1 += 1;
    }

    /// (session keys, ramp slots) taken by intros from `remote`.
    pub(super) fn get(remote: SocketAddr) -> (u64, u64) {
        COUNTS
            .lock()
            .unwrap()
            .get(&remote)
            .copied()
            .unwrap_or((0, 0))
    }
}

/// Record `event` in its own counter of `metrics`.
fn record_gw_intro(metrics: &super::metrics::TransportMetrics, event: GwIntroEvent) {
    match event {
        GwIntroEvent::BucketDrop => metrics.record_gw_intro_bucket_drop(),
        GwIntroEvent::DemotionDenied => metrics.record_gw_intro_demotion_denied(),
        GwIntroEvent::Eviction => metrics.record_gw_handshake_eviction(),
        GwIntroEvent::RampWindowFull => metrics.record_gw_ramp_window_full(),
        GwIntroEvent::RampGroupShare => metrics.record_gw_ramp_group_share(),
        GwIntroEvent::RampRefusedAfterDecrypt => metrics.record_gw_ramp_refused_after_decrypt(),
        GwIntroEvent::NoSessionKey => metrics.record_gw_intro_no_session_key(),
    }
}

/// How a new gateway handshake fits the pending bound. At
/// [`GW_MAX_PENDING_HANDSHAKES`] it evicts the oldest pending handshake that
/// may be evicted; a restart handshake the remote has answered may not.
#[derive(Debug, PartialEq, Eq)]
enum GatewayAdmission {
    Admit,
    /// [`GW_MAX_PENDING_HANDSHAKES`] are pending: evict the oldest evictable
    /// one.
    EvictOldest(SocketAddr),
    /// [`GW_MAX_PENDING_HANDSHAKES`] are pending and every one is an answered
    /// restart handshake: the new handshake is refused. Each of those ends
    /// when its task next runs, so this lasts at most that long.
    Refuse,
}

/// Addresses that sent an intro with an incompatible version, and when. Holds
/// at most [`MAX_OUTDATED_PEERS`]; the least recently added is forgotten.
fn outdated_peer_table() -> lru::LruCache<SocketAddr, u64> {
    lru::LruCache::sparse(
        std::num::NonZeroUsize::new(MAX_OUTDATED_PEERS).expect("non-zero constant"),
    )
}

/// Decrypt a gateway intro with the node's static key. `None` if it does not
/// decrypt or is too short to hold a protocol version and a session key.
fn decrypt_intro(secret: &TransportSecretKey, intro: &[u8]) -> Option<Vec<u8>> {
    let plain = secret.decrypt(intro).ok()?;
    (plain.len() >= PROTOC_VERSION.len() + 16).then_some(plain)
}

/// The remote's key carried by a decrypted intro ([`decrypt_intro`]).
fn intro_outbound_key(plain: &[u8]) -> Option<[u8; 16]> {
    plain
        .get(PROTOC_VERSION.len()..PROTOC_VERSION.len() + 16)
        .and_then(|k| <[u8; 16]>::try_from(k).ok())
}

/// Whether a decrypted intro (see [`decrypt_intro`]) carries a protocol
/// version this node can talk to.
fn intro_is_compatible(plain: &[u8]) -> bool {
    plain
        .get(..PROTOC_VERSION.len())
        .and_then(|v| <[u8; 8]>::try_from(v).ok())
        .is_some_and(|v| version_cmp::is_compatible(&PROTOC_VERSION, &v).is_ok())
}

/// A sender group, the key of the gateway intro counts.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum IntroGroup {
    Ip(IpAddr),
    /// Test builds only: a loopback or unspecified sender, counted per socket
    /// address, since a simulation or local test network runs every node on
    /// one such address and one shared group would hold every joiner to half
    /// of each restart-ramp window. A release counts it as one group, like any
    /// other address (the same rule as `quic::native::punch::Destination`).
    #[cfg(any(test, feature = "testing"))]
    Exact(SocketAddr),
}

/// The unit a sender is limited as: the IP, or the /64 for IPv6, with
/// IPv4-mapped IPv6 addresses treated as the IPv4 address they carry.
fn intro_group(addr: SocketAddr) -> IntroGroup {
    let ip = addr.ip().to_canonical();
    #[cfg(any(test, feature = "testing"))]
    if ip.is_loopback() || ip.is_unspecified() {
        return IntroGroup::Exact(SocketAddr::new(ip, addr.port()));
    }
    match ip {
        IpAddr::V4(v4) => IntroGroup::Ip(IpAddr::V4(v4)),
        IpAddr::V6(v6) => {
            let masked = u128::from(v6) & !(u64::MAX as u128);
            IntroGroup::Ip(IpAddr::V6(masked.into()))
        }
    }
}

/// Inclusive `SocketAddr` bounds covering every port of exactly `ip`.
fn ip_bounds(ip: IpAddr) -> (SocketAddr, SocketAddr) {
    match ip {
        IpAddr::V4(v4) => (SocketAddr::from((v4, 0)), SocketAddr::from((v4, u16::MAX))),
        IpAddr::V6(v6) => (
            SocketAddr::V6(std::net::SocketAddrV6::new(v6, 0, 0, 0)),
            SocketAddr::V6(std::net::SocketAddrV6::new(
                v6,
                u16::MAX,
                u32::MAX,
                u32::MAX,
            )),
        ),
    }
}

impl<S, T: TimeSource> ConnectionStateManager<S, T> {
    fn new(time_source: T) -> Self {
        Self {
            states: BTreeMap::new(),
            last_asym_attempt: HashMap::new(),
            intro_counts: lru::LruCache::sparse(
                std::num::NonZeroUsize::new(GW_MAX_TRACKED_INTRO_GROUPS)
                    .expect("non-zero constant"),
            ),
            gw_pending: BTreeMap::new(),
            next_gw_seq: 0,
            is_gateway: true,
            time_source,
        }
    }

    /// Set whether this node is a gateway (the default for [`Self::new`]).
    fn for_gateway(mut self, is_gateway: bool) -> Self {
        self.is_gateway = is_gateway;
        self
    }

    /// Whether `addr` is established with a restart handshake pending.
    fn has_pending_restart(&self, addr: &SocketAddr) -> bool {
        matches!(
            self.states.get(addr),
            Some(ConnectionState::Established {
                restart: Some(_),
                ..
            })
        )
    }

    /// Get immutable reference to current state for routing decisions.
    fn get_state(&self, addr: &SocketAddr) -> Option<&ConnectionState<S, T>> {
        self.states.get(addr)
    }

    /// Check if connection is established for the given address.
    fn is_established(&self, addr: &SocketAddr) -> bool {
        matches!(
            self.get_state(addr),
            Some(ConnectionState::Established { .. })
        )
    }

    /// Check if a gateway handshake is in progress for the given address.
    fn has_gateway_handshake(&self, addr: &SocketAddr) -> bool {
        matches!(
            self.get_state(addr),
            Some(ConnectionState::GatewayHandshake { .. })
        )
    }

    /// Check if a NAT traversal handshake is in progress for the given address.
    fn has_nat_traversal(&self, addr: &SocketAddr) -> bool {
        matches!(
            self.get_state(addr),
            Some(ConnectionState::NatTraversal { .. })
        )
    }

    /// Whether an outbound NAT traversal to any port of `ip` is in progress.
    /// A range scan over `ip`'s entries only (`SocketAddr` orders by IP
    /// first, then port), so cheap enough for the listener's drop path.
    fn has_nat_traversal_to_ip(&self, ip: IpAddr) -> bool {
        let (low, high) = ip_bounds(ip);
        self.states
            .range(low..=high)
            .any(|(_, state)| matches!(state, ConnectionState::NatTraversal { .. }))
    }

    /// The address pending gateway handshake `seq` holds, if it is still
    /// pending there.
    fn gateway_handshake_addr(&self, seq: u64) -> Option<SocketAddr> {
        let addr = *self.gw_pending.get(&seq)?;
        (self
            .states
            .get(&addr)
            .and_then(ConnectionState::handshake_seq)
            == Some(seq))
        .then_some(addr)
    }

    /// Gateway handshakes pending, across all senders.
    fn gateway_pending(&self) -> usize {
        self.gw_pending.len()
    }

    /// The oldest pending gateway handshake that may be evicted. A restart
    /// handshake the remote has answered is skipped: the remote already uses
    /// its keys, so evicting it would leave the session unusable until the
    /// idle timeout, and it ends when its task next runs. Drops index entries
    /// whose handshake has gone (so the count stays exact). `None` if every
    /// pending handshake is an answered restart.
    fn oldest_gateway_handshake(&mut self) -> Option<SocketAddr> {
        let mut gone = Vec::new();
        let mut oldest = None;
        for (&seq, &addr) in &self.gw_pending {
            match self.states.get(&addr) {
                Some(
                    state @ ConnectionState::Established {
                        restart: Some(restart),
                        ..
                    },
                ) if state.handshake_seq() == Some(seq) && restart.answered => {}
                Some(state) if state.handshake_seq() == Some(seq) => {
                    oldest = Some(addr);
                    break;
                }
                _ => gone.push(seq),
            }
        }
        for seq in gone {
            self.gw_pending.remove(&seq);
        }
        oldest
    }

    /// How a new gateway handshake fits the pending bound.
    /// Read-only apart from dropping dead index entries; carry out the result
    /// with [`Self::evict_gateway_handshake`].
    fn gateway_admission(&mut self) -> GatewayAdmission {
        if self.gateway_pending() >= GW_MAX_PENDING_HANDSHAKES {
            return match self.oldest_gateway_handshake() {
                Some(oldest) => GatewayAdmission::EvictOldest(oldest),
                // Dead index entries were dropped, so the count may now be
                // under the bound.
                None if self.gateway_pending() < GW_MAX_PENDING_HANDSHAKES => {
                    GatewayAdmission::Admit
                }
                None => GatewayAdmission::Refuse,
            };
        }
        GatewayAdmission::Admit
    }

    /// [`Self::gateway_admission`] for a handshake from `addr`. A restart
    /// handshake that replaces the one pending at `addr` leaves the count
    /// unchanged, so it is admitted without evicting another.
    fn gateway_admission_for(&mut self, addr: &SocketAddr) -> GatewayAdmission {
        if self.has_pending_restart(addr) {
            return GatewayAdmission::Admit;
        }
        self.gateway_admission()
    }

    /// End the pending gateway handshake at `addr`: remove its state and
    /// cancel its task. A task that had already finished still delivers its
    /// result; that result carries the evicted handshake's `seq`, so it cannot
    /// complete or fail a later handshake from the same address. A restart
    /// handshake on an established address is removed the same way, and the
    /// established session is kept.
    fn evict_gateway_handshake(&mut self, addr: &SocketAddr) {
        if let Some(ConnectionState::Established { restart, .. }) = self.states.get_mut(addr) {
            if let Some(restart) = restart.take() {
                self.gw_pending.remove(&restart.seq);
                if let Some(abort) = restart.abort {
                    abort.abort();
                }
            }
            return;
        }
        if !matches!(
            self.states.get(addr),
            Some(ConnectionState::GatewayHandshake { .. })
        ) {
            return;
        }
        if let Some(ConnectionState::GatewayHandshake { seq, abort, .. }) = self.states.remove(addr)
        {
            self.gw_pending.remove(&seq);
            if let Some(abort) = abort {
                abort.abort();
            }
        }
    }

    /// True if the sender's group has caused [`GW_INTRO_DEMOTE_AFTER`]
    /// decrypts in the current window. Read-only; see [`Self::charge_intro`].
    fn intro_demoted(&self, addr: &SocketAddr) -> bool {
        let now = self.time_source.now_nanos();
        self.intro_counts
            .peek(&intro_group(*addr))
            .is_some_and(|c| {
                now.saturating_sub(c.window_start_nanos) < GW_INTRO_COUNT_WINDOW.as_nanos() as u64
                    && c.count >= GW_INTRO_DEMOTE_AFTER
            })
    }

    /// Count one decrypt against the sender's group. The table holds at most
    /// [`GW_MAX_TRACKED_INTRO_GROUPS`]; past that the least recently charged
    /// group is forgotten.
    fn charge_intro(&mut self, addr: SocketAddr) {
        let now = self.time_source.now_nanos();
        let window = GW_INTRO_COUNT_WINDOW.as_nanos() as u64;
        let count = self
            .intro_counts
            .get_or_insert_mut(intro_group(addr), || IntroCount {
                window_start_nanos: now,
                count: 0,
                last_low_token_nanos: None,
                ramp_window_start: 0,
                ramp_slots: 0,
            });
        if now.saturating_sub(count.window_start_nanos) >= window {
            count.window_start_nanos = now;
            count.count = 0;
        }
        count.count = count.count.saturating_add(1);
    }

    /// Whether a demoted group may take one token from the lower half of the
    /// bucket: at most one per [`GW_DEMOTED_LOW_TOKEN_INTERVAL`]. Read-only;
    /// see [`Self::spend_demoted_token`].
    fn demoted_token_due(&self, addr: &SocketAddr) -> bool {
        let now = self.time_source.now_nanos();
        self.intro_counts
            .peek(&intro_group(*addr))
            .and_then(|c| c.last_low_token_nanos)
            .is_none_or(|last| {
                now.saturating_sub(last) >= GW_DEMOTED_LOW_TOKEN_INTERVAL.as_nanos() as u64
            })
    }

    /// Record that a demoted group took a token from the lower half.
    fn spend_demoted_token(&mut self, addr: SocketAddr) {
        let now = self.time_source.now_nanos();
        if let Some(count) = self.intro_counts.peek_mut(&intro_group(addr)) {
            count.last_low_token_nanos = Some(now);
        }
    }

    /// Restart-ramp slots `addr`'s group has taken in the window that started
    /// at `window_start`.
    fn ramp_slots_used(&self, addr: &SocketAddr, window_start: u64) -> u64 {
        self.intro_counts
            .peek(&intro_group(*addr))
            .filter(|c| c.ramp_window_start == window_start)
            .map_or(0, |c| c.ramp_slots)
    }

    /// Record that `addr`'s group took a slot in the window that started at
    /// `window_start`. The group was charged for this intro's decrypt, so
    /// its entry exists.
    fn take_ramp_slot(&mut self, addr: SocketAddr, window_start: u64) {
        if let Some(count) = self.intro_counts.peek_mut(&intro_group(addr)) {
            if count.ramp_window_start != window_start {
                count.ramp_window_start = window_start;
                count.ramp_slots = 0;
            }
            count.ramp_slots += 1;
        }
    }

    /// Try to send a packet to an established connection.
    /// Returns Ok(true) if sent, Ok(false) if channel full, Err if disconnected.
    fn try_send_established(
        &mut self,
        addr: &SocketAddr,
        packet: PacketData<UnknownEncryption>,
    ) -> Result<bool, ()> {
        if let Some(ConnectionState::Established {
            inbound_packet_sender,
            restart,
        }) = self.states.get_mut(addr)
        {
            // While a restart handshake is pending, a packet under its inbound
            // key is the remote's answer to that handshake; every other packet
            // still belongs to the established session. Packets are tried
            // within a refilling budget (`RESTART_TRIAL_BURST`).
            if let Some(restart) = restart
                && restart.take_trial(self.time_source.now_nanos())
                && packet.try_decrypt_sym(&restart.inbound_key).is_ok()
            {
                restart.answered = true;
                // Full: the handshake already has more than it can use.
                // Closed: the handshake has failed and its result is on the
                // way (a completed one keeps its channel open, see
                // `InboundRemoteConnection`).
                if restart.packet_sender.try_send(packet).is_err() {
                    tracing::trace!(peer_addr = %addr, "Restart handshake busy or done, dropping packet");
                }
                return Ok(true);
            }
            // Stamped with the listener's clock, which its connections share,
            // so telemetry can tell when the packet arrived even if the
            // connection task takes it later (`InboundPacket`).
            let packet = InboundPacket {
                packet,
                queued_nanos: self.time_source.now_nanos(),
            };
            match inbound_packet_sender.try_send(packet) {
                Ok(()) => {
                    // Queue gauge (telemetry): two relaxed atomic reads on
                    // the channel's semaphore plus one fetch_max.
                    let depth = inbound_packet_sender
                        .max_capacity()
                        .saturating_sub(inbound_packet_sender.capacity());
                    super::TRANSPORT_METRICS
                        .record_inbound_queue_depth(depth.min(u32::MAX as usize) as u32);
                    Ok(true)
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    super::TRANSPORT_METRICS.record_inbound_queue_drop();
                    Ok(false)
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.mark_closed(addr);
                    Err(())
                }
            }
        } else {
            Err(())
        }
    }

    /// Try to send a packet to an ongoing gateway handshake.
    /// Returns Ok(true) if sent, Ok(false) if channel full/should drop.
    fn try_send_gateway_handshake(
        &self,
        addr: &SocketAddr,
        packet: PacketData<UnknownEncryption>,
    ) -> Result<bool, ()> {
        if let Some(ConnectionState::GatewayHandshake { packet_sender, .. }) = self.states.get(addr)
        {
            match packet_sender.try_send(packet) {
                Ok(()) => Ok(true),
                Err(mpsc::error::TrySendError::Full(_)) => Ok(false),
                Err(mpsc::error::TrySendError::Closed(_)) => Ok(false), // Handshake failed
            }
        } else {
            Err(())
        }
    }

    /// Try to send a packet to an ongoing NAT traversal, without blocking.
    ///
    /// Returns the outcome distinguishing `Sent` (delivered), `Full`
    /// (consumer not draining fast enough — usually transient), `Closed`
    /// (handshake task failed — state about to be removed; a completed one
    /// keeps its channel open, see [`InboundRemoteConnection`]).
    /// Returns `Err(())` if no NAT traversal state exists for `addr`.
    ///
    /// Crucially this is non-blocking: the listener task calls this
    /// synchronously for every inbound packet, so a slow or wedged
    /// per-handshake consumer cannot stall the listener for other peers.
    /// Dropped intro packets are recoverable — `connect_outbound_inner`
    /// retries up to `NAT_TRAVERSAL_MAX_ATTEMPTS` (40 in release builds,
    /// 10 under `cfg(test)`) at a ~250 ms cadence (a 200 ms receive wait
    /// plus the 50 ms `INITIAL_INTERVAL` sleep), capped by the 3 s
    /// `overall_deadline`. So at production settings the remote peer
    /// fires roughly 12 intro packets during the deadline window — a
    /// transient channel-full event degrades latency but does not break
    /// the handshake.
    fn try_send_nat_traversal(
        &self,
        addr: &SocketAddr,
        packet: PacketData<UnknownEncryption>,
    ) -> Result<TrySendNatTraversalOutcome, ()> {
        if let Some(ConnectionState::NatTraversal { packet_sender, .. }) = self.states.get(addr) {
            match packet_sender.try_send(packet) {
                Ok(()) => Ok(TrySendNatTraversalOutcome::Sent),
                Err(mpsc::error::TrySendError::Full(_)) => Ok(TrySendNatTraversalOutcome::Full),
                Err(mpsc::error::TrySendError::Closed(_)) => Ok(TrySendNatTraversalOutcome::Closed),
            }
        } else {
            Err(())
        }
    }

    /// Whether [`Self::start_gateway_handshake`] would succeed for `addr`: no
    /// state, or a `RecentlyClosed` one past its drain window. Checked before
    /// anything is charged for the intro.
    fn can_start_gateway_handshake(&self, addr: &SocketAddr) -> bool {
        match self.states.get(addr) {
            None => true,
            Some(ConnectionState::RecentlyClosed { closed_at_nanos }) => {
                self.time_source
                    .now_nanos()
                    .saturating_sub(*closed_at_nanos)
                    >= RECENTLY_CLOSED_DURATION.as_nanos() as u64
            }
            Some(_) => false,
        }
    }

    /// Start a gateway handshake. Only succeeds if no active state exists.
    /// `abort` cancels the handshake task if it is evicted. Returns the
    /// handshake's `seq`, which its result must present to
    /// [`Self::complete_gateway_handshake`] or [`Self::fail_gateway_handshake`].
    fn start_gateway_handshake(
        &mut self,
        addr: SocketAddr,
        packet_sender: mpsc::Sender<PacketData<UnknownEncryption>>,
        abort: Option<tokio::task::AbortHandle>,
    ) -> Option<u64> {
        let now = self.time_source.now_nanos();
        let seq = self.next_gw_seq;

        let reusable = match self.states.get(&addr) {
            None => true,
            Some(ConnectionState::RecentlyClosed { closed_at_nanos }) => {
                let since_close = now.saturating_sub(*closed_at_nanos);
                if since_close >= RECENTLY_CLOSED_DURATION.as_nanos() as u64 {
                    true
                } else {
                    tracing::debug!(
                        peer_addr = %addr,
                        remaining_ms = (RECENTLY_CLOSED_DURATION.as_nanos() as u64 - since_close) / 1_000_000,
                        "Rejecting gateway handshake - connection recently closed"
                    );
                    false
                }
            }
            Some(_) => false,
        };
        if !reusable {
            return None;
        }
        self.states.insert(
            addr,
            ConnectionState::GatewayHandshake {
                packet_sender,
                seq,
                abort,
                session_closed_at_nanos: None,
            },
        );
        self.gw_pending.insert(seq, addr);
        self.next_gw_seq += 1;
        Some(seq)
    }

    /// Complete gateway handshake `seq` atomically. Returns true if the
    /// address still holds that handshake. A task that finished before its
    /// handshake was evicted still delivers its result, and a newer handshake
    /// may hold the address by then; matching `seq` keeps that result from
    /// completing the newer one.
    fn complete_gateway_handshake(
        &mut self,
        addr: SocketAddr,
        seq: u64,
        inbound_packet_sender: mpsc::Sender<InboundPacket>,
    ) -> bool {
        use std::collections::btree_map::Entry;

        match self.states.entry(addr) {
            Entry::Occupied(mut entry) => {
                if entry.get().handshake_seq() == Some(seq) {
                    self.gw_pending.remove(&seq);
                    // For a restart handshake this replaces the established
                    // session: dropping its sender ends it.
                    entry.insert(ConnectionState::Established {
                        inbound_packet_sender,
                        restart: None,
                    });
                    true
                } else {
                    false
                }
            }
            Entry::Vacant(_) => false,
        }
    }

    /// Fail gateway handshake `seq`: remove its state if the address still
    /// holds it (see [`Self::complete_gateway_handshake`]). A failed restart
    /// handshake leaves the established session untouched. On a non-gateway,
    /// a restart handshake whose session ended first leaves the address
    /// `RecentlyClosed` from when the session ended, as it would have been
    /// without the handshake.
    fn fail_gateway_handshake(&mut self, addr: &SocketAddr, seq: u64) {
        if let Some(ConnectionState::Established { restart, .. }) = self.states.get_mut(addr) {
            if restart.as_ref().is_some_and(|r| r.seq == seq) {
                *restart = None;
                self.gw_pending.remove(&seq);
            }
            return;
        }
        let Some(ConnectionState::GatewayHandshake {
            seq: held,
            session_closed_at_nanos,
            ..
        }) = self.states.get(addr)
        else {
            return;
        };
        if *held != seq {
            return;
        }
        let restore = session_closed_at_nanos.filter(|_| !self.is_gateway);
        self.gw_pending.remove(&seq);
        match restore {
            Some(closed_at_nanos) => {
                self.states
                    .insert(*addr, ConnectionState::RecentlyClosed { closed_at_nanos });
            }
            None => {
                self.states.remove(addr);
            }
        }
    }

    /// If `addr` has a restart handshake pending that was started by an
    /// intro carrying `intro_key`, the inbound key that handshake's ack
    /// carries. A repeat of that intro is answered with the same key
    /// instead of replacing the handshake, so whichever answer reaches the
    /// remote first completes it.
    fn repeated_restart_intro(&self, addr: &SocketAddr, intro_key: &[u8; 16]) -> Option<[u8; 16]> {
        match self.states.get(addr) {
            Some(ConnectionState::Established {
                restart: Some(restart),
                ..
            }) if restart.intro_key == *intro_key => Some(restart.inbound_key_bytes),
            _ => None,
        }
    }

    /// Whether the restart handshake pending at `addr` has been answered: a
    /// packet under its key has reached it, so its result is on the way and
    /// it is not replaced (see [`Self::start_restart_handshake`]).
    fn restart_answered(&self, addr: &SocketAddr) -> bool {
        matches!(
            self.states.get(addr),
            Some(ConnectionState::Established {
                restart: Some(restart),
                ..
            }) if restart.answered
        )
    }

    /// Start a restart handshake on the established session at `addr`,
    /// keeping the session until the handshake completes (see
    /// [`ConnectionState::Established`]). Only succeeds if `addr` is
    /// established. A restart handshake already pending there is replaced,
    /// unless a packet under its key has already reached it: its task is
    /// cancelled and its pending-count entry is taken over by the new one, so
    /// an address holds at most one. `intro_key` is the remote's key from the
    /// intro. Returns the handshake's `seq`, as
    /// [`Self::start_gateway_handshake`] does.
    fn start_restart_handshake(
        &mut self,
        addr: SocketAddr,
        packet_sender: mpsc::Sender<PacketData<UnknownEncryption>>,
        abort: Option<tokio::task::AbortHandle>,
        inbound_key_bytes: [u8; 16],
        intro_key: [u8; 16],
    ) -> Option<u64> {
        let now_nanos = self.time_source.now_nanos();
        let Some(ConnectionState::Established { restart, .. }) = self.states.get_mut(&addr) else {
            return None;
        };
        // The remote has answered the pending handshake, so it holds that
        // handshake's keys; its result is on the way.
        if restart.as_ref().is_some_and(|r| r.answered) {
            return None;
        }
        if let Some(replaced) = restart.take() {
            self.gw_pending.remove(&replaced.seq);
            if let Some(abort) = replaced.abort {
                abort.abort();
            }
        }
        let seq = self.next_gw_seq;
        *restart = Some(Box::new(PendingRestart {
            packet_sender,
            seq,
            abort,
            inbound_key: Aes128Gcm::new(&inbound_key_bytes.into()),
            inbound_key_bytes,
            intro_key,
            answered: false,
            trial_tokens: RESTART_TRIAL_BURST,
            trials_refilled_at_nanos: now_nanos,
        }));
        self.gw_pending.insert(seq, addr);
        self.next_gw_seq += 1;
        Some(seq)
    }

    /// Start NAT traversal.
    fn start_nat_traversal(
        &mut self,
        addr: SocketAddr,
        packet_sender: mpsc::Sender<PacketData<UnknownEncryption>>,
        result_sender: oneshot::Sender<Result<RemoteConnection<S, T>, TransportError>>,
    ) -> bool {
        use std::collections::btree_map::Entry;
        let now = self.time_source.now_nanos();

        match self.states.entry(addr) {
            Entry::Vacant(entry) => {
                entry.insert(ConnectionState::NatTraversal {
                    packet_sender,
                    result_sender,
                });
                true
            }
            Entry::Occupied(mut entry) => {
                if let ConnectionState::Established { restart, .. } = entry.get_mut()
                    && let Some(restart) = restart.take()
                {
                    // A restart handshake is pending: the higher layer is done
                    // with the old session, so the handshake goes on as an
                    // ordinary one (as in `mark_closed`), and the dial is
                    // refused as during any gateway handshake.
                    tracing::debug!(
                        peer_addr = %addr,
                        "Rejecting NAT traversal - restart handshake already in progress"
                    );
                    entry.insert(restart.into_gateway_handshake(now));
                    return false;
                }
                match entry.get() {
                    ConnectionState::Established { .. } => {
                        // Higher layer requested new connection, clear existing one
                        self.last_asym_attempt.remove(&addr);
                        tracing::info!(
                            peer_addr = %addr,
                            "Clearing existing connection to allow fresh NAT traversal"
                        );
                        entry.insert(ConnectionState::NatTraversal {
                            packet_sender,
                            result_sender,
                        });
                        true
                    }
                    ConnectionState::NatTraversal { .. } => {
                        // Already in progress, reject duplicate
                        false
                    }
                    ConnectionState::GatewayHandshake { .. } => {
                        // Don't overwrite ongoing gateway handshake to avoid orphaning its task
                        tracing::debug!(
                            peer_addr = %addr,
                            "Rejecting NAT traversal - gateway handshake already in progress"
                        );
                        false
                    }
                    ConnectionState::RecentlyClosed { closed_at_nanos } => {
                        // Allow if grace period expired
                        if now.saturating_sub(*closed_at_nanos)
                            >= RECENTLY_CLOSED_DURATION.as_nanos() as u64
                        {
                            entry.insert(ConnectionState::NatTraversal {
                                packet_sender,
                                result_sender,
                            });
                            true
                        } else {
                            tracing::debug!(
                                peer_addr = %addr,
                                remaining_ms = (RECENTLY_CLOSED_DURATION.as_nanos() as u64 - now.saturating_sub(*closed_at_nanos)) / 1_000_000,
                                "Rejecting NAT traversal - connection recently closed"
                            );
                            false
                        }
                    }
                }
            }
        }
    }

    /// Complete NAT traversal atomically. Returns result_sender if state was NatTraversal.
    fn complete_nat_traversal(
        &mut self,
        addr: SocketAddr,
        inbound_packet_sender: mpsc::Sender<InboundPacket>,
    ) -> Option<oneshot::Sender<Result<RemoteConnection<S, T>, TransportError>>> {
        use std::collections::btree_map::Entry;

        match self.states.entry(addr) {
            Entry::Occupied(mut entry) => {
                if matches!(entry.get(), ConnectionState::NatTraversal { .. }) {
                    let old = entry.insert(ConnectionState::Established {
                        inbound_packet_sender,
                        restart: None,
                    });
                    if let ConnectionState::NatTraversal { result_sender, .. } = old {
                        return Some(result_sender);
                    }
                }
                None
            }
            Entry::Vacant(_) => None,
        }
    }

    /// Fail NAT traversal - remove state and return result_sender for error reporting.
    fn fail_nat_traversal(
        &mut self,
        addr: &SocketAddr,
    ) -> Option<oneshot::Sender<Result<RemoteConnection<S, T>, TransportError>>> {
        if matches!(
            self.states.get(addr),
            Some(ConnectionState::NatTraversal { .. })
        ) {
            if let Some(ConnectionState::NatTraversal { result_sender, .. }) =
                self.states.remove(addr)
            {
                return Some(result_sender);
            }
        }
        None
    }

    /// Handle a `JoinError` (panic or cancellation) from a spawned NAT traversal
    /// task: remove `ConnectionState::NatTraversal` for `remote_addr` and notify
    /// the waiting caller immediately so the address is never stranded.
    fn handle_nat_task_join_error(&mut self, remote_addr: &SocketAddr, is_cancelled: bool) {
        let cause = if is_cancelled {
            "connection task cancelled"
        } else {
            "connection task panicked"
        };
        if let Some(result_sender) = self.fail_nat_traversal(remote_addr) {
            if result_sender
                .send(Err(TransportError::ConnectionEstablishmentFailure {
                    cause: cause.into(),
                }))
                .is_err()
            {
                tracing::debug!(
                    peer_addr = %remote_addr,
                    "NAT traversal caller already dropped before JoinError notification"
                );
            }
        }
    }

    /// Mark connection as closed. Only established connections enter the grace period.
    #[allow(
        clippy::collapsible_match,
        reason = "the suggested match guard would move `result_sender` out of the pattern"
    )]
    fn mark_closed(&mut self, addr: &SocketAddr) {
        match self.states.remove(addr) {
            Some(ConnectionState::Established {
                restart: Some(restart),
                ..
            }) => {
                // The old session is gone; its pending restart handshake
                // goes on as an ordinary handshake under the same `seq`.
                let now = self.time_source.now_nanos();
                self.states
                    .insert(*addr, restart.into_gateway_handshake(now));
                #[cfg(test)]
                restart_handoff_test_counts::add(*addr);
            }
            Some(ConnectionState::Established { restart: None, .. }) => {
                self.states.insert(
                    *addr,
                    ConnectionState::RecentlyClosed {
                        closed_at_nanos: self.time_source.now_nanos(),
                    },
                );
            }
            Some(ConnectionState::GatewayHandshake { seq, .. }) => {
                self.gw_pending.remove(&seq);
            }
            Some(ConnectionState::NatTraversal { result_sender, .. }) => {
                // Receiver may have timed out; log but don't fail
                if result_sender
                    .send(Err(TransportError::ConnectionClosed(*addr)))
                    .is_err()
                {
                    tracing::debug!(peer_addr = %addr, "NAT traversal result receiver already dropped");
                }
            }
            _ => {}
        }
    }

    /// Remove a `RecentlyClosed` entry so the address can start a new handshake.
    fn remove_recently_closed(&mut self, addr: &SocketAddr) {
        if matches!(
            self.states.get(addr),
            Some(ConnectionState::RecentlyClosed { .. })
        ) {
            self.states.remove(addr);
        }
    }

    /// Remove established connection and return the packet sender (for detection purposes).
    fn remove_established(&mut self, addr: &SocketAddr) -> Option<mpsc::Sender<InboundPacket>> {
        if matches!(
            self.states.get(addr),
            Some(ConnectionState::Established { .. })
        ) {
            if let Some(ConnectionState::Established {
                inbound_packet_sender,
                restart,
            }) = self.states.remove(addr)
            {
                if let Some(restart) = restart {
                    self.gw_pending.remove(&restart.seq);
                    if let Some(abort) = restart.abort {
                        abort.abort();
                    }
                }
                return Some(inbound_packet_sender);
            }
        }
        None
    }

    /// Check if address is rate limited for asymmetric decryption.
    fn is_rate_limited(&self, addr: &SocketAddr) -> bool {
        let now = self.time_source.now_nanos();
        self.last_asym_attempt.get(addr).is_some_and(|last_nanos| {
            now.saturating_sub(*last_nanos) < ASYM_DECRYPTION_RATE_LIMIT.as_nanos() as u64
        })
    }

    /// Record an asymmetric decryption attempt for rate limiting.
    fn record_asym_attempt(&mut self, addr: SocketAddr) {
        let now = self.time_source.now_nanos();
        self.last_asym_attempt.insert(addr, now);
    }

    /// Clear rate limit tracking for an address.
    fn clear_rate_limit(&mut self, addr: &SocketAddr) {
        self.last_asym_attempt.remove(addr);
    }

    /// Remove stale closed connections from the same IP.
    fn remove_stale_from_ip(&mut self, new_addr: SocketAddr) {
        // Range scan over this IP's entries only: this runs for every
        // datagram from an unknown address, so it must not visit every
        // connection.
        let (low, high) = ip_bounds(new_addr.ip());
        let stale_addrs: Vec<_> = self
            .states
            .range(low..=high)
            .filter_map(|(addr, state)| {
                if *addr != new_addr {
                    if let ConnectionState::Established {
                        inbound_packet_sender,
                        restart: None,
                    } = state
                    {
                        if inbound_packet_sender.is_closed() {
                            return Some(*addr);
                        }
                    }
                }
                None
            })
            .collect();

        for stale_addr in stale_addrs {
            self.states.remove(&stale_addr);
            self.last_asym_attempt.remove(&stale_addr);
            tracing::debug!(
                stale_peer_addr = %stale_addr,
                new_peer_addr = %new_addr,
                "Removed stale closed connection from same IP"
            );
        }
    }

    /// Clean up expired RecentlyClosed states and rate limit entries, and
    /// move Established states whose connection has ended to RecentlyClosed.
    ///
    /// An `Established` entry is only replaced when the same address sends
    /// again, so one whose `PeerConnection` is gone (receiver dropped, sender
    /// closed) would otherwise hold its inbound channel buffer until process
    /// exit. Replacing it with `RecentlyClosed` frees the buffer at once, keeps
    /// the drain window for late packets of the old session (as `mark_closed`
    /// does), and the next sweep removes the entry.
    fn cleanup_expired(&mut self) {
        let now = self.time_source.now_nanos();

        self.states.retain(|_, state| match state {
            ConnectionState::RecentlyClosed { closed_at_nanos } => {
                now.saturating_sub(*closed_at_nanos) < RECENTLY_CLOSED_DURATION.as_nanos() as u64
            }
            ConnectionState::Established {
                inbound_packet_sender,
                restart,
            } => {
                if inbound_packet_sender.is_closed() {
                    // As in `mark_closed`: a pending restart handshake goes
                    // on as an ordinary handshake.
                    *state = match restart.take() {
                        Some(restart) => restart.into_gateway_handshake(now),
                        None => ConnectionState::RecentlyClosed {
                            closed_at_nanos: now,
                        },
                    };
                }
                true
            }
            ConnectionState::GatewayHandshake { .. } | ConnectionState::NatTraversal { .. } => true,
        });

        self.last_asym_attempt.retain(|_, last_attempt_nanos| {
            now.saturating_sub(*last_attempt_nanos) < ASYM_DECRYPTION_RATE_LIMIT.as_nanos() as u64
        });
        let count_window = GW_INTRO_COUNT_WINDOW.as_nanos() as u64;
        let expired: Vec<IntroGroup> = self
            .intro_counts
            .iter()
            .filter(|(_, c)| now.saturating_sub(c.window_start_nanos) >= count_window)
            .map(|(group, _)| *group)
            .collect();
        for group in expired {
            self.intro_counts.pop(&group);
        }
        // Index entries whose handshake ended by a path that did not remove
        // them (none today) would otherwise only go when met as the oldest.
        let states = &self.states;
        self.gw_pending.retain(|seq, addr| {
            states.get(addr).and_then(ConnectionState::handshake_seq) == Some(*seq)
        });
    }
}

/// Rate limiter for gateway connection acceptance after restart.
///
/// Removed in phase D with the UDP path; native admission has its own ramp
/// (`super::ramp`).
///
/// Prevents thundering herd when a gateway restarts and all peers reconnect
/// simultaneously. Uses a 1-second tumbling window to count accepted connections
/// and compares against a rate that ramps up over time since gateway start.
struct GatewayConnectionRateLimiter<T: TimeSource> {
    /// Real-clock timestamp (`time_source`) captured when the gateway started listening.
    real_start_nanos: u64,
    /// Simulation `VirtualTime` timestamp at gateway start, when a sim override clock is present.
    virtual_start_nanos: Option<u64>,
    /// Start of the current 1-second window, in effective-elapsed nanos
    /// (see [`Self::effective_elapsed_nanos`]).
    window_start_effective_nanos: u64,
    /// Number of connections accepted in the current window.
    window_count: u64,
    time_source: T,
    /// Simulation override clock. See [`Self::effective_elapsed_nanos`] for why the
    /// admission ramp uses `max(real_elapsed, virtual_elapsed)` rather than either clock alone.
    ///
    /// `Some` only in simulation (a `VirtualTime` is registered for this socket's
    /// network — note `VirtualTime is now always enabled` for SimNetworks). `None` in
    /// production, where the real `time_source` is the only and correct admission clock.
    virtual_clock: Option<VirtualTime>,
}

impl<T: TimeSource> GatewayConnectionRateLimiter<T> {
    fn new(time_source: T, virtual_clock: Option<VirtualTime>) -> Self {
        let real_start_nanos = time_source.now_nanos();
        let virtual_start_nanos = virtual_clock.as_ref().map(|v| v.now_nanos());
        Self {
            real_start_nanos,
            virtual_start_nanos,
            window_start_effective_nanos: 0,
            window_count: 0,
            time_source,
            virtual_clock,
        }
    }

    /// Nanoseconds of *simulation progress* since gateway start, defined as
    /// `max(real_elapsed, virtual_elapsed)`.
    ///
    /// The admission ramp (5/s for 30s, 20/s to 2min, then unlimited) must advance with
    /// whatever clock the simulation is actually progressing on, and the two SimNetwork
    /// execution modes use different clocks:
    /// - **Virtual-time-driven** (e.g. `test_thundering_herd_connect_storm` advances
    ///   `VirtualTime` explicitly while spending only ~10ms real per 100ms virtual): the
    ///   ramp must follow the virtual clock or it never progresses, leaving admission
    ///   pinned at the throttled initial rate and nondeterministic in real-scheduler order
    ///   (the root cause of that test's flakiness).
    /// - **Real-time-driven** (the virtual clock is not advanced): the ramp must follow the
    ///   real clock or the 1-second window never resets and the gateway permanently blocks
    ///   new peers after the first burst, so the network never forms.
    ///
    /// `max()` advances at least as fast as either clock alone, so it is correct for both
    /// modes and is **never more restrictive than the pre-existing real-clock behavior**
    /// (it can only let the ramp complete sooner, never later). Both elapsed terms are
    /// monotonic, so their max is monotonic. In production `virtual_clock` is `None`, so
    /// this is exactly real-clock elapsed and behavior is unchanged.
    fn effective_elapsed_nanos(&self) -> u64 {
        let real_elapsed = self
            .time_source
            .now_nanos()
            .saturating_sub(self.real_start_nanos);
        let virtual_elapsed = match (&self.virtual_clock, self.virtual_start_nanos) {
            (Some(virtual_time), Some(start)) => virtual_time.now_nanos().saturating_sub(start),
            _ => 0,
        };
        real_elapsed.max(virtual_elapsed)
    }

    /// Returns the maximum connections/second allowed based on time since gateway start.
    fn current_rate_limit(&self) -> Option<u64> {
        gw_ramp_rate(self.effective_elapsed_nanos())
    }

    /// The current ramp window as (its start, slots it holds), starting a new
    /// one when a second has passed; `None` in the unlimited phase.
    fn window(&mut self) -> Option<(u64, u64)> {
        let max_rate = self.current_rate_limit()?;
        let now = self.effective_elapsed_nanos();
        let window_elapsed = now.saturating_sub(self.window_start_effective_nanos);

        // Reset window every second
        if window_elapsed >= Duration::from_secs(1).as_nanos() as u64 {
            self.window_start_effective_nanos = now;
            self.window_count = 0;
        }
        Some((self.window_start_effective_nanos, max_rate))
    }

    /// Check if a new connection should be accepted. Returns true if allowed.
    #[cfg(test)]
    fn try_accept(&mut self) -> bool {
        let window = self.window();
        self.accept_in(window)
    }

    /// Whether `window`, as returned by [`Self::window`] for this intro, has
    /// no slot left. Takes nothing; [`Self::accept_in`] takes the slot.
    fn is_full(&self, window: Option<(u64, u64)>) -> bool {
        window.is_some_and(|(_, max_rate)| self.window_count >= max_rate)
    }

    /// Take a slot in `window`, as returned by [`Self::window`] for this
    /// intro, without starting a new window: an intro checked against one
    /// window is admitted or refused in that window.
    fn accept_in(&mut self, window: Option<(u64, u64)>) -> bool {
        let Some((_, max_rate)) = window else {
            return true; // Unlimited phase
        };
        if self.window_count < max_rate {
            self.window_count += 1;
            true
        } else {
            false
        }
    }
}

#[cfg(any(test, feature = "bench"))]
impl<S, T: TimeSource> Drop for UdpPacketsListener<S, T> {
    fn drop(&mut self) {
        tracing::info!(%self.this_addr, "Dropping UdpPacketsListener");
    }
}

/// The amount of times to retry NAT traversal before giving up. It should be sufficient
/// so we give peers enough time for the other party to start the connection on its end.
#[cfg(not(any(test, feature = "bench")))]
pub(super) const NAT_TRAVERSAL_MAX_ATTEMPTS: usize = 40;
#[cfg(any(test, feature = "bench"))]
pub(super) const NAT_TRAVERSAL_MAX_ATTEMPTS: usize = 10;

/// How long an outbound hole punch keeps sending before it gives up, whatever
/// the attempt count. Both sides of a CONNECT punch for this long, so it is
/// also the window in which the joiner must start dialling an acceptor.
pub(crate) const NAT_TRAVERSAL_DEADLINE: Duration = Duration::from_secs(3);

/// Packet id of a connection's first data packet. Id 0
/// ([`SymmetricMessage::FIRST_PACKET_ID`]) is the handshake's success acks'
/// id, and a remote answers every success ack it receives on an established
/// connection with a receipt for id 0 (`receipt_policy`), including a resend
/// of the handshake ack that crossed our completion on the wire. If our first
/// data packet were id 0 too, that receipt would be credited to it: a false
/// RTT sample, and the packet released as delivered, so never retransmitted
/// if it was lost.
///
/// Only the sender changes. A receiver gives ids no meaning beyond identity
/// (exact-id dedup for `RETAIN_TIME`, receipts by id) and already sees gaps,
/// since untracked packets also take ids, so a peer on any release reads a
/// connection that starts at 1. A remote that still starts at 0 is
/// unaffected on our side: we ack its packets as before.
pub(super) const FIRST_DATA_PACKET_ID: super::PacketId = SymmetricMessage::FIRST_PACKET_ID + 1;

/// The id counter for a new connection's data packets.
pub(super) fn data_packet_ids() -> Arc<AtomicU32> {
    Arc::new(AtomicU32::new(FIRST_DATA_PACKET_ID))
}

impl<S: Socket, T: TimeSource> UdpPacketsListener<S, T> {
    #[tracing::instrument(level = "debug", name = "transport_listener", fields(peer = %self.this_peer_keypair.public), skip_all)]
    async fn listen(mut self) -> TransportError {
        tracing::debug!(
            bind_addr = %self.this_addr,
            "Listening for packets"
        );
        let mut buf = [0u8; RECV_BUF_SIZE];
        let mut connection_tasks = FuturesUnordered::new();
        let mut gw_connection_tasks = FuturesUnordered::new();
        let mut outdated_peer = outdated_peer_table();
        let mut last_cleanup_nanos = self.time_source.now_nanos();
        let mut recv_errors = RecvErrorTracker::default();

        'outer: loop {
            // DST: Use deterministic_select! for fair but deterministic branch ordering
            crate::deterministic_select! {
                recv_result = self.socket_listener.recv_classified(&mut buf) => {
                    match recv_result {
                        // The socket received a datagram that is not for this
                        // listener (`DemuxSocket` counted it and dropped it or
                        // queued it for the QUIC ingress). It is still a
                        // successful read, so it is evidence the socket works.
                        Ok(SocketRead::Diverted) => {
                            recv_errors.on_success();
                            continue;
                        }
                        Ok(SocketRead::Datagram(size, remote_addr)) => {
                            recv_errors.on_success();
                            // Set for an intro from an address that recently sent
                            // an incompatible version, when it would reach the
                            // gateway intro path anyway (a gateway with no state, or
                            // only a closed one, at the address): it is bounded and
                            // decrypted once there. Any other such intro is decrypted
                            // here and, if compatible, routed as usual.
                            let mut outdated_intro = false;
                            if let Some(time_nanos) = outdated_peer.peek(&remote_addr) {
                                let now_nanos = self.time_source.now_nanos();
                                if now_nanos.saturating_sub(*time_nanos) < OUTDATED_PEER_EXPIRY.as_nanos() as u64 {
                                    let packet_data = PacketData::<_, RECV_BUF_SIZE>::from_buf(&buf[..size]);
                                    if !packet_data.is_intro_packet() {
                                        // A remote that only answers this node's dial sends
                                        // no intro, so its packets go to the traversal, and
                                        // then to the session, as from any other address. (A
                                        // dial that connects removes the entry, so the session
                                        // case is a safeguard.)
                                        if !matches!(
                                            self.connections.get_state(&remote_addr),
                                            Some(ConnectionState::NatTraversal { .. } | ConnectionState::Established { .. })
                                        ) {
                                            continue;
                                        }
                                    } else {
                                        if self.connections.is_rate_limited(&remote_addr) {
                                            continue;
                                        }
                                        self.connections.record_asym_attempt(remote_addr);
                                        let to_gateway_path = self.is_gateway
                                            && matches!(
                                                self.connections.get_state(&remote_addr),
                                                None | Some(ConnectionState::RecentlyClosed { .. })
                                            );
                                        if to_gateway_path {
                                            outdated_intro = true;
                                        } else {
                                            if !self.gw_decrypt_bucket.try_take() {
                                                self.count_gw_intro(GwIntroEvent::BucketDrop);
                                                continue;
                                            }
                                            let compatible = decrypt_intro(&self.this_peer_keypair.secret, packet_data.data())
                                                .is_some_and(|plain| intro_is_compatible(&plain));
                                            if !compatible {
                                                continue;
                                            }
                                            tracing::info!(peer_addr = %remote_addr, "Outdated peer upgraded. Allowing reconnection.");
                                            outdated_peer.pop(&remote_addr);
                                            self.connections.clear_rate_limit(&remote_addr);
                                        }
                                    }
                                } else {
                                    outdated_peer.pop(&remote_addr);
                                }
                            }
                            let packet_data = PacketData::from_buf(&buf[..size]);

                            tracing::trace!(
                                peer_addr = %remote_addr,
                                packet_size = size,
                                is_established = self.connections.is_established(&remote_addr),
                                has_gw_handshake = self.connections.has_gateway_handshake(&remote_addr),
                                has_nat_traversal = self.connections.has_nat_traversal(&remote_addr),
                                "Received packet from remote"
                            );

                            // Set when an intro on an established session goes on
                            // to the gateway intro path as a possible restart.
                            let mut gateway_restart = false;

                            // Route packet based on connection state
                            if let Some(state) = self.connections.get_state(&remote_addr) {
                                match state {
                                    ConnectionState::Established { .. } => {
                                        // The listener decides every intro for an
                                        // established address; none reaches the
                                        // session. A valid intro may mean the remote
                                        // restarted and is reconnecting (possibly
                                        // through the existing NAT hole), so it starts
                                        // a handshake, rate-limited to 1/sec per
                                        // IP:port. The session is kept until that
                                        // handshake completes with a packet under the
                                        // inbound key sent in its ack, and replaced
                                        // only then. A repeat of the pending
                                        // handshake's intro is answered with its ack;
                                        // a valid intro carrying a different key
                                        // replaces it.
                                        if packet_data.is_intro_packet() {
                                            // A gateway decides on the intro path
                                            // below, under the gateway intro bounds.
                                            let restart_intro = if self.is_gateway {
                                                gateway_restart = self.gateway_restart_candidate(remote_addr, &packet_data);
                                                None
                                            } else {
                                                self.restart_intro(remote_addr, &packet_data)
                                            };
                                            if let Some(intro) = restart_intro {
                                                tracing::info!(
                                                    peer_addr = %remote_addr,
                                                    "Detected possible peer restart (new intro on established connection). Starting a handshake; the session is kept until it completes."
                                                );
                                                if let Some(task) = self.accept_restarted_peer(intro, remote_addr) {
                                                    gw_connection_tasks.push(task);
                                                }
                                                continue;
                                            }
                                            if !gateway_restart {
                                                continue;
                                            }
                                        } else {
                                            match self.connections.try_send_established(&remote_addr, packet_data) {
                                                Ok(true) => continue,
                                                Ok(false) => {
                                                    // Channel full - track dropped packets
                                                    let dropped_count = self.dropped_packets.entry(remote_addr).or_insert(0);
                                                    *dropped_count += 1;
                                                    let now_nanos = self.time_source.now_nanos();
                                                    if now_nanos.saturating_sub(self.last_drop_warning_nanos) > Duration::from_secs(10).as_nanos() as u64 {
                                                        let total_dropped: u64 = self.dropped_packets.values().sum();
                                                        tracing::warn!(
                                                            total_dropped,
                                                            elapsed_secs = 10,
                                                            "Channel overflow: dropped packets (bandwidth limit may be too high or receiver too slow)"
                                                        );
                                                        for (addr, count) in &self.dropped_packets {
                                                            if *count > 100 {
                                                                tracing::warn!(
                                                                    peer_addr = %addr,
                                                                    dropped_count = count,
                                                                    "High packet drop rate for peer"
                                                                );
                                                            }
                                                        }
                                                        self.dropped_packets.clear();
                                                        self.last_drop_warning_nanos = now_nanos;
                                                    }
                                                    continue;
                                                }
                                                Err(()) => {
                                                    tracing::debug!(peer_addr = %remote_addr, "Connection closed");
                                                    continue;
                                                }
                                            }
                                        }
                                    }

                                    ConnectionState::GatewayHandshake { .. } => {
                                        if packet_data.is_intro_packet() {
                                            tracing::debug!(peer_addr = %remote_addr, "Ignoring duplicate intro during gateway handshake");
                                            continue;
                                        }
                                        match self.connections.try_send_gateway_handshake(&remote_addr, packet_data) {
                                            Ok(true) => continue,
                                            Ok(false) | Err(()) => {
                                                tracing::debug!(peer_addr = %remote_addr, "Gateway handshake channel busy/closed, dropping packet");
                                                continue;
                                            }
                                        }
                                    }

                                    ConnectionState::NatTraversal { .. } => {
                                        // Rate limit intro packets to prevent decryption storms
                                        // during NAT traversal handshake
                                        if packet_data.is_intro_packet() {
                                            if self.connections.is_rate_limited(&remote_addr) {
                                                tracing::trace!(peer_addr = %remote_addr, "Rate limiting NAT traversal intro packet");
                                                continue;
                                            }
                                            self.connections.record_asym_attempt(remote_addr);
                                        }
                                        match self.connections.try_send_nat_traversal(&remote_addr, packet_data) {
                                            Ok(TrySendNatTraversalOutcome::Sent) => continue,
                                            Ok(TrySendNatTraversalOutcome::Full) => {
                                                tracing::debug!(peer_addr = %remote_addr, "NAT traversal channel full, dropping packet (peer will retry)");
                                                continue;
                                            }
                                            Ok(TrySendNatTraversalOutcome::Closed) => {
                                                tracing::debug!(peer_addr = %remote_addr, "NAT traversal handshake task exited; dropping packet");
                                                continue;
                                            }
                                            Err(()) => {
                                                tracing::debug!(peer_addr = %remote_addr, "NAT traversal state missing");
                                                continue;
                                            }
                                        }
                                    }

                                    ConnectionState::RecentlyClosed { .. } => {
                                        let restart_intro = if self.is_gateway {
                                            None
                                        } else {
                                            self.restart_intro(remote_addr, &packet_data)
                                        };
                                        if let Some(intro) = restart_intro {
                                            // The peer restarted after the session ended
                                            // (the closed `Established` entry was swept to
                                            // here). Accept it exactly as when the old
                                            // session was still `Established`, so a
                                            // reconnect through the existing NAT hole keeps
                                            // working. Bounded: the entry is removed by the
                                            // first sweep after `RECENTLY_CLOSED_DURATION`
                                            // has passed (sweeps run every
                                            // `RATE_LIMIT_CLEANUP_INTERVAL`).
                                            // The 1/s slot `restart_intro` recorded is
                                            // kept (not cleared here or by
                                            // `accept_restarted_peer`), so a late copy
                                            // of this intro does not start a restart
                                            // on the new session.
                                            tracing::info!(
                                                peer_addr = %remote_addr,
                                                "Detected peer restart (new intro on recently closed connection). Resetting session."
                                            );
                                            self.connections.remove_recently_closed(&remote_addr);
                                            if let Some(task) = self.accept_restarted_peer(intro, remote_addr) {
                                                gw_connection_tasks.push(task);
                                            }
                                            continue;
                                        }
                                        if !packet_data.is_intro_packet() || !self.is_gateway {
                                            tracing::trace!(peer_addr = %remote_addr, "Dropping packet for recently closed connection");
                                            continue;
                                        }
                                        // Intro packet - fall through to gateway handler for reconnection
                                    }
                                }
                            }

                            // Gateway intro packet handling
                            if self.is_gateway {
                                if self.legacy_responder.is_some() && packet_data.is_intro_packet() {
                                    self.answer_legacy_intro(&packet_data, remote_addr);
                                    continue;
                                }
                                if self.connections.has_gateway_handshake(&remote_addr) {
                                    tracing::debug!(peer_addr = %remote_addr, "Gateway connection already in progress");
                                    continue;
                                }

                                // Clean up stale closed connections from same IP
                                self.connections.remove_stale_from_ip(remote_addr);

                                // Only intros long enough to start a handshake go on.
                                if !packet_data.is_intro_packet() || size < GW_MIN_INTRO_LEN {
                                    tracing::trace!(peer_addr = %remote_addr, "Dropping non-intro packet from unknown address");
                                    continue;
                                }
                                // A `RecentlyClosed` entry still draining: nothing is
                                // charged for an intro that cannot start a handshake.
                                if !gateway_restart && !self.connections.can_start_gateway_handshake(&remote_addr) {
                                    continue;
                                }
                                // During the restart ramp an intro arriving once the
                                // window's slots are taken is refused before it takes a
                                // decrypt token or is counted against its group, so
                                // intros the ramp would refuse anyway neither use the
                                // bucket nor demote their group. A slot is taken only
                                // once the intro has decrypted (`accept_in` below).
                                let ramp = self.gw_rate_limiter.window();
                                if self.gw_rate_limiter.is_full(ramp) {
                                    self.count_gw_intro(GwIntroEvent::RampWindowFull);
                                    tracing::trace!(peer_addr = %remote_addr, "Gateway intro deferred: ramp window full");
                                    continue;
                                }
                                // One group takes at most half of each window (at
                                // least one slot), so other groups keep the rest.
                                let group_full = ramp.is_some_and(|(start, slots)| {
                                    self.connections.ramp_slots_used(&remote_addr, start) >= (slots / 2).max(1)
                                });
                                if group_full {
                                    self.count_gw_intro(GwIntroEvent::RampGroupShare);
                                    tracing::trace!(peer_addr = %remote_addr, "Gateway intro deferred: group's ramp share used");
                                    continue;
                                }
                                // A group that has caused many decrypts is demoted, never
                                // refused: it may use the upper half of the bucket, and
                                // below that one token per second.
                                let demoted = self.connections.intro_demoted(&remote_addr);
                                let below_half = demoted && !self.gw_decrypt_bucket.at_least_half_full();
                                if below_half && !self.connections.demoted_token_due(&remote_addr) {
                                    self.count_gw_intro(GwIntroEvent::DemotionDenied);
                                    tracing::trace!(peer_addr = %remote_addr, "Gateway intro deferred: sender group demoted");
                                    continue;
                                }
                                // Global decrypt budget, not keyed by sender.
                                if !self.gw_decrypt_bucket.try_take() {
                                    self.count_gw_intro(GwIntroEvent::BucketDrop);
                                    tracing::trace!(peer_addr = %remote_addr, "Gateway intro decrypt budget used up");
                                    continue;
                                }
                                if below_half {
                                    self.connections.spend_demoted_token(remote_addr);
                                }
                                self.connections.charge_intro(remote_addr);
                                let Some(intro) = decrypt_intro(&self.this_peer_keypair.secret, packet_data.data()) else {
                                    tracing::debug!(peer_addr = %remote_addr, direction = "inbound", "Failed to decrypt intro packet");
                                    continue;
                                };
                                // A restart must carry a compatible version, or the
                                // working session is kept; an address recently
                                // refused for its version stays refused until it sends
                                // a compatible one.
                                if (gateway_restart || outdated_intro) && !intro_is_compatible(&intro) {
                                    continue;
                                }
                                // A repeat of a pending restart's intro is answered
                                // by that handshake; it takes no ramp slot or key.
                                if gateway_restart && self.answer_repeated_restart_intro(&intro, remote_addr) {
                                    continue;
                                }
                                // A different intro, once the pending restart has been
                                // answered, is dropped: that handshake is not replaced,
                                // so this one would take a ramp slot and a key for
                                // nothing.
                                if gateway_restart && self.connections.restart_answered(&remote_addr) {
                                    continue;
                                }
                                let Some(intro_key) = intro_outbound_key(&intro) else {
                                    continue;
                                };
                                if outdated_intro {
                                    tracing::info!(peer_addr = %remote_addr, "Outdated peer upgraded. Allowing reconnection.");
                                    outdated_peer.pop(&remote_addr);
                                    self.connections.clear_rate_limit(&remote_addr);
                                }

                                // Bound handshakes in progress by evicting the oldest.
                                // Decided before the ramp and carried out only once the
                                // ramp admits.
                                let admission = self.connections.gateway_admission_for(&remote_addr);
                                if admission == GatewayAdmission::Refuse {
                                    tracing::debug!(peer_addr = %remote_addr, "Gateway intro dropped: every pending handshake is an answered restart");
                                    continue;
                                }

                                // Global rate limit: prevent thundering herd after gateway restart.
                                // Gradually ramps up connection acceptance rate over 2 minutes.
                                // Safe to drop: peers send multiple intro packets per attempt
                                // and retry via initial_join_procedure's loop with jitter.
                                if !self.gw_rate_limiter.accept_in(ramp) {
                                    self.count_gw_intro(GwIntroEvent::RampRefusedAfterDecrypt);
                                    tracing::trace!(
                                        peer_addr = %remote_addr,
                                        max_rate = ?self.gw_rate_limiter.current_rate_limit(),
                                        "Deferring connection: gateway ramp-up rate limit"
                                    );
                                    continue;
                                }
                                if let Some((start, _)) = ramp {
                                    self.connections.take_ramp_slot(remote_addr, start);
                                    #[cfg(test)]
                                    intro_cost_test_counts::add_ramp_slot(remote_addr);
                                }
                                let Some(inbound_key_bytes) = self.accepted_keys.next() else {
                                    self.count_gw_intro(GwIntroEvent::NoSessionKey);
                                    tracing::debug!(peer_addr = %remote_addr, "Gateway intro dropped: no session key available");
                                    continue;
                                };
                                #[cfg(test)]
                                intro_cost_test_counts::add_key(remote_addr);

                                if gateway_restart {
                                    tracing::info!(
                                        peer_addr = %remote_addr,
                                        "Detected possible peer restart (new intro on established connection). Starting a handshake; the session is kept until it completes."
                                    );
                                }
                                // A late or duplicated copy of this intro, arriving once
                                // the session is up, is dropped for the next second
                                // instead of starting a restart handshake.
                                self.connections.record_asym_attempt(remote_addr);
                                if let GatewayAdmission::EvictOldest(oldest) = admission {
                                    self.count_gw_intro(GwIntroEvent::Eviction);
                                    tracing::debug!(
                                        peer_addr = %remote_addr,
                                        evicted = %oldest,
                                        "Evicting the oldest pending gateway handshake to admit a new one"
                                    );
                                    self.connections.evict_gateway_handshake(&oldest);
                                }
                                let (gw_ongoing_connection, packets_sender) = self.gateway_connection(intro, remote_addr, inbound_key_bytes);
                                let task = GlobalExecutor::spawn(gw_ongoing_connection
                                    .instrument(tracing::span!(tracing::Level::DEBUG, "gateway_connection"))
                                    .map_err(move |error| {
                                        tracing::debug!(peer_addr = %remote_addr, error = %error, "Gateway connection error");
                                        (error, remote_addr)
                                    }));
                                // `start_restart_handshake` and `start_gateway_handshake`
                                // are the authority on whether the address can take a
                                // handshake. The checks above, including the one for an
                                // answered restart, are made before a ramp slot or key
                                // is taken, so a refusal here is not expected.
                                let started = if gateway_restart {
                                    self.connections.start_restart_handshake(remote_addr, packets_sender, Some(task.abort_handle()), inbound_key_bytes, intro_key)
                                } else {
                                    self.connections.start_gateway_handshake(remote_addr, packets_sender, Some(task.abort_handle()))
                                };
                                let Some(seq) = started else {
                                    task.abort();
                                    continue;
                                };
                                gw_connection_tasks.push(tag_gateway_task(task, seq));
                                continue;
                            } else {
                                if packet_data.is_intro_packet() {
                                    self.count_stray_intro(remote_addr);
                                }
                                // Non-gateway peers: wait for the normal peer handshake flow.
                                tracing::trace!(
                                    peer_addr = %remote_addr,
                                    "Ignoring unknown packet (not an intro, no active connection)"
                                );
                                continue;
                            }
                        }
                        Err(e) => {
                            // Ending this task force-exits the node, so only an
                            // error that means the socket itself is unusable may
                            // do it. Any other error drops this read and the loop
                            // carries on. See `recv_errors` for the classification.
                            let verdict = recv_errors.on_error(&e, self.time_source.now_nanos());
                            let suppressed = match verdict.log {
                                RecvErrorLog::Emit { suppressed } => Some(suppressed),
                                RecvErrorLog::Suppress => None,
                            };
                            match verdict.action {
                                RecvErrorAction::Exit => {
                                    tracing::error!(
                                        error = ?e,
                                        error_kind = ?e.kind(),
                                        os_error = ?e.raw_os_error(),
                                        class = ?verdict.class,
                                        suppressed_since_last_log = suppressed.unwrap_or(0),
                                        bind_addr = %self.this_addr,
                                        "Fatal UDP recv_from error, listen task exiting"
                                    );
                                    return e.into();
                                }
                                RecvErrorAction::Continue { pause } => {
                                    if let Some(suppressed) = suppressed {
                                        tracing::warn!(
                                            error = ?e,
                                            error_kind = ?e.kind(),
                                            os_error = ?e.raw_os_error(),
                                            class = ?verdict.class,
                                            suppressed_since_last_log = suppressed,
                                            "UDP recv_from error, dropping the read and continuing"
                                        );
                                    }
                                    match pause {
                                        RecvErrorPause::None => {}
                                        RecvErrorPause::Yield => tokio::task::yield_now().await,
                                        RecvErrorPause::Sleep(d) => self.time_source.sleep(d).await,
                                    }
                                    continue;
                                }
                            }
                        }
                    }
                },
                // Handle completed gateway connection handshakes
                gw_connection_handshake = gw_connection_tasks.next(), if !gw_connection_tasks.is_empty() => {
                    let Some((seq, res)): GwOngoingConnectionResult<S, T> = gw_connection_handshake else {
                        unreachable!("gw_connection_tasks.next() should only return None if empty, which is guarded");
                    };
                    // Issue #2725: Handle JoinError properly - tasks can be cancelled during
                    // shutdown or cleanup, not just panic. Cancellation is expected behavior
                    // and should not crash the handler.
                    let task_result = match res {
                        Ok(inner) => inner,
                        Err(join_error) => {
                            if join_error.is_cancelled() {
                                tracing::debug!(
                                    direction = "inbound",
                                    "Gateway connection task was cancelled"
                                );
                            } else {
                                // Task panicked - log but don't propagate to avoid crashing handler
                                tracing::error!(
                                    direction = "inbound",
                                    "Gateway connection task panicked: {join_error}"
                                );
                            }
                            // An evicted (cancelled) handshake is already gone; a
                            // panicked one would otherwise hold its address until
                            // evicted.
                            if let Some(addr) = self.connections.gateway_handshake_addr(seq) {
                                self.connections.fail_gateway_handshake(&addr, seq);
                            }
                            continue;
                        }
                    };
                    match task_result {
                        // Successful gateway connection. The success ack is
                        // not kept pending on the connection: our inbound key
                        // is new for each handshake, so completing under it
                        // shows the joiner received the ack.
                        // Tracking the ack at id 0 made it collide with the
                        // first data packet (see `FIRST_DATA_PACKET_ID`).
                        Ok((outbound_remote_conn, inbound_remote_connection)) => {
                            let remote_addr = outbound_remote_conn.remote_addr;
                            // Reserve a notifier slot before transitioning state to Established:
                            // blocking on `.send().await` here stalls the entire UDP/QUIC
                            // listener loop, and completing state before checking capacity
                            // would leave a zombie Established/RecentlyClosed entry and spawn
                            // and drop a QUIC upgrade driver on Full.
                            match self.new_connection_notifier.try_reserve() {
                                Ok(permit) => {
                                    let inbound_packet_sender = inbound_remote_connection
                                        .into_session_sender(&self.time_source, remote_addr);
                                    if self.connections.complete_gateway_handshake(
                                        remote_addr,
                                        seq,
                                        inbound_packet_sender,
                                    ) {
                                        // `join_versions` (#5940): count the join here, where
                                        // the joiner has proved it holds the session key, never
                                        // at intro receipt (an intro is spoofable). Gateways
                                        // only: a non-gateway also completes this handshake when
                                        // it accepts a restarted peer's intro.
                                        if self.is_gateway {
                                            super::join_versions::record_gateway_join(
                                                self.this_addr,
                                                super::join_versions::JoinTransport::LegacyIntro,
                                                outbound_remote_conn.remote_protoc_version,
                                            );
                                        }
                                        permit.send(
                                            PeerConnection::new(outbound_remote_conn)
                                                .with_upgrade_site(&self.upgrade_site),
                                        );
                                    } else {
                                        tracing::debug!(
                                            peer_addr = %remote_addr,
                                            "Connection state changed during handshake"
                                        );
                                    }
                                }
                                Err(mpsc::error::TrySendError::Full(())) => {
                                    self.connections.fail_gateway_handshake(&remote_addr, seq);
                                    tracing::warn!(
                                        peer_addr = %remote_addr,
                                        "Inbound connection notifier queue full; dropping completed gateway handshake"
                                    );
                                }
                                Err(mpsc::error::TrySendError::Closed(())) => {
                                    self.connections.fail_gateway_handshake(&remote_addr, seq);
                                    tracing::error!(
                                        peer_addr = %remote_addr,
                                        "Failed to notify new gateway connection"
                                    );
                                    break 'outer TransportError::ConnectionClosed(self.this_addr);
                                }
                            }
                        }
                        // Failed gateway connection
                        Err((error, remote_addr)) => {
                            tracing::info!(error = %error, peer_addr = %remote_addr, "Failed to establish gateway connection");
                            if matches!(
                                error,
                                TransportError::ProtocolVersionMismatch { .. }
                                    | TransportError::PeerVersionOutdated { .. }
                            ) && self.connections.gateway_handshake_addr(seq) == Some(remote_addr)
                            {
                                // Only the handshake that still holds the address may
                                // mark it outdated, not an evicted one's late result.
                                outdated_peer.put(remote_addr, self.time_source.now_nanos());
                            }
                            self.connections.fail_gateway_handshake(&remote_addr, seq);
                        }
                    }
                },
                // Handle completed NAT traversal handshakes
                connection_handshake = connection_tasks.next(), if !connection_tasks.is_empty() => {
                    let Some((remote_addr, res)): OngoingConnectionResult<S, T> = connection_handshake else {
                        unreachable!("connection_tasks.next() should only return None if empty, which is guarded");
                    };
                    // Issue #2725: Handle JoinError properly - tasks can be cancelled during
                    // shutdown or cleanup, not just panic. Cancellation is expected behavior
                    // and should not crash the handler.
                    let task_result = match res {
                        Ok(inner) => inner,
                        Err(join_error) => {
                            let cancelled = join_error.is_cancelled();
                            if cancelled {
                                tracing::debug!(
                                    peer_addr = %remote_addr,
                                    direction = "outbound",
                                    "Connection task was cancelled"
                                );
                            } else {
                                // Task panicked - log but don't propagate to avoid crashing handler
                                tracing::error!(
                                    peer_addr = %remote_addr,
                                    direction = "outbound",
                                    "Connection task panicked: {join_error}"
                                );
                            }
                            self.connections
                                .handle_nat_task_join_error(&remote_addr, cancelled);
                            continue;
                        }
                    };
                    match task_result {
                        // Successful NAT traversal
                        Ok((outbound_remote_conn, inbound_remote_connection, origin)) => {
                            let remote_addr = outbound_remote_conn.remote_addr;

                            let inbound_packet_sender = inbound_remote_connection
                                .into_session_sender(&self.time_source, remote_addr);

                            // Atomic transition: NatTraversal -> Established
                            if let Some(result_sender) = self
                                .connections
                                .complete_nat_traversal(remote_addr, inbound_packet_sender)
                            {
                                if result_sender.send(Ok(outbound_remote_conn)).is_err() {
                                    // Caller timed out or dropped the pending
                                    // connect while traversal was in flight; do
                                    // not leave a dead `Established` entry or
                                    // falsely count an established traversal.
                                    self.connections.remove_established(&remote_addr);
                                    tracing::debug!(peer_addr = %remote_addr, "NAT traversal result receiver already dropped; removed unclaimed connection");
                                } else {
                                    // The remote completed a handshake with this node,
                                    // so it no longer counts as outdated.
                                    outdated_peer.pop(&remote_addr);
                                    tracing::info!(peer_addr = %remote_addr, "NAT traversal connection established");
                                    crate::transport::TRANSPORT_METRICS
                                        .record_nat_traversal_established(remote_addr, origin);
                                }
                            } else {
                                tracing::debug!(peer_addr = %remote_addr, "Connection state changed during NAT traversal");
                            }
                        }
                        // Failed NAT traversal
                        Err((error, remote_addr, observed, origin)) => {
                            let flags = observed.flags();
                            let kind = classify_nat_failure(&error, flags);
                            type O = NatAttemptObservation;
                            let seen = crate::transport::metrics::NatAttemptSeen {
                                received_any: flags & O::RECEIVED != 0,
                                decrypted_any: flags & O::DECRYPTED != 0,
                                deadline_reached: flags & O::DEADLINE != 0,
                            };
                            crate::transport::TRANSPORT_METRICS.record_nat_failure(
                                remote_addr,
                                kind,
                                seen,
                                origin,
                            );
                            self.recent_traversal_failures.record_failure(
                                remote_addr,
                                kind,
                                self.time_source.now_nanos(),
                                &crate::transport::TRANSPORT_METRICS,
                            );
                            match &error {
                                TransportError::ProtocolVersionMismatch { .. }
                                | TransportError::PeerVersionOutdated { .. } => {
                                    tracing::warn!(%error);
                                    crate::transport::TRANSPORT_METRICS
                                        .record_nat_traversal_failed_version();
                                }
                                TransportError::ChannelClosed | TransportError::ConnectionClosed(_) | TransportError::ConnectionEstablishmentFailure { .. } | TransportError::Udp(UdpError(UdpErrorKind::SendFailed(..))) | TransportError::OutboundStreamFailed(_) | TransportError::OutboundStreamInvalidLength(..) | TransportError::SendQueueFull(_) | TransportError::ConnectQueueFull(_) | TransportError::Udp(UdpError(UdpErrorKind::IO(_))) | TransportError::Other(_) | TransportError::Udp(UdpError(UdpErrorKind::PubKeyDecryptionError(_))) | TransportError::Udp(UdpError(UdpErrorKind::Serialization(_))) | TransportError::Quic(_) => {
                                    tracing::error!(error = %error, peer_addr = %remote_addr, "Failed NAT traversal");
                                    crate::transport::TRANSPORT_METRICS
                                        .record_nat_traversal_failed_error();
                                }
                            }
                            if let Some(result_sender) = self.connections.fail_nat_traversal(&remote_addr) {
                                if result_sender.send(Err(error)).is_err() {
                                    tracing::debug!(peer_addr = %remote_addr, "NAT traversal failure result receiver already dropped");
                                }
                            }
                        }
                    }
                },
                // Handle new connection requests
                connection_event = self.connection_handler.recv() => {
                    let Some((remote_addr, event)) = connection_event else {
                        // This fires both during graceful shutdown (event loop exits,
                        // drops senders) and unexpected sender drops. Use warn! since
                        // graceful shutdown is the common case.
                        tracing::warn!(
                            bind_addr = %self.this_addr,
                            "Connection handler channel closed — listen task exiting. \
                             This is expected during graceful shutdown."
                        );
                        return TransportError::ConnectionClosed(self.this_addr);
                    };
                    tracing::debug!(peer_addr = %remote_addr, "Received connection event");
                    let ConnectionEvent::ConnectionStart { remote_public_key, open_connection, origin } = event;

                    // Caller already timed out or dropped the pending connect
                    // while this request waited in `send_queue`. Skip starting
                    // an orphaned NAT traversal that would emit packets and
                    // block retries via `has_nat_traversal`.
                    if open_connection.is_closed() {
                        tracing::debug!(
                            peer_addr = %remote_addr,
                            "Dropping cancelled outbound connect request before NAT traversal"
                        );
                        continue;
                    }

                    // Check for existing NAT traversal in progress
                    if self.connections.has_nat_traversal(&remote_addr) {
                        tracing::debug!(peer_addr = %remote_addr, "NAT traversal already in progress");
                        if open_connection.send(Err(TransportError::ConnectionEstablishmentFailure {
                            cause: "connection attempt already in progress".into(),
                        })).is_err() {
                            tracing::debug!(peer_addr = %remote_addr, "duplicate NAT traversal notification receiver already dropped");
                        }
                        continue;
                    }

                    tracing::info!(peer_addr = %remote_addr, "Starting NAT traversal");
                    let (ongoing_connection, packets_sender, nat_observation) = self.traverse_nat(remote_addr, remote_public_key.clone());

                    if !self.connections.start_nat_traversal(remote_addr, packets_sender, open_connection) {
                        // Rejected AFTER the `has_nat_traversal` guard above: a
                        // gateway handshake is in progress, or the peer is in its
                        // recently-closed grace period. No task is spawned and no
                        // established/failed outcome will fire, so counting this
                        // as an attempt would inflate the `nat_traversal_attempts`
                        // denominator and skew the hole-punch success rate.
                        continue;
                    }

                    // Admitted: a traversal task is now spawned. Count the
                    // attempt here (note: if the caller drops its receiver
                    // while traversal is in flight and traversal succeeds, the
                    // unclaimed connection is removed without recording
                    // `nat_traversal_established`).
                    crate::transport::TRANSPORT_METRICS.record_nat_traversal_attempt(remote_addr, origin);

                    let task = GlobalExecutor::spawn(ongoing_connection
                        .map_ok(move |(conn, inbound)| (conn, inbound, origin))
                        .map_err(move |err| (err, remote_addr, nat_observation, origin))
                        .instrument(span!(tracing::Level::DEBUG, "traverse_nat"))
                    );
                    connection_tasks.push(tag_nat_task(task, remote_addr));
                },
                _ = async {}, if {
                    let now_nanos = self.time_source.now_nanos();
                    now_nanos.saturating_sub(last_cleanup_nanos) >= RATE_LIMIT_CLEANUP_INTERVAL.as_nanos() as u64
                } => {
                    self.connections.cleanup_expired();
                    let now_nanos = self.time_source.now_nanos();
                    self.recent_traversal_failures.prune(now_nanos);
                    last_cleanup_nanos = now_nanos;

                    let outdated_cutoff = now_nanos.saturating_sub(OUTDATED_PEER_EXPIRY.as_nanos() as u64);
                    let expired: Vec<SocketAddr> = outdated_peer
                        .iter()
                        .filter(|(_, timestamp)| **timestamp <= outdated_cutoff)
                        .map(|(addr, _)| *addr)
                        .collect();
                    for addr in expired {
                        outdated_peer.pop(&addr);
                    }
                }
            }
        }
    }

    /// Non-gateway: the plaintext of `packet_data` if it is a valid,
    /// compatible intro from a peer we hold (or just held) a session with,
    /// which means the peer may have restarted and be reconnecting, possibly
    /// through an existing NAT hole. Rate-limited to one asymmetric decryption
    /// per second per `IP:port`. A gateway decides this on its intro path
    /// instead (see [`Self::gateway_restart_candidate`]).
    fn restart_intro(
        &mut self,
        remote_addr: SocketAddr,
        packet_data: &PacketData<UnknownEncryption>,
    ) -> Option<Vec<u8>> {
        if !packet_data.is_intro_packet() || self.connections.is_rate_limited(&remote_addr) {
            return None;
        }
        self.connections.record_asym_attempt(remote_addr);
        let plain = decrypt_intro(&self.this_peer_keypair.secret, packet_data.data())?;
        intro_is_compatible(&plain).then_some(plain)
    }

    /// Gateway: whether an intro on an established session may go on to the
    /// gateway intro path as a possible restart. Rate-limited to one per
    /// second per `IP:port`; the intro path then applies the global bounds,
    /// decrypts once, and, if it admits the intro, starts a restart handshake
    /// beside the session. The session is replaced only when that handshake
    /// completes.
    fn gateway_restart_candidate(
        &mut self,
        remote_addr: SocketAddr,
        packet_data: &PacketData<UnknownEncryption>,
    ) -> bool {
        if !packet_data.is_intro_packet()
            || packet_data.size < GW_MIN_INTRO_LEN
            || self.connections.is_rate_limited(&remote_addr)
        {
            return false;
        }
        self.connections.record_asym_attempt(remote_addr);
        true
    }

    /// If `intro` repeats the intro that started the restart handshake
    /// pending at `remote_addr` (a joiner resends one intro, unchanged, until
    /// it hears an answer), send that handshake's ack again and return true.
    /// The handshake is kept, so whichever of its acks reaches the remote
    /// first completes it. The ack is sent from its own task, so the listener
    /// loop never waits on the socket; the caller has already applied the
    /// address's 1/s limit.
    fn answer_repeated_restart_intro(&mut self, intro: &[u8], remote_addr: SocketAddr) -> bool {
        let Some(intro_key) = intro_outbound_key(intro) else {
            return false;
        };
        let Some(inbound_key_bytes) = self
            .connections
            .repeated_restart_intro(&remote_addr, &intro_key)
        else {
            return false;
        };
        let remote_protoc_version = intro
            .get(..PROTOC_VERSION.len())
            .and_then(|v| <[u8; 8]>::try_from(v).ok())
            .and_then(|v| version_cmp::is_compatible(&PROTOC_VERSION, &v).ok())
            .map(|info| info.version);
        let outbound_key = Aes128Gcm::new(&intro_key.into());
        let ack = match build_success_ack(
            &outbound_key,
            inbound_key_bytes,
            remote_addr,
            remote_protoc_version,
            self.ack_version_floor(),
            self.advertised_version,
        ) {
            Ok(ack) => ack,
            Err(error) => {
                tracing::debug!(peer_addr = %remote_addr, %error, "Could not build a restart ack");
                return true;
            }
        };
        tracing::debug!(peer_addr = %remote_addr, "Repeated restart intro: answering with the pending handshake's ack");
        #[cfg(test)]
        restart_ack_resend_test_counts::add(remote_addr);
        let socket = self.socket_listener.clone();
        GlobalExecutor::spawn(async move {
            if let Err(err) = socket.send_to(&ack.prepared_send(), remote_addr).await {
                tracing::debug!(peer_addr = %remote_addr, error = %err, "Failed to resend restart ack");
            }
        });
        true
    }

    /// Non-gateway: accept a restarted peer's intro with a server-side
    /// handshake (as a gateway would), so it can reconnect directly through an
    /// existing NAT hole without a full gateway re-bootstrap. On an established
    /// address the session is kept until the handshake completes (see
    /// [`ConnectionState::Established`]). Returns the handshake task for the
    /// caller to track.
    fn accept_restarted_peer(
        &mut self,
        intro: Vec<u8>,
        remote_addr: SocketAddr,
    ) -> Option<GwHandshakeTask<S, T>> {
        let established = self.connections.is_established(&remote_addr);
        if established && self.answer_repeated_restart_intro(&intro, remote_addr) {
            return None;
        }
        // A different intro, once the pending restart has been answered, is
        // dropped before it takes a key: that handshake is not replaced.
        if established && self.connections.restart_answered(&remote_addr) {
            return None;
        }
        if !established && !self.connections.can_start_gateway_handshake(&remote_addr) {
            return None;
        }
        let intro_key = intro_outbound_key(&intro)?;
        let inbound_key_bytes = self.accepted_keys.next()?;
        #[cfg(test)]
        intro_cost_test_counts::add_key(remote_addr);
        let (gw_ongoing_connection, packets_sender) =
            self.gateway_connection(intro, remote_addr, inbound_key_bytes);
        let task = GlobalExecutor::spawn(
            gw_ongoing_connection
                .instrument(tracing::span!(tracing::Level::DEBUG, "reconnect_accept"))
                .map_err(move |error| {
                    tracing::debug!(peer_addr = %remote_addr, error = %error, "Reconnect accept error");
                    (error, remote_addr)
                }),
        );
        let started = if established {
            self.connections.start_restart_handshake(
                remote_addr,
                packets_sender,
                Some(task.abort_handle()),
                inbound_key_bytes,
                intro_key,
            )
        } else {
            self.connections.start_gateway_handshake(
                remote_addr,
                packets_sender,
                Some(task.abort_handle()),
            )
        };
        let Some(seq) = started else {
            task.abort();
            return None;
        };
        // The address's 1/s slot was recorded by `restart_intro` before the
        // decrypt, and nothing on this path clears it, so a late copy of this
        // intro is dropped for the next second whichever way this returns.
        Some(tag_gateway_task(task, seq))
    }

    /// Answer a legacy intro without a handshake (see `legacy_responder`).
    /// The reply is sent from its own task so the listener loop never waits on
    /// the socket; it is bounded by the responder's global bucket.
    fn answer_legacy_intro(
        &mut self,
        packet_data: &PacketData<UnknownEncryption>,
        remote_addr: SocketAddr,
    ) {
        let Some(responder) = self.legacy_responder.as_mut() else {
            return;
        };
        match responder.respond(&self.this_peer_keypair.secret, packet_data.data()) {
            legacy_responder::Outcome::RateLimited => {
                tracing::trace!(peer_addr = %remote_addr, "Legacy intro dropped: responder rate limit");
            }
            legacy_responder::Outcome::Invalid => {
                tracing::trace!(peer_addr = %remote_addr, "Legacy intro dropped: not a valid intro");
            }
            legacy_responder::Outcome::Reply(packet) => {
                let socket = self.socket_listener.clone();
                GlobalExecutor::spawn(async move {
                    if let Err(err) = socket.send_to(&packet.prepared_send(), remote_addr).await {
                        tracing::debug!(
                            peer_addr = %remote_addr,
                            error = %err,
                            "Failed to send legacy intro reply"
                        );
                    }
                });
            }
        }
    }

    /// Count a gateway intro refusal or eviction, at the point it is decided.
    fn count_gw_intro(&self, event: GwIntroEvent) {
        record_gw_intro(&super::TRANSPORT_METRICS, event);
        #[cfg(test)]
        gw_intro_test_counts::add(self.this_addr, event);
    }

    /// Count an intro packet dropped because nothing exists for its exact
    /// address (non-gateways only; telemetry). Bounded cost: a hash lookup
    /// and a range scan over this IP's entries, no allocation.
    fn count_stray_intro(&mut self, remote_addr: SocketAddr) {
        let now_nanos = self.time_source.now_nanos();
        let kind = stray_intro::classify(
            self.recent_traversal_failures
                .failed_recently(remote_addr, now_nanos),
            self.connections.has_nat_traversal_to_ip(remote_addr.ip()),
        );
        crate::transport::TRANSPORT_METRICS.record_stray_intro(remote_addr, kind);
    }

    /// Effective floor for emitting the version-carrying ack (#5161): the
    /// test-only override when set, otherwise the production constant.
    fn ack_version_floor(&self) -> (u8, u8, u16) {
        self.ack_version_floor_override
            .unwrap_or(version_cmp::GATEWAY_ACK_VERSION_MIN_VERSION)
    }

    /// `decrypted_intro_packet` is the intro's plaintext ([`decrypt_intro`]):
    /// the X25519 work is done by the caller, under its rate limits.
    fn gateway_connection(
        &mut self,
        decrypted_intro_packet: Vec<u8>,
        remote_addr: SocketAddr,
        inbound_key_bytes: [u8; 16],
    ) -> (
        GatewayConnectionFuture<S, T>,
        mpsc::Sender<PacketData<UnknownEncryption>>,
    ) {
        let bandwidth_limit = self.bandwidth_limit;
        let global_bandwidth = self.global_bandwidth.clone();
        let _ledbat_min_ssthresh = self.ledbat_min_ssthresh;
        let socket = self.socket_listener.clone();
        let time_source = self.time_source.clone();
        let congestion_config = self.congestion_config.clone();
        let ack_version_floor = self.ack_version_floor();
        let advertised_version = self.advertised_version;

        let (inbound_from_remote, mut next_inbound) =
            mpsc::channel::<PacketData<UnknownEncryption>>(GATEWAY_HANDSHAKE_CHANNEL_CAPACITY);
        let f = async move {
            // Track per-peer stats once the intro packet is authenticated so
            // failed/timed-out handshakes clean up on drop and established
            // connections inherit the guard without a zero-count gap.
            let peer_stats = crate::transport::TRANSPORT_METRICS.track_peer(remote_addr);

            let protoc = decrypted_intro_packet
                .get(..PROTOC_VERSION.len())
                .ok_or_else(|| TransportError::ConnectionEstablishmentFailure {
                    cause: "Packet too small to contain protocol version".into(),
                })?;

            let outbound_key_bytes = decrypted_intro_packet
                .get(PROTOC_VERSION.len()..PROTOC_VERSION.len() + 16)
                .ok_or_else(|| TransportError::ConnectionEstablishmentFailure {
                    cause: "Packet too small to contain outbound key bytes".into(),
                })?;

            let outbound_key = Aes128Gcm::new_from_slice(outbound_key_bytes).map_err(|_| {
                TransportError::ConnectionEstablishmentFailure {
                    cause: "invalid symmetric key".into(),
                }
            })?;
            let protoc_bytes: [u8; 8] =
                protoc
                    .try_into()
                    .map_err(|_| TransportError::ConnectionEstablishmentFailure {
                        cause: "Protocol version field wrong size".into(),
                    })?;
            // Capture the negotiated version so it can be stored on the
            // RemoteConnection below (only set on the compatible-peer path; the
            // Err arm returns before we ever build a connection).
            let remote_protoc_version =
                match version_cmp::is_compatible(&PROTOC_VERSION, &protoc_bytes) {
                    Ok(remote_info) => {
                        crate::transport::report_peer_version(remote_info.version);
                        Some(remote_info.version)
                    }
                    Err(reason) => {
                        // Track version even on incompatible peers — aids version discovery.
                        let remote_info = version_cmp::parse_version_bytes(&protoc_bytes);
                        crate::transport::report_peer_version(remote_info.version);
                        if version_cmp::remote_requires_newer_than_us(
                            &PROTOC_VERSION,
                            &protoc_bytes,
                        ) {
                            crate::transport::signal_urgent_update();
                        }
                        let packet = SymmetricMessage::ack_error(&outbound_key)?;
                        // Best effort: the peer is refused either way, and
                        // returning the mismatch rather than the send error
                        // is what makes the listener remember it as outdated.
                        // Logged at info!: a spoofed-source intro can trigger
                        // it (see `handshake_send_failed`).
                        if let Err(err) = socket.send_to(&packet.prepared_send(), remote_addr).await
                        {
                            tracing::info!(
                                peer_addr = %remote_addr,
                                direction = "inbound",
                                error = %err,
                                "Failed to send version-mismatch ack"
                            );
                        }
                        return Err(TransportError::ProtocolVersionMismatch {
                            expected: PCK_VERSION.to_string(),
                            actual: reason.to_string(),
                        });
                    }
                };

            let inbound_key = Aes128Gcm::new(&inbound_key_bytes.into());
            let outbound_ack_packet = build_success_ack(
                &outbound_key,
                inbound_key_bytes,
                remote_addr,
                remote_protoc_version,
                ack_version_floor,
                advertised_version,
            )?;

            tracing::trace!(
                peer_addr = %remote_addr,
                direction = "inbound",
                packet_len = outbound_ack_packet.data().len(),
                "Sending outbound ack packet"
            );

            socket
                .send_to(&outbound_ack_packet.prepared_send(), remote_addr)
                .await
                .map_err(|err| handshake_send_failed(remote_addr, "inbound", err))?;

            // Wait until the remote sends the ack packet, or its first message
            // if the ack was lost or is late. The deadline is
            // fixed once and the sleep is created once, so dropped packets do
            // not extend the wait. Like `traverse_nat`'s RemoteInbound arm
            // (#5977), a packet not encrypted under this attempt's inbound key
            // is dropped and counted, and the wait continues until the
            // deadline. An ack from an earlier attempt, under the old key, is
            // dropped the same way. While this wait runs, further intros from
            // the address are ignored as duplicates (on an established
            // address a repeat is answered by a pending restart handshake and
            // a different intro may replace it; see
            // `ConnectionStateManager::start_restart_handshake`), so a joiner
            // whose ack was lost or rejected can otherwise start a new
            // handshake only after the deadline. The sleep is cancelable: a
            // handshake that completes leaves no wakeup behind on a virtual
            // clock.
            let deadline_nanos =
                time_source.now_nanos() + GATEWAY_HANDSHAKE_DEADLINE.as_nanos() as u64;
            let mut deadline_sleep = time_source.sleep_until_cancelable(deadline_nanos);
            let completing_packet = loop {
                let timeout_result = crate::deterministic_select! {
                    result = next_inbound.recv() => Some(result),
                    _ = &mut deadline_sleep => None,
                };
                match timeout_result {
                    Some(Some(packet)) => {
                        let Ok(decrypted) = packet.try_decrypt_sym(&inbound_key) else {
                            tracing::debug!(
                                peer_addr = %remote_addr,
                                direction = "inbound",
                                packet_len = packet.data().len(),
                                "Dropped a packet not encrypted under the inbound key"
                            );
                            crate::transport::TRANSPORT_METRICS
                                .record_handshake_unauthenticated_dropped(remote_addr);
                            continue;
                        };
                        // The refusal's text is not read as a version mismatch,
                        // as it is for a peer we dialled: anyone can send an
                        // intro, and a mismatch can make this node update.
                        break packet_for_session(packet, &decrypted, remote_addr).map_err(
                            |_refusal| TransportError::ConnectionEstablishmentFailure {
                                cause: "remote refused the connection".into(),
                            },
                        )?;
                    }
                    Some(None) => {
                        return Err(TransportError::ConnectionEstablishmentFailure {
                            cause: "connection closed".into(),
                        });
                    }
                    None => {
                        return Err(TransportError::ConnectionEstablishmentFailure {
                            cause: "connection timed out waiting for response".into(),
                        });
                    }
                }
            };

            let sent_tracker = Arc::new(parking_lot::Mutex::new(
                SentPacketTracker::new_with_time_source(time_source.clone()),
            ));

            // Initialize congestion controller (FixedRate by default, configurable for benchmarks)
            let congestion_controller = congestion_config
                .clone()
                .unwrap_or_default()
                .build_arc_with_time_source(time_source.clone());

            // Initialize token bucket for smooth packet pacing.
            // Use global bandwidth manager if configured, otherwise the
            // congestion controller's rate, lowered to `bandwidth-limit` if set
            // (`initial_paced_rate`). Previously defaulted to
            // 10 MB/s which is 8x higher than FixedRate's 1.25 MB/s — the
            // initial burst triggered packet loss and immediate loss_pause,
            // collapsing throughput. See #3702.
            let global_rate = global_bandwidth
                .as_ref()
                .and_then(|global| global.register_connection_effective());
            let effective_bw_limit = global_bandwidth.as_ref().map_or(bandwidth_limit, |global| {
                global.mask_bandwidth_limit(bandwidth_limit)
            });
            let initial_rate = initial_paced_rate(
                global_rate,
                effective_bw_limit,
                congestion_controller.current_rate(TOKEN_BUCKET_WINDOW),
            );
            // Capacity = one TOKEN_BUCKET_WINDOW worth of tokens at the configured rate.
            // Previously 1MB, which allowed an immediate burst 800x larger
            // than FixedRate's per-100ms budget, triggering loss. See #3702.
            let bucket_capacity = (initial_rate / 10).max(MIN_BUCKET_CAPACITY_BYTES);
            let token_bucket = Arc::new(TokenBucket::new_with_time_source(
                bucket_capacity,
                initial_rate,
                time_source.clone(),
            ));

            let (inbound_packet_tx, inbound_packet_rx) = mpsc::channel(INBOUND_CHANNEL_CAPACITY);

            let rolling_rtt_stats = super::rolling_rtt_stats::RollingRttStatsHandle::new(
                remote_addr,
                time_source.clone(),
            );
            let remote_conn = RemoteConnection {
                outbound_symmetric_key: outbound_key,
                remote_addr,
                sent_tracker,
                last_packet_id: data_packet_ids(),
                inbound_packet_recv: inbound_packet_rx,
                inbound_symmetric_key: inbound_key,
                inbound_symmetric_key_bytes: inbound_key_bytes,
                global_bandwidth: global_bandwidth.clone(),
                bandwidth_limit: effective_bw_limit,
                my_address: None,
                remote_protoc_version,
                congestion_controller,
                token_bucket,
                socket,
                rolling_rtt_stats,
                _peer_stats: peer_stats,
                time_source,
            };

            let inbound_conn = InboundRemoteConnection {
                inbound_packet_sender: inbound_packet_tx,
                completing_packet,
                handshake_packets: next_inbound,
            };

            tracing::debug!(
                peer_addr = %remote_addr,
                direction = "inbound",
                "Returning connection at gateway"
            );
            Ok((remote_conn, inbound_conn))
        };
        (f.boxed(), inbound_from_remote)
    }

    #[allow(clippy::type_complexity)]
    fn traverse_nat(
        &mut self,
        remote_addr: SocketAddr,
        remote_public_key: TransportPublicKey,
    ) -> (
        TraverseNatFuture<S, T>,
        mpsc::Sender<PacketData<UnknownEncryption>>,
        Arc<NatAttemptObservation>,
    ) {
        tracing::debug!(
            peer_addr = %remote_addr,
            direction = "outbound",
            "Starting NAT traversal"
        );
        let observation = Arc::new(NatAttemptObservation::default());
        let obs = observation.clone();

        #[allow(clippy::large_enum_variant)]
        enum HandshakePhase {
            /// Initiated the outbound handshake by sending our intro packet
            /// Waiting for remote's intro packet
            StartOutbound,
            /// Received remote's intro, now sending symmetric ACK with our key
            RemoteInbound,
        }

        fn decrypt_asym(
            remote_addr: SocketAddr,
            packet: &PacketData<UnknownEncryption>,
            transport_secret_key: &TransportSecretKey,
            outbound_sym_key: &mut Option<Aes128Gcm>,
            state: &mut HandshakePhase,
            remote_protoc_version: &mut Option<(u8, u8, u16)>,
            observation: &NatAttemptObservation,
        ) -> Result<(), ()> {
            if let Ok(decrypted_intro_packet) = packet.try_decrypt_asym(transport_secret_key) {
                observation.set(NatAttemptObservation::DECRYPTED);
                tracing::debug!(
                    peer_addr = %remote_addr,
                    direction = "outbound",
                    "Received intro packet"
                );
                // Bounds-check before slicing: asym encryption to our public
                // key does not authenticate the sender, so a too-short payload
                // is attacker-reachable and must not panic (#4406).
                let Some((protoc_bytes, outbound_key_bytes)) =
                    split_asym_intro_payload(decrypted_intro_packet.data())
                else {
                    tracing::debug!(
                        peer_addr = %remote_addr,
                        direction = "outbound",
                        "Intro packet too short to parse"
                    );
                    return Err(());
                };
                match version_cmp::is_compatible(&PROTOC_VERSION, &protoc_bytes) {
                    Ok(remote_info) => {
                        crate::transport::report_peer_version(remote_info.version);
                        *remote_protoc_version = Some(remote_info.version);
                    }
                    Err(reason) => {
                        observation.set(NatAttemptObservation::VERSION_INCOMPATIBLE);
                        // Track version even on incompatible peers — aids version discovery.
                        let remote_info = version_cmp::parse_version_bytes(&protoc_bytes);
                        crate::transport::report_peer_version(remote_info.version);
                        if version_cmp::remote_requires_newer_than_us(
                            &PROTOC_VERSION,
                            &protoc_bytes,
                        ) {
                            crate::transport::signal_urgent_update();
                        }
                        tracing::debug!(
                            peer_addr = %remote_addr,
                            %reason,
                            direction = "outbound",
                            "Remote is using an incompatible protocol version"
                        );
                        return Err(());
                    }
                }
                let outbound_key =
                    Aes128Gcm::new_from_slice(&outbound_key_bytes).expect("correct length");
                *outbound_sym_key = Some(outbound_key);
                // Got remote's key, now we can send ACK with our key
                *state = HandshakePhase::RemoteInbound;
                return Ok(());
            }
            tracing::trace!(
                peer_addr = %remote_addr,
                direction = "outbound",
                "Failed to decrypt packet"
            );
            Err(())
        }

        let transport_secret_key = self.this_peer_keypair.secret.clone();
        let bandwidth_limit = self.bandwidth_limit;
        let global_bandwidth = self.global_bandwidth.clone();
        let _ledbat_min_ssthresh = self.ledbat_min_ssthresh;
        let socket = self.socket_listener.clone();
        let time_source = self.time_source.clone();
        let congestion_config = self.congestion_config.clone();
        let (inbound_from_remote, mut next_inbound) =
            mpsc::channel::<PacketData<UnknownEncryption>>(100);
        let this_addr = self.this_addr;
        let ack_version_floor = self.ack_version_floor();
        let advertised_version = self.advertised_version;
        let f = async move {
            let peer_stats = crate::transport::TRANSPORT_METRICS.track_peer(remote_addr);
            tracing::info!(
                peer_addr = %remote_addr,
                direction = "outbound",
                "Starting outbound handshake (NAT traversal)"
            );
            let mut state = HandshakePhase::StartOutbound;
            let mut attempts = 0usize;
            let start_time_nanos = time_source.now_nanos();
            let overall_deadline = NAT_TRAVERSAL_DEADLINE;

            let inbound_sym_key_bytes = new_inbound_key().ok_or_else(|| {
                TransportError::ConnectionEstablishmentFailure {
                    cause: "no entropy for the session key".into(),
                }
            })?;
            let inbound_sym_key = Aes128Gcm::new(&inbound_sym_key_bytes.into());

            let mut outbound_sym_key: Option<Aes128Gcm> = None;
            // Remote peer's negotiated protocol version, captured by decrypt_asym
            // on the hole-punch (RemoteInbound) path. Stays None on the
            // AckConnection (joiner->gateway) path, whose payload has no version.
            let mut remote_protoc_version: Option<(u8, u8, u16)> = None;
            let outbound_intro_packet = {
                let mut data = [0u8; { 16 + PROTOC_VERSION.len() }];
                data[..PROTOC_VERSION.len()].copy_from_slice(&advertised_version);
                data[PROTOC_VERSION.len()..].copy_from_slice(&inbound_sym_key_bytes);
                PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&data, &remote_public_key)
            };

            // A failed send is handled like a datagram lost on the wire: the
            // loop sends again on its next pass, so an error that clears (a
            // network coming back) does not end the attempt. The error itself
            // cannot say whether it will clear: a socket bound to [::1] gets
            // ENETUNREACH for every off-host destination, the same error a
            // returning network gives (#5871). The deadline bounds both, and
            // if the last send failed the attempt reports that error.
            let mut send_failures = HandshakeSendFailures::default();

            // NAT traversal: keep sending packets throughout the deadline to maintain NAT bindings.
            // The acceptor may start hole-punching well before the joiner, so we must keep
            // sending until the deadline expires, not just until we've sent MAX_ATTEMPTS packets.
            // End of the current receive window. A pass that may send opens
            // a new 200 ms window. A pass after a dropped packet
            // (`resume_receive`) skips the send and waits out what is left
            // of the window, so dropped packets neither cause extra sends
            // nor postpone the next paced one.
            let mut recv_window_end_nanos = 0u64;
            let mut resume_receive = false;
            while time_source.now_nanos().saturating_sub(start_time_nanos)
                < overall_deadline.as_nanos() as u64
            {
                let skip_send = std::mem::take(&mut resume_receive);
                if !skip_send {
                    recv_window_end_nanos = time_source
                        .now_nanos()
                        .saturating_add(Duration::from_millis(200).as_nanos() as u64);
                }
                // Send a packet if we haven't exceeded the max attempts
                if !skip_send && attempts < NAT_TRAVERSAL_MAX_ATTEMPTS {
                    match state {
                        HandshakePhase::StartOutbound => {
                            tracing::trace!(
                                peer_addr = %remote_addr,
                                direction = "outbound",
                                "Sending protocol version and inbound key"
                            );
                            send_failures.record(
                                socket
                                    .send_to(outbound_intro_packet.data(), remote_addr)
                                    .await,
                                remote_addr,
                                "intro",
                            );
                            attempts += 1;
                        }
                        HandshakePhase::RemoteInbound => {
                            tracing::trace!(
                                peer_addr = %remote_addr,
                                direction = "outbound",
                                "Sending back protocol version and inbound key to remote"
                            );
                            // Load-bearing for peer-to-peer, not just the
                            // gateway path: if the remote races ahead to its own
                            // `AckConnection` arm before parsing OUR intro, this
                            // ack is the only place it can learn our version.
                            // We reached `RemoteInbound` by parsing the remote's
                            // intro, so its version is known here (#5161).
                            let our_inbound = build_success_ack(
                                outbound_sym_key.as_ref().expect("should be set"),
                                inbound_sym_key_bytes,
                                remote_addr,
                                remote_protoc_version,
                                ack_version_floor,
                                advertised_version,
                            )?;
                            send_failures.record(
                                socket.send_to(our_inbound.data(), remote_addr).await,
                                remote_addr,
                                "ack",
                            );
                            attempts += 1;
                        }
                    }
                }
                let next_inbound_result = crate::deterministic_select! {
                    result = next_inbound.recv() => Some(result),
                    _ = time_source.sleep(Duration::from_nanos(
                        recv_window_end_nanos.saturating_sub(time_source.now_nanos()),
                    )) => None,
                };
                match next_inbound_result {
                    Some(Some(packet)) => {
                        obs.set(NatAttemptObservation::RECEIVED);
                        tracing::trace!(
                            peer_addr = %remote_addr,
                            direction = "outbound",
                            "Received packet after sending it"
                        );
                        match state {
                            HandshakePhase::StartOutbound => {
                                tracing::trace!(
                                    peer_addr = %remote_addr,
                                    direction = "outbound",
                                    packet_len = packet.data().len(),
                                    "Received packet from remote"
                                );
                                if let Ok(decrypted_packet) =
                                    packet.try_decrypt_sym(&inbound_sym_key)
                                {
                                    obs.set(NatAttemptObservation::DECRYPTED);
                                    // Authenticated handshake-completion ACK; meter
                                    // it just like any other authenticated inbound
                                    // packet (#3999).
                                    crate::transport::TRANSPORT_METRICS.record_packet_received(
                                        remote_addr,
                                        packet.data().len() as u64,
                                    );
                                    // Remote decrypted our intro and is sending ACK with their key
                                    let symmetric_message =
                                        SymmetricMessage::deser(decrypted_packet.data())?;

                                    #[cfg(test)]
                                    {
                                        tracing::trace!(
                                            peer_addr = %remote_addr,
                                            direction = "outbound",
                                            payload = ?symmetric_message.payload,
                                            "Received symmetric packet"
                                        );
                                    }
                                    #[cfg(not(test))]
                                    {
                                        tracing::trace!(
                                            peer_addr = %remote_addr,
                                            direction = "outbound",
                                            "Received symmetric packet"
                                        );
                                    }

                                    // #5161: the acceptor's ack comes in two
                                    // encodings — the legacy `AckConnection`
                                    // and the version-carrying
                                    // `AckConnectionV2` — that differ only in
                                    // whether the acceptor told us its
                                    // version. Normalize first so the
                                    // connection-construction body below stays
                                    // single-copy; duplicating it per arm is
                                    // how the two encodings would drift.
                                    if let Some((key, my_address, acceptor_version_bytes)) =
                                        ack_ok_parts(&symmetric_message.payload)
                                    {
                                        {
                                            let outbound_sym_key = Aes128Gcm::new_from_slice(&key)
                                                .map_err(|_| {
                                                    TransportError::ConnectionEstablishmentFailure {
                                                        cause: "invalid symmetric key".into(),
                                                    }
                                                })?;
                                            // Only V2 carries a version. When
                                            // it does, this is the ONLY point
                                            // on this path where the acceptor's
                                            // version can be learned: we never
                                            // parse an intro packet from it.
                                            // Report it so version discovery
                                            // (`gateway_version_probe`, the
                                            // auto-update signal) sees gateways
                                            // at all, not only peers that
                                            // hole-punched back to us (#5166).
                                            //
                                            // Deliberately NOT run through
                                            // `is_compatible` /
                                            // `remote_requires_newer_than_us`
                                            // the way the four intro-parsing
                                            // report sites are, and the
                                            // asymmetry is not an oversight:
                                            // the acceptor already ran the
                                            // BIDIRECTIONAL compatibility check
                                            // against our intro before choosing
                                            // to send this, and would have
                                            // replied `ack_error` instead had
                                            // it required a newer version than
                                            // ours. So the "we must update to
                                            // talk to this peer" branch is
                                            // unreachable here by construction.
                                            // The acceptor's view of our
                                            // external address (telemetry:
                                            // NAT-mapping signal; the
                                            // address itself is not exported).
                                            crate::transport::TRANSPORT_METRICS
                                                .record_observed_external_addr(
                                                    remote_addr,
                                                    my_address,
                                                );
                                            if let Some(bytes) = acceptor_version_bytes {
                                                let info = version_cmp::parse_version_bytes(&bytes);
                                                crate::transport::report_peer_version(info.version);
                                                remote_protoc_version = Some(info.version);
                                            }
                                            tracing::trace!(
                                                peer_addr = %remote_addr,
                                                direction = "outbound",
                                                "Sending back ack connection"
                                            );
                                            let ack_packet = SymmetricMessage::ack_ok(
                                                &outbound_sym_key,
                                                inbound_sym_key_bytes,
                                                remote_addr,
                                            )?;
                                            // One-shot: nothing later in this
                                            // attempt re-sends it, so a failure
                                            // ends the attempt.
                                            socket
                                                .send_to(ack_packet.data(), remote_addr)
                                                .await
                                                .map_err(|err| {
                                                    handshake_send_failed(
                                                        remote_addr,
                                                        "outbound",
                                                        err,
                                                    )
                                                })?;
                                            let (inbound_sender, inbound_recv) =
                                                mpsc::channel(INBOUND_CHANNEL_CAPACITY);

                                            // Initialize congestion controller (FixedRate by default, configurable for benchmarks)
                                            let congestion_controller = congestion_config
                                                .clone()
                                                .unwrap_or_default()
                                                .build_arc_with_time_source(time_source.clone());

                                            // Initialize token bucket at the global share, else
                                            // the controller's rate lowered to bandwidth-limit
                                            // (`initial_paced_rate`), to avoid an initial
                                            // burst. See #3702.
                                            let global_rate =
                                                global_bandwidth.as_ref().and_then(|global| {
                                                    global.register_connection_effective()
                                                });
                                            let effective_bw_limit = global_bandwidth
                                                .as_ref()
                                                .map_or(bandwidth_limit, |global| {
                                                    global.mask_bandwidth_limit(bandwidth_limit)
                                                });
                                            let initial_rate = initial_paced_rate(
                                                global_rate,
                                                effective_bw_limit,
                                                congestion_controller
                                                    .current_rate(TOKEN_BUCKET_WINDOW),
                                            );
                                            let bucket_capacity =
                                                (initial_rate / 10).max(MIN_BUCKET_CAPACITY_BYTES);
                                            let token_bucket =
                                                Arc::new(TokenBucket::new_with_time_source(
                                                    bucket_capacity,
                                                    initial_rate,
                                                    time_source.clone(),
                                                ));

                                            tracing::info!(
                                                peer_addr = %remote_addr,
                                                attempts,
                                                direction = "outbound",
                                                "Outbound handshake completed (ack path)"
                                            );
                                            let rolling_rtt_stats =
                                                super::rolling_rtt_stats::RollingRttStatsHandle::new(
                                                    remote_addr,
                                                    time_source.clone(),
                                                );
                                            return Ok((
                                                RemoteConnection {
                                                    outbound_symmetric_key: outbound_sym_key,
                                                    remote_addr,
                                                    sent_tracker: Arc::new(
                                                        parking_lot::Mutex::new(
                                                            SentPacketTracker::new_with_time_source(
                                                                time_source.clone(),
                                                            ),
                                                        ),
                                                    ),
                                                    last_packet_id: data_packet_ids(),
                                                    inbound_packet_recv: inbound_recv,
                                                    inbound_symmetric_key: inbound_sym_key,
                                                    inbound_symmetric_key_bytes:
                                                        inbound_sym_key_bytes,
                                                    my_address: Some(my_address),
                                                    // Set above iff the ack was
                                                    // `AckConnectionV2`; `None`
                                                    // means the acceptor is
                                                    // pre-`GATEWAY_ACK_VERSION_MIN_VERSION`
                                                    // and genuinely told us
                                                    // nothing (#5161).
                                                    remote_protoc_version,
                                                    congestion_controller,
                                                    token_bucket,
                                                    socket: socket.clone(),
                                                    global_bandwidth: global_bandwidth.clone(),
                                                    bandwidth_limit: effective_bw_limit,
                                                    rolling_rtt_stats,
                                                    _peer_stats: peer_stats,
                                                    time_source: time_source.clone(),
                                                },
                                                InboundRemoteConnection {
                                                    inbound_packet_sender: inbound_sender,
                                                    completing_packet: None,
                                                    handshake_packets: next_inbound,
                                                },
                                            ));
                                        }
                                    }
                                    match symmetric_message.payload {
                                        SymmetricMessagePayload::AckConnection {
                                            result: Err(err),
                                        } => {
                                            return Err(handle_ack_connection_error(err));
                                        }
                                        // Unreachable: `ack_ok_parts` consumed
                                        // both success encodings above and its
                                        // body always returns. Kept as its OWN
                                        // arm rather than folded into the
                                        // "unexpected packet" list below, and
                                        // logged at ERROR, because reaching it
                                        // means a success encoding exists that
                                        // `ack_ok_parts` does not destructure —
                                        // e.g. a future `AckConnectionV3` added
                                        // to the enum and to the list below but
                                        // forgotten there. That compiles, keeps
                                        // the match exhaustive, and would
                                        // otherwise present as a handshake that
                                        // silently never completes.
                                        SymmetricMessagePayload::AckConnection {
                                            result: Ok(_),
                                        }
                                        | SymmetricMessagePayload::AckConnectionV2 { .. } => {
                                            tracing::error!(
                                                peer_addr = %remote_addr,
                                                direction = "outbound",
                                                "Success ack not destructured by ack_ok_parts — a \
                                                 success encoding was added to the payload enum \
                                                 without teaching ack_ok_parts about it"
                                            );
                                            continue;
                                        }
                                        SymmetricMessagePayload::ShortMessage { .. }
                                        | SymmetricMessagePayload::StreamFragment { .. }
                                        | SymmetricMessagePayload::NoOp
                                        | SymmetricMessagePayload::Ping { .. }
                                        | SymmetricMessagePayload::Pong { .. }
                                        | SymmetricMessagePayload::Upgrade(_) => {
                                            // Not kept for the session: a remote
                                            // sends data only once its side is
                                            // complete, which takes a packet of
                                            // ours under its key, and in this
                                            // phase we do not have that key yet.
                                            // Before 0.2.164 an acceptor reused
                                            // one key per address and day, so a
                                            // stray packet of our last session
                                            // could complete its side; its data
                                            // is then left to its retransmit.
                                            tracing::trace!(
                                                peer_addr = %remote_addr,
                                                direction = "outbound",
                                                "Unexpected packet from remote"
                                            );
                                            continue;
                                        }
                                    }
                                }

                                // probably the first packet to punch through the NAT
                                if decrypt_asym(
                                    remote_addr,
                                    &packet,
                                    &transport_secret_key,
                                    &mut outbound_sym_key,
                                    &mut state,
                                    &mut remote_protoc_version,
                                    &obs,
                                )
                                .is_ok()
                                {
                                    continue;
                                }

                                tracing::trace!(
                                    peer_addr = %remote_addr,
                                    direction = "outbound",
                                    "Failed to decrypt packet"
                                );
                                continue;
                            }
                            HandshakePhase::RemoteInbound => {
                                // Handle repeated intro packet during NAT traversal
                                // or proceed if symmetric ack received
                                if packet.is_intro_packet() {
                                    tracing::trace!(
                                        peer_addr = %remote_addr,
                                        direction = "outbound",
                                        "Received repeated intro packet"
                                    );
                                    continue;
                                }
                                // Complete only on a packet encrypted under
                                // this attempt's inbound session key. The
                                // success ack sent above is unchanged here; a
                                // follow-up changes it. Every release encrypts
                                // the packets that complete this arm under this
                                // key, so the check needs no version gate.
                                // Any other packet is dropped and counted (once
                                // per packet), and the attempt goes back to
                                // receiving without sending, so the next ack
                                // keeps its normal pacing.
                                let decrypted = packet.try_decrypt_sym(&inbound_sym_key).ok();
                                if decrypted.is_none() && !completes_on_any_packet(this_addr) {
                                    crate::transport::TRANSPORT_METRICS
                                        .record_handshake_unauthenticated_dropped(remote_addr);
                                    // `direction` is "outbound" for every log in
                                    // traverse_nat, including this arm, where we
                                    // are answering the remote's intro.
                                    tracing::debug!(
                                        peer_addr = %remote_addr,
                                        direction = "outbound",
                                        arm = "remote_inbound",
                                        "Dropped a handshake packet not encrypted under \
                                         this attempt's inbound key"
                                    );
                                    resume_receive = true;
                                    continue;
                                }
                                let completing_packet = match decrypted {
                                    Some(decrypted) => {
                                        packet_for_session(packet, &decrypted, remote_addr)
                                            .map_err(handle_ack_connection_error)?
                                    }
                                    None => None,
                                };
                                #[cfg(test)]
                                record_remote_inbound_completion(this_addr, remote_addr);
                                let (inbound_sender, inbound_recv) =
                                    mpsc::channel(INBOUND_CHANNEL_CAPACITY);

                                // Initialize congestion controller (FixedRate by default, configurable for benchmarks)
                                let congestion_controller = congestion_config
                                    .clone()
                                    .unwrap_or_default()
                                    .build_arc_with_time_source(time_source.clone());

                                // Initialize token bucket at the global share, else the
                                // controller's rate lowered to bandwidth-limit
                                // (`initial_paced_rate`), to avoid an initial burst. See #3702.
                                let global_rate = global_bandwidth
                                    .as_ref()
                                    .and_then(|global| global.register_connection_effective());
                                let effective_bw_limit =
                                    global_bandwidth.as_ref().map_or(bandwidth_limit, |global| {
                                        global.mask_bandwidth_limit(bandwidth_limit)
                                    });
                                let initial_rate = initial_paced_rate(
                                    global_rate,
                                    effective_bw_limit,
                                    congestion_controller.current_rate(TOKEN_BUCKET_WINDOW),
                                );
                                let bucket_capacity =
                                    (initial_rate / 10).max(MIN_BUCKET_CAPACITY_BYTES);
                                let token_bucket = Arc::new(TokenBucket::new_with_time_source(
                                    bucket_capacity,
                                    initial_rate,
                                    time_source.clone(),
                                ));

                                tracing::info!(
                                    peer_addr = %remote_addr,
                                    attempts,
                                    direction = "outbound",
                                    "Outbound handshake completed (inbound ack path)"
                                );
                                let rolling_rtt_stats =
                                    super::rolling_rtt_stats::RollingRttStatsHandle::new(
                                        remote_addr,
                                        time_source.clone(),
                                    );
                                return Ok((
                                    RemoteConnection {
                                        outbound_symmetric_key: outbound_sym_key
                                            .expect("should be set at this stage"),
                                        remote_addr,
                                        sent_tracker: Arc::new(parking_lot::Mutex::new(
                                            SentPacketTracker::new_with_time_source(
                                                time_source.clone(),
                                            ),
                                        )),
                                        last_packet_id: data_packet_ids(),
                                        inbound_packet_recv: inbound_recv,
                                        inbound_symmetric_key: inbound_sym_key,
                                        inbound_symmetric_key_bytes: inbound_sym_key_bytes,
                                        my_address: None,
                                        remote_protoc_version,
                                        congestion_controller,
                                        token_bucket,
                                        socket: socket.clone(),
                                        global_bandwidth: global_bandwidth.clone(),
                                        bandwidth_limit: effective_bw_limit,
                                        rolling_rtt_stats,
                                        _peer_stats: peer_stats,
                                        time_source: time_source.clone(),
                                    },
                                    InboundRemoteConnection {
                                        inbound_packet_sender: inbound_sender,
                                        completing_packet,
                                        handshake_packets: next_inbound,
                                    },
                                ));
                            }
                        }
                    }
                    Some(None) => {
                        tracing::debug!(
                            bind_addr = %this_addr,
                            peer_addr = %remote_addr,
                            direction = "outbound",
                            "Connection closed"
                        );
                        return Err(TransportError::ConnectionClosed(remote_addr));
                    }
                    None => {
                        tracing::trace!(
                            bind_addr = %this_addr,
                            peer_addr = %remote_addr,
                            direction = "outbound",
                            "Failed to receive UDP response in time, retrying"
                        );
                    }
                }

                time_source.sleep(INITIAL_INTERVAL).await;
            }

            obs.set(NatAttemptObservation::DEADLINE);
            let elapsed_nanos = time_source.now_nanos().saturating_sub(start_time_nanos);
            let elapsed_ms = elapsed_nanos / 1_000_000;
            // The returned error follows the LAST send: if it failed, the
            // send error is the most specific explanation available. If it
            // succeeded, the remote was reachable from our side at the end and
            // simply did not answer, so the attempt ends as before. Either way
            // the warn line carries the failure count and the last OS error,
            // so sends that failed mid-attempt are visible in release builds.
            if let (true, Some(err)) = (
                send_failures.last_send_failed,
                send_failures.last_error.as_ref(),
            ) {
                tracing::warn!(
                    peer_addr = %remote_addr,
                    attempts,
                    failed_sends = send_failures.count,
                    elapsed_ms,
                    direction = "outbound",
                    error = %err,
                    "Outbound handshake failed: sends to the remote are failing"
                );
                return Err(TransportError::send_failed(remote_addr, err.kind()));
            }
            tracing::warn!(
                peer_addr = %remote_addr,
                attempts,
                failed_sends = send_failures.count,
                last_send_error = %send_failures.last_error_text(),
                elapsed_ms,
                direction = "outbound",
                "Outbound handshake failed: max connection attempts reached"
            );
            Err(TransportError::ConnectionEstablishmentFailure {
                cause: "max connection attempts reached".into(),
            })
        };
        (f.boxed(), inbound_from_remote, observation)
    }
}

/// Whether the listener bound at `this_addr` completes a hole-punch
/// handshake on ANY non-intro packet, as releases before this check did.
/// Always `false` outside tests; tests set it per address to run a peer with
/// the earlier behaviour against one with the check (interop in both
/// directions).
#[cfg(not(test))]
fn completes_on_any_packet(_this_addr: SocketAddr) -> bool {
    false
}

#[cfg(test)]
fn completes_on_any_packet(this_addr: SocketAddr) -> bool {
    LEGACY_HANDSHAKE_COMPLETION.contains(&this_addr)
}

/// Test-only: `(this_addr, remote_addr)` of every handshake completed in
/// `traverse_nat`'s `RemoteInbound` arm, so tests can check which arm ran.
#[cfg(test)]
static REMOTE_INBOUND_COMPLETIONS: std::sync::LazyLock<
    parking_lot::Mutex<Vec<(SocketAddr, SocketAddr)>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
fn record_remote_inbound_completion(this_addr: SocketAddr, remote_addr: SocketAddr) {
    REMOTE_INBOUND_COMPLETIONS
        .lock()
        .push((this_addr, remote_addr));
}

/// Test-only: whether `this_addr` completed a handshake with `remote_addr`
/// in the `RemoteInbound` arm.
#[cfg(test)]
pub(super) fn completed_in_remote_inbound(this_addr: SocketAddr, remote_addr: SocketAddr) -> bool {
    REMOTE_INBOUND_COMPLETIONS
        .lock()
        .contains(&(this_addr, remote_addr))
}

/// Test-only: listener addresses that use the earlier completion rule. Keyed
/// by address so concurrent tests (which use unique addresses) do not
/// affect each other.
#[cfg(test)]
static LEGACY_HANDSHAKE_COMPLETION: std::sync::LazyLock<DashSet<SocketAddr>> =
    std::sync::LazyLock::new(DashSet::new);

/// What one outbound NAT traversal attempt saw, for classifying its failure
/// in telemetry. Set from the traversal task, read once the task has ended.
#[derive(Default)]
pub(super) struct NatAttemptObservation(std::sync::atomic::AtomicU8);

impl NatAttemptObservation {
    /// Any packet arrived from the remote.
    const RECEIVED: u8 = 1;
    /// A packet from the remote was decrypted (intro or symmetric).
    const DECRYPTED: u8 = 1 << 1;
    /// The remote's intro carried an incompatible protocol version.
    const VERSION_INCOMPATIBLE: u8 = 1 << 2;
    /// The attempt ran to its deadline.
    const DEADLINE: u8 = 1 << 3;

    fn set(&self, flag: u8) {
        self.0.fetch_or(flag, std::sync::atomic::Ordering::Relaxed);
    }

    fn flags(&self) -> u8 {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Map a failed traversal to exactly one [`NatFailureKind`].
fn classify_nat_failure(
    error: &TransportError,
    flags: u8,
) -> crate::transport::metrics::NatFailureKind {
    use crate::transport::metrics::NatFailureKind;
    type O = NatAttemptObservation;
    // A known version mismatch is the actionable cause however the attempt
    // ended (e.g. a later send failure), so it is checked first.
    if flags & O::VERSION_INCOMPATIBLE != 0 {
        return NatFailureKind::VersionIncompatible;
    }
    match error {
        TransportError::ProtocolVersionMismatch { .. }
        | TransportError::PeerVersionOutdated { .. } => NatFailureKind::VersionIncompatible,
        TransportError::Udp(UdpError(UdpErrorKind::SendFailed(..))) => NatFailureKind::SendError,
        TransportError::ChannelClosed
        | TransportError::ConnectionClosed(_)
        | TransportError::ConnectionEstablishmentFailure { .. }
        | TransportError::OutboundStreamFailed(_)
        | TransportError::OutboundStreamInvalidLength(..)
        | TransportError::SendQueueFull(_)
        | TransportError::ConnectQueueFull(_)
        | TransportError::Udp(UdpError(UdpErrorKind::IO(_)))
        | TransportError::Other(_)
        | TransportError::Udp(UdpError(UdpErrorKind::PubKeyDecryptionError(_)))
        | TransportError::Udp(UdpError(UdpErrorKind::Serialization(_)))
        // The UDP handshake never produces a QUIC error.
        | TransportError::Quic(_) => {
            if flags & O::DEADLINE == 0 {
                NatFailureKind::Other
            } else if flags & O::RECEIVED == 0 {
                NatFailureKind::NoResponse
            } else if flags & O::DECRYPTED == 0 {
                NatFailureKind::Undecryptable
            } else {
                NatFailureKind::Incomplete
            }
        }
    }
}

#[cfg(test)]
mod nat_failure_classification_tests {
    use super::*;
    use crate::transport::metrics::NatFailureKind;

    type O = NatAttemptObservation;

    fn deadline() -> TransportError {
        TransportError::ConnectionEstablishmentFailure {
            cause: "max connection attempts reached".into(),
        }
    }

    #[test]
    fn classification_table() {
        let addr: SocketAddr = "192.0.2.1:1".parse().unwrap();
        let cases = [
            (deadline(), O::DEADLINE, NatFailureKind::NoResponse),
            (
                deadline(),
                O::DEADLINE | O::RECEIVED,
                NatFailureKind::Undecryptable,
            ),
            (
                deadline(),
                O::DEADLINE | O::RECEIVED | O::DECRYPTED,
                NatFailureKind::Incomplete,
            ),
            (
                deadline(),
                O::DEADLINE | O::RECEIVED | O::DECRYPTED | O::VERSION_INCOMPATIBLE,
                NatFailureKind::VersionIncompatible,
            ),
            (
                TransportError::ProtocolVersionMismatch {
                    expected: "a".into(),
                    actual: "b".into(),
                },
                0,
                NatFailureKind::VersionIncompatible,
            ),
            (
                TransportError::send_failed(addr, std::io::ErrorKind::NetworkUnreachable),
                O::DEADLINE,
                NatFailureKind::SendError,
            ),
            // An error before the deadline (channel closed, bad ack) is not a
            // reachability verdict, whatever was received.
            (
                TransportError::ConnectionClosed(addr),
                O::RECEIVED,
                NatFailureKind::Other,
            ),
            (deadline(), O::RECEIVED, NatFailureKind::Other),
            // A version-incompatible remote is classified as such even when
            // the attempt ended before its deadline.
            (
                TransportError::ConnectionClosed(addr),
                O::RECEIVED | O::DECRYPTED | O::VERSION_INCOMPATIBLE,
                NatFailureKind::VersionIncompatible,
            ),
            // ...and even when the attempt then ended on a failed send.
            (
                TransportError::send_failed(addr, std::io::ErrorKind::NetworkUnreachable),
                O::DEADLINE | O::RECEIVED | O::DECRYPTED | O::VERSION_INCOMPATIBLE,
                NatFailureKind::VersionIncompatible,
            ),
        ];
        for (error, flags, expected) in cases {
            assert_eq!(
                classify_nat_failure(&error, flags),
                expected,
                "{error:?} / {flags:#b}"
            );
        }
    }

    #[test]
    fn observation_flags_accumulate() {
        let o = NatAttemptObservation::default();
        assert_eq!(o.flags(), 0);
        o.set(O::RECEIVED);
        o.set(O::DEADLINE);
        o.set(O::RECEIVED);
        assert_eq!(o.flags(), O::RECEIVED | O::DEADLINE);
    }
}

/// Send failures seen during one `traverse_nat` attempt (#5871).
#[derive(Default)]
struct HandshakeSendFailures {
    /// Failed sends so far in this attempt.
    count: usize,
    /// The most recent OS error, kept after a later send succeeds so the
    /// attempt's final log line can still name it.
    last_error: Option<std::io::Error>,
    /// Whether the most recent send failed. Decides the returned error.
    last_send_failed: bool,
}

impl HandshakeSendFailures {
    /// Record one send's outcome. Returns true if the send succeeded.
    fn record(
        &mut self,
        result: std::io::Result<usize>,
        remote_addr: SocketAddr,
        packet: &'static str,
    ) -> bool {
        match result {
            Ok(_) => {
                self.last_send_failed = false;
                true
            }
            Err(err) => {
                tracing::debug!(
                    peer_addr = %remote_addr,
                    direction = "outbound",
                    packet,
                    error = %err,
                    "Handshake send failed, re-sending on the next pass"
                );
                self.count += 1;
                self.last_send_failed = true;
                self.last_error = Some(err);
                false
            }
        }
    }

    fn last_error_text(&self) -> String {
        self.last_error
            .as_ref()
            .map_or_else(|| "none".to_string(), ToString::to_string)
    }
}

/// Turn a failed handshake `send_to` into the error the handshake returns.
///
/// Logs the full OS error first, with the destination, because `SendFailed`
/// keeps only its `ErrorKind`, and some kinds (`Uncategorized`) name nothing.
/// Before #5871 these sends mapped every error to `ChannelClosed` and the OS
/// error was lost. No consumer of a handshake result classifies it with
/// `is_transient`; that predicate is for established connections.
///
/// Inbound (gateway) failures log at `info!`: an intro from any source address
/// can trigger them, limited only by the gateway's global intro decrypt rate,
/// so they stay below warn level.
fn handshake_send_failed(
    remote_addr: SocketAddr,
    direction: &'static str,
    err: std::io::Error,
) -> TransportError {
    if direction == "inbound" {
        tracing::info!(
            peer_addr = %remote_addr,
            direction,
            error = %err,
            "Handshake send failed"
        );
    } else {
        tracing::warn!(
            peer_addr = %remote_addr,
            direction,
            error = %err,
            "Handshake send failed"
        );
    }
    TransportError::send_failed(remote_addr, err.kind())
}

/// Build the success ack for a peer whose protocol version we have just parsed
/// from its intro packet, choosing the encoding by version (#5161).
///
/// Both acceptors — the gateway path and the peer-to-peer `RemoteInbound` path —
/// go through here so the gate cannot drift between them, and so the reasoning
/// below lives in one place.
///
/// The decision reads ONLY the version parsed during THIS handshake, never a
/// cached one, which is what makes it impossible for the gate to go stale
/// against a peer that restarted on an older build at a reused address.
///
/// `None` (or below the floor) yields the unmodified `ack_ok`, so a pre-floor
/// peer receives byte-identical traffic to today. That matters more here than on
/// the other version-gated surfaces: a peer that cannot decode this particular
/// message does not merely drop a connection, it fails to complete the handshake
/// at all, so it could not connect to an upgraded gateway.
fn build_success_ack(
    outbound_sym_key: &Aes128Gcm,
    our_inbound_key: [u8; 16],
    remote_addr: SocketAddr,
    remote_protoc_version: Option<(u8, u8, u16)>,
    ack_version_floor: (u8, u8, u16),
    advertised_version: [u8; 8],
) -> Result<PacketData<SymmetricAES>, bincode::Error> {
    if version_cmp::version_supports_ack_version(remote_protoc_version, ack_version_floor) {
        SymmetricMessage::ack_ok_with_version(
            outbound_sym_key,
            our_inbound_key,
            remote_addr,
            advertised_version,
        )
    } else {
        SymmetricMessage::ack_ok(outbound_sym_key, our_inbound_key, remote_addr)
    }
}

/// Destructure a successful connection ack, whichever encoding it arrived in
/// (#5161), into `(symmetric key, our observed address, acceptor's version
/// bytes)`.
///
/// `None` for anything that is not a success ack — including the failure ack,
/// which the caller must still handle separately.
///
/// The version is `None` for the legacy [`SymmetricMessagePayload::AckConnection`]
/// and `Some` for [`SymmetricMessagePayload::AckConnectionV2`]. That difference
/// is the entire point of the variant, and it is deliberately reported as an
/// `Option` rather than defaulted: "the acceptor is below the floor" and "the
/// acceptor is version X" are different facts, and every `version_supports_*`
/// gate fails closed on the former.
#[allow(clippy::type_complexity)]
fn ack_ok_parts(
    payload: &SymmetricMessagePayload,
) -> Option<([u8; 16], SocketAddr, Option<[u8; 8]>)> {
    match payload {
        SymmetricMessagePayload::AckConnection {
            result:
                Ok(OutboundConnection {
                    key,
                    remote_addr: my_address,
                }),
        } => Some((*key, *my_address, None)),
        SymmetricMessagePayload::AckConnectionV2 { connection } => Some((
            connection.key,
            connection.remote_addr,
            Some(connection.protoc_version),
        )),
        SymmetricMessagePayload::AckConnection { result: Err(_) }
        | SymmetricMessagePayload::ShortMessage { .. }
        | SymmetricMessagePayload::StreamFragment { .. }
        | SymmetricMessagePayload::NoOp
        | SymmetricMessagePayload::Ping { .. }
        | SymmetricMessagePayload::Pong { .. }
        | SymmetricMessagePayload::Upgrade(_) => None,
    }
}

fn handle_ack_connection_error(err: Cow<'static, str>) -> TransportError {
    if let Some(expected) = err.split("expected version").nth(1) {
        let remote_version_str = expected.trim();
        // The version is echoed in logs and in a suggested install command,
        // so only a well-formed version is ever carried forward.
        if remote_version_str.len() > 64 || semver::Version::parse(remote_version_str).is_err() {
            return TransportError::ConnectionEstablishmentFailure {
                cause: Cow::Borrowed("remote reported an unrecognised protocol version"),
            };
        }
        // Check if this old peer's rejection actually means we need to update.
        // Old peers do strict exact-match. If they're compatible with our range
        // but just don't support range-checking, we should NOT self-update.
        if !version_cmp::old_peer_rejection_means_we_must_update(
            remote_version_str,
            &PROTOC_VERSION,
        ) {
            tracing::info!(
                remote_version = remote_version_str,
                "Old peer rejected us (strict match) but is not newer than us — not triggering self-update"
            );
            // The remote is the one that is out of date: record it as such so
            // the dashboard never tells the user to install the remote's version.
            return TransportError::PeerVersionOutdated {
                peer_version: remote_version_str.to_string(),
            };
        }
        // Remote is genuinely newer — signal version mismatch
        crate::transport::signal_version_mismatch();
        TransportError::ProtocolVersionMismatch {
            expected: remote_version_str.to_string(),
            actual: PCK_VERSION.to_string(),
        }
    } else {
        // Peer text is logged and displayed, so keep only a bounded prefix.
        let cause = if err.chars().count() > 64 {
            Cow::Owned(err.chars().take(64).collect::<String>())
        } else {
            err
        };
        TransportError::ConnectionEstablishmentFailure { cause }
    }
}

/// Number of symmetric-key bytes carried by an asymmetric intro packet
/// (AES-128 key for the reverse direction of the handshake).
const ASYM_INTRO_SYM_KEY_LEN: usize = 16;

/// Minimum decrypted length of a well-formed asymmetric intro packet:
/// `PROTOC_VERSION` (8 bytes) followed by the 16-byte symmetric key.
const ASYM_INTRO_MIN_LEN: usize = PROTOC_VERSION.len() + ASYM_INTRO_SYM_KEY_LEN;

/// Split a decrypted asymmetric intro payload into the protocol-version
/// prefix and the symmetric-key bytes, bounds-checking the length first.
///
/// Asymmetric encryption to our public key does NOT authenticate the
/// sender — the key is public, so any peer can encrypt an arbitrarily
/// short payload to us. Slicing such a payload directly (`data[..8]` /
/// `data[8..24]`) would panic with an index-out-of-bounds, crashing the
/// node: a remote, unauthenticated denial of service (#4406). Returning
/// `None` here lets the caller drop the packet silently per the transport
/// decryption-failure rule.
fn split_asym_intro_payload(data: &[u8]) -> Option<([u8; 8], [u8; ASYM_INTRO_SYM_KEY_LEN])> {
    if data.len() < ASYM_INTRO_MIN_LEN {
        return None;
    }
    let protoc_bytes: [u8; 8] = data[..PROTOC_VERSION.len()]
        .try_into()
        .expect("slice is PROTOC_VERSION.len() bytes after length check");
    let key_bytes: [u8; ASYM_INTRO_SYM_KEY_LEN] = data[PROTOC_VERSION.len()..ASYM_INTRO_MIN_LEN]
        .try_into()
        .expect("slice is ASYM_INTRO_SYM_KEY_LEN bytes after length check");
    Some((protoc_bytes, key_bytes))
}

/// Fresh random inbound session key for one handshake. This is AEAD key
/// material, so it comes from the OS entropy pool (`OsRng`, the cryptographic
/// exception in `.claude/rules/code-style.md`): a seeded `GlobalRng` is known
/// to anyone who reads a test's seed. Only a run that has seeded `GlobalRng`
/// (the deterministic simulation harness) draws from it, so simulations stay
/// reproducible. Called once per handshake, never per packet.
///
/// Returns `None` if the OS entropy source fails, so the caller drops that one
/// handshake instead of panicking the listener loop.
fn new_inbound_key() -> Option<[u8; 16]> {
    new_key_with(|key| GlobalRng::fill_bytes(key))
}

/// Source of the inbound session key for each handshake a listener accepts
/// from a remote's intro (the gateway path and the restart path).
///
/// Under a seeded simulation the key comes from a side stream of the seed
/// keyed by `(base, count)`. `base` is the one value the listener takes from
/// the main seeded stream when it starts (the draw the listener has always
/// taken at that point), so accepting handshakes consumes nothing further
/// from the main stream: the number of intros a node accepts depends on
/// timing, and drawing from the main stream per handshake would shift every
/// later seeded choice in the run. The count is per listener, so the same
/// seed gives the same keys on any thread and in any run. Unseeded, keys come
/// from the OS entropy pool.
#[derive(Default)]
struct AcceptedKeys {
    base: u64,
    count: u64,
}

impl AcceptedKeys {
    fn for_new_listener() -> Self {
        Self {
            base: GlobalRng::random_u64(),
            count: 0,
        }
    }

    /// A remote can trigger a draw only with an intro that decrypts under the
    /// gateway's global decrypt bucket (gateway path) or passes the
    /// restart-intro rate limit (non-gateway restart path), so the draw rate a
    /// remote controls is bounded by those.
    fn next(&mut self) -> Option<[u8; 16]> {
        let stream = self
            .base
            .wrapping_add(self.count.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        self.count = self.count.wrapping_add(1);
        new_key_with(|key| GlobalRng::with_side_stream(stream, || GlobalRng::fill_bytes(key)))
    }
}

/// OS entropy when `GlobalRng` is unseeded, otherwise `seeded_draw`.
fn new_key_with(seeded_draw: impl FnOnce(&mut [u8; 16])) -> Option<[u8; 16]> {
    let mut key = [0u8; 16];
    if GlobalRng::is_seeded() {
        seeded_draw(&mut key);
    } else {
        use chacha20poly1305::aead::{OsRng, rand_core::RngCore};
        if let Err(error) = OsRng.try_fill_bytes(&mut key) {
            tracing::warn!(%error, "OS entropy unavailable; dropping this handshake");
            return None;
        }
    }
    Some(key)
}

#[cfg(test)]
mod inbound_key_tests {
    use super::*;

    /// Each listener takes its one main-stream draw through
    /// `AcceptedKeys::for_new_listener()` right before it starts. Deleting
    /// the call at either construction site silently drops that draw and
    /// shifts every later seeded choice in a simulation run, so pin both.
    #[test]
    fn both_listener_construction_sites_take_the_listener_draw() {
        let source = include_str!("connection_handler.rs");
        let production = source
            .split("mod inbound_key_tests")
            .next()
            .expect("split yields a first part");
        // Built at run time so this test's own text does not match.
        let call = ["accepted_keys = Accepted", "Keys::for_new_listener();"].concat();
        assert_eq!(
            production.matches(call.as_str()).count(),
            2,
            "both UdpPacketsListener construction sites must call it before spawning"
        );
    }

    #[test]
    fn seeded_keys_are_deterministic_for_the_seed() {
        let first = {
            let _seed = GlobalRng::seed_guard(7);
            new_inbound_key().expect("seeded draw cannot fail")
        };
        let again = {
            let _seed = GlobalRng::seed_guard(7);
            new_inbound_key().expect("seeded draw cannot fail")
        };
        let other = {
            let _seed = GlobalRng::seed_guard(8);
            new_inbound_key().expect("seeded draw cannot fail")
        };
        assert_eq!(first, again, "the same seed must give the same key");
        assert_ne!(first, other, "a different seed must give a different key");
    }

    #[test]
    fn accepted_keys_leave_the_main_seeded_stream_untouched() {
        let after_accepts = {
            let _seed = GlobalRng::seed_guard(7);
            let mut keys = AcceptedKeys::for_new_listener();
            let a = keys.next().expect("seeded draw cannot fail");
            let b = keys.next().expect("seeded draw cannot fail");
            assert_ne!(a, b, "each accepted handshake gets its own key");
            GlobalRng::random_u64()
        };
        let untouched = {
            let _seed = GlobalRng::seed_guard(7);
            let _ = AcceptedKeys::for_new_listener();
            GlobalRng::random_u64()
        };
        assert_eq!(after_accepts, untouched);
    }

    #[test]
    fn accepted_keys_repeat_for_a_seed_on_one_thread() {
        let run = |seed| {
            let _seed = GlobalRng::seed_guard(seed);
            let mut keys = AcceptedKeys::for_new_listener();
            [keys.next().unwrap(), keys.next().unwrap()]
        };
        assert_eq!(run(7), run(7), "same seed, same keys, on the same thread");
        assert_ne!(run(7), run(8));
    }

    #[test]
    fn unseeded_keys_differ() {
        assert!(!GlobalRng::is_seeded());
        let a = new_inbound_key().expect("OS entropy");
        let b = new_inbound_key().expect("OS entropy");
        assert_ne!(a, b);
    }
}

pub(crate) enum ConnectionEvent<S = UdpSocket, TS: TimeSource = RealTime> {
    ConnectionStart {
        remote_public_key: TransportPublicKey,
        open_connection: oneshot::Sender<Result<RemoteConnection<S, TS>, TransportError>>,
        /// Why the node started this attempt (telemetry only).
        origin: NatAttemptOrigin,
    },
}

/// What the first authenticated packet of a handshake (`packet`, decrypted as
/// `decrypted`) leaves for the new session: nothing if it is the remote's
/// success ack, otherwise the packet itself, even one that does not decode
/// (the session reports it). `Err` is the remote's refusal.
///
/// An ack ends here, so it is metered here, like any other authenticated
/// inbound packet (#3999). The session meters what it is given.
fn packet_for_session(
    packet: PacketData<UnknownEncryption>,
    decrypted: &PacketData<SymmetricAES>,
    remote_addr: SocketAddr,
) -> Result<Option<PacketData<UnknownEncryption>>, Cow<'static, str>> {
    let Ok(message) = SymmetricMessage::deser(decrypted.data()) else {
        return Ok(Some(packet));
    };
    let outcome = match message.payload {
        SymmetricMessagePayload::AckConnection { result: Err(cause) } => Err(cause),
        SymmetricMessagePayload::AckConnection { result: Ok(_) }
        | SymmetricMessagePayload::AckConnectionV2 { .. } => Ok(None),
        SymmetricMessagePayload::ShortMessage { .. }
        | SymmetricMessagePayload::StreamFragment { .. }
        | SymmetricMessagePayload::NoOp
        | SymmetricMessagePayload::Ping { .. }
        | SymmetricMessagePayload::Pong { .. }
        | SymmetricMessagePayload::Upgrade(_) => return Ok(Some(packet)),
    };
    crate::transport::TRANSPORT_METRICS
        .record_packet_received(remote_addr, packet.data().len() as u64);
    outcome
}

/// Move the packets a handshake leaves for the session into the new
/// connection's channel, stamped as the listener stamps packets
/// (`InboundPacket`): `completing_packet`, then those buffered behind it.
/// Returns how many were forwarded; stops at the first that does not fit.
///
/// Intros are dropped: a hole punch can queue repeats of the remote's intro,
/// and a session never receives one.
///
/// They all get the one stamp of the moment they are forwarded: they arrived
/// during the handshake, before anything else on the new channel, so the
/// stamps on that channel still never decrease. The shared stamp counts
/// them as arriving together, which can raise the inbound concurrency
/// estimate of a new connection.
fn forward_handshake_buffered<T: TimeSource>(
    mut completing_packet: Option<PacketData<UnknownEncryption>>,
    next_inbound: &mut mpsc::Receiver<PacketData<UnknownEncryption>>,
    inbound_packet_tx: &mpsc::Sender<InboundPacket>,
    time_source: &T,
    remote_addr: SocketAddr,
) -> usize {
    let mut forwarded_count = 0;
    let queued_nanos = time_source.now_nanos();
    while let Some(packet) = completing_packet
        .take()
        .or_else(|| next_inbound.try_recv().ok())
    {
        if packet.is_intro_packet() {
            continue;
        }
        let packet = InboundPacket {
            packet,
            queued_nanos,
        };
        if inbound_packet_tx.try_send(packet).is_err() {
            tracing::warn!(
                peer_addr = %remote_addr,
                "Failed to forward handshake-buffered packet to connection channel (channel full)"
            );
            break;
        }
        forwarded_count += 1;
    }
    forwarded_count
}

/// The listener's end of a connection whose handshake completed.
struct InboundRemoteConnection {
    inbound_packet_sender: mpsc::Sender<InboundPacket>,
    /// The packet that completed the handshake, if it was not the remote's
    /// ack. The ack is sent once, so if it is lost or late the remote's first
    /// message completes the handshake, and the session must still get it.
    completing_packet: Option<PacketData<UnknownEncryption>>,
    /// The handshake's own channel, still open. The remote may send as soon
    /// as its side of the handshake completes (a ConnectRequest, say), and
    /// the listener queues those packets here until it takes the handshake's
    /// result, which can be after the handshake task ended. Emptying it in
    /// the task would lose the later ones, so only the listener does, in
    /// [`Self::into_session_sender`].
    handshake_packets: mpsc::Receiver<PacketData<UnknownEncryption>>,
}

impl InboundRemoteConnection {
    /// The new session's sender, with the packets the handshake left for the
    /// session already queued on it. The listener calls this right before it
    /// registers the session: it is the only sender on both channels, so no
    /// packet can arrive in between.
    fn into_session_sender<T: TimeSource>(
        mut self,
        time_source: &T,
        remote_addr: SocketAddr,
    ) -> mpsc::Sender<InboundPacket> {
        let forwarded_count = forward_handshake_buffered(
            self.completing_packet.take(),
            &mut self.handshake_packets,
            &self.inbound_packet_sender,
            time_source,
            remote_addr,
        );
        if forwarded_count > 0 {
            tracing::debug!(
                peer_addr = %remote_addr,
                forwarded_count,
                "Forwarded packets buffered during handshake to connection channel"
            );
        }
        self.inbound_packet_sender
    }
}

mod legacy_responder;
mod recv_errors;
mod stray_intro;
mod version_cmp;

/// Smoke tests pinning the contract the transport layer relies on from
/// `tokio::sync::mpsc`. These tests replace the wrapper-level tests that
/// were deleted along with `fast_channel.rs` in #3960 — they exercise the
/// same scenarios (basic send/recv, backpressure, sender clone, disconnect
/// detection, no-busy-loop wakeup, burst drain, multi-producer concurrency,
/// stress under contention, sender drop while receiver parked) directly
/// against the primitive the transport now uses, so any future regression
/// (e.g. swapping back to a wrapper that wedges) trips a clear unit test.
#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "bench"))]
pub mod mock_transport {
    #![allow(clippy::single_range_in_vec_init)]

    use std::{
        fmt::Debug,
        net::Ipv4Addr,
        ops::Range,
        sync::atomic::{AtomicU16, AtomicU64, AtomicUsize, Ordering},
    };

    use dashmap::DashMap;
    use futures::{TryStreamExt, stream::FuturesOrdered};
    use rand::{Rng, SeedableRng};
    use serde::{Serialize, de::DeserializeOwned};
    use tokio::sync::Mutex;
    use tracing::info;

    use super::*;
    #[allow(unused_imports)] // Used in some test configurations
    use crate::transport::packet_data::MAX_DATA_SIZE;

    #[test]
    fn test_handle_ack_connection_error() {
        let err_msg =
            "remote is using a different protocol version, expected version 1.2.3".to_string();
        match handle_ack_connection_error(err_msg.into()) {
            TransportError::ProtocolVersionMismatch { expected, actual } => {
                assert_eq!(expected, "1.2.3");
                assert_eq!(actual, PCK_VERSION);
            }
            TransportError::ChannelClosed
            | TransportError::ConnectionClosed(_)
            | TransportError::ConnectionEstablishmentFailure { .. }
            | TransportError::PeerVersionOutdated { .. }
            | TransportError::Udp(UdpError(UdpErrorKind::SendFailed(..)))
            | TransportError::OutboundStreamFailed(_)
            | TransportError::OutboundStreamInvalidLength(..)
            | TransportError::SendQueueFull(_)
            | TransportError::ConnectQueueFull(_)
            | TransportError::Udp(UdpError(UdpErrorKind::IO(_)))
            | TransportError::Other(_)
            | TransportError::Udp(UdpError(UdpErrorKind::PubKeyDecryptionError(_)))
            | TransportError::Udp(UdpError(UdpErrorKind::Serialization(_)))
            | TransportError::Quic(_) => {
                panic!("Expected ProtocolVersionMismatch error")
            }
        }

        // A refusal whose version is not a well-formed version is not carried
        // into the mismatch error (which is rendered as an install command).
        for bad in [
            "expected version 1.2.3 --git https://example.invalid/x",
            "expected version 1.2.3; echo hi",
            "expected version <b>1.2.3</b>",
            "expected version 1.2",
            "expected version ",
            "expected version 1.2.3-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ] {
            let err = handle_ack_connection_error(bad.to_string().into());
            assert!(
                matches!(
                    &err,
                    TransportError::ConnectionEstablishmentFailure { cause }
                        if !cause.contains("example.invalid") && !cause.contains("echo")
                ),
                "expected generic failure for {bad:?}, got {err:?}"
            );
        }

        let ok = handle_ack_connection_error("expected version 1.2.3-rc.1+b5".to_string().into());
        assert!(matches!(
            &ok,
            TransportError::ProtocolVersionMismatch { expected, .. } if expected == "1.2.3-rc.1+b5"
        ));
        // An OLDER peer refusing us is not a request for us to update: it must
        // not be reported as a version mismatch (which drives the "update
        // required" banner) and must not carry a downgrade install command.
        let older = handle_ack_connection_error("expected version 0.2.117".to_string().into());
        assert!(
            matches!(
                &older,
                TransportError::PeerVersionOutdated { peer_version } if peer_version == "0.2.117"
            ),
            "older peer must not be a ProtocolVersionMismatch, got {older:?}"
        );
        assert!(!older.to_string().contains("cargo install"));
        let long_other = "x".repeat(500);
        let err = handle_ack_connection_error(long_other.into());
        assert!(matches!(
            &err,
            TransportError::ConnectionEstablishmentFailure { cause } if cause.chars().count() == 64
        ));

        let err_msg_no_version = "remote is using a different protocol version".to_string();
        match handle_ack_connection_error(err_msg_no_version.clone().into()) {
            TransportError::ConnectionEstablishmentFailure { cause } => {
                assert_eq!(cause, err_msg_no_version);
            }
            TransportError::ChannelClosed
            | TransportError::ConnectionClosed(_)
            | TransportError::ProtocolVersionMismatch { .. }
            | TransportError::PeerVersionOutdated { .. }
            | TransportError::Udp(UdpError(UdpErrorKind::SendFailed(..)))
            | TransportError::OutboundStreamFailed(_)
            | TransportError::OutboundStreamInvalidLength(..)
            | TransportError::SendQueueFull(_)
            | TransportError::ConnectQueueFull(_)
            | TransportError::Udp(UdpError(UdpErrorKind::IO(_)))
            | TransportError::Other(_)
            | TransportError::Udp(UdpError(UdpErrorKind::PubKeyDecryptionError(_)))
            | TransportError::Udp(UdpError(UdpErrorKind::Serialization(_)))
            | TransportError::Quic(_) => {
                panic!("Expected ConnectionEstablishmentFailure error")
            }
        }
    }

    /// Channel mapping for mock socket communication between peers.
    pub type Channels = Arc<DashMap<SocketAddr, mpsc::UnboundedSender<MockDatagram>>>;

    /// A datagram on its way to a `MockSocket`.
    pub struct MockDatagram {
        from: SocketAddr,
        data: Vec<u8>,
        /// VirtualTime at which the packet becomes available (0 = immediate).
        available_at_nanos: u64,
        /// Tie-break between equal arrival times: the link model's own
        /// scheduling order, or the global send order without a link model.
        order: u64,
    }

    #[cfg(test)]
    impl MockDatagram {
        /// The datagram's bytes.
        pub(crate) fn data(&self) -> &[u8] {
            &self.data
        }
    }

    /// Send order for sockets without a link model.
    static SEND_ORDER: AtomicU64 = AtomicU64::new(0);

    /// How many queued packets `recv_from` moves off its channel per pass
    /// (code-style.md, per-iteration caps). It bounds the work of one pass, so
    /// a sender on another runtime thread cannot keep the loop draining
    /// indefinitely. The cost: delivery is in arrival order among parked
    /// packets only, so a due packet may be delivered ahead of one still in
    /// the channel that was due earlier. On the current-thread runtime the
    /// WAN bench uses, nothing is sent while the loop runs, so this cannot
    /// happen there.
    const MAX_INBOUND_DRAIN: usize = 64;

    /// Policy for simulating packet loss in mock transport.
    #[derive(Default, Clone)]
    pub enum PacketDropPolicy {
        /// Receive all packets without dropping
        #[default]
        ReceiveAll,
        /// Drop the packets randomly based on the factor (0.0 to 1.0)
        Factor(f64),
        /// Drop packets with the given packet index ranges
        Ranges(Vec<Range<usize>>),
    }

    /// Policy for simulating network delay in mock transport.
    #[derive(Clone, Default)]
    pub enum PacketDelayPolicy {
        /// No artificial delay (instant delivery)
        #[default]
        NoDelay,
        /// Fixed delay for all packets
        Fixed(Duration),
        /// Uniform random delay between min and max
        Uniform { min: Duration, max: Duration },
    }

    /// Mock socket implementation for testing transport without real network I/O.
    pub struct MockSocket {
        /// Inbound packets: (source_addr, data, available_at_nanos)
        inbound: Mutex<mpsc::UnboundedReceiver<MockDatagram>>,
        this: SocketAddr,
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        num_packets_sent: AtomicUsize,
        rng: std::sync::Mutex<rand::rngs::SmallRng>,
        channels: Channels,
        /// Optional VirtualTime for instant delay simulation in benchmarks.
        /// When set, packet delivery waits until VirtualTime reaches available_at_nanos.
        virtual_time: Option<crate::simulation::VirtualTime>,
        /// When set, the link model decides every packet's fate and replaces
        /// the drop and delay policies. Requires `virtual_time`.
        link: Option<Arc<crate::transport::link_model::LinkModel>>,
        /// Packets taken off `inbound` whose arrival time has not come yet,
        /// ordered by (arrival, order). Held on the socket so a `recv_from`
        /// cancelled while waiting (the listener polls it inside a
        /// `select!`) loses nothing, and ordered by arrival so a packet from
        /// one peer never waits behind a later-arriving one from another.
        /// Packets from one source never reorder: each is held to no earlier
        /// than the previous one from that source, which matters for
        /// `PacketDelayPolicy::Uniform` (the link model is FIFO per path
        /// already).
        pending_inbound: std::sync::Mutex<PendingInbound>,
        /// The sender this socket registered in `channels` under `this`.
        /// Weak, so the socket does not keep its own inbound channel open.
        /// On drop the socket removes `this` only while it still maps to
        /// this sender, so a socket started at the same address before this
        /// one is dropped (a node restarted at its address) keeps its entry.
        registered: mpsc::WeakUnboundedSender<MockDatagram>,
        /// A node-wide egress cap, as `DemuxSocket` holds with
        /// `total-bandwidth-limit`: unpaced sends are charged to it and paced
        /// ones send what they took. `None` for most tests.
        pub(crate) egress: Option<crate::transport::egress_cap::EgressCap>,
        /// Datagrams `recv_from` has returned (see [`Self::delivered`]).
        delivered: AtomicU64,
    }

    /// A VirtualTime sleep kept across `recv_from` calls.
    type PendingSleep = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

    /// A parked inbound packet: (arrival nanos, order, source, bytes).
    type ParkedPacket = std::cmp::Reverse<(u64, u64, SocketAddr, Vec<u8>)>;

    /// See `MockSocket::pending_inbound`.
    #[derive(Default)]
    struct PendingInbound {
        heap: std::collections::BinaryHeap<ParkedPacket>,
        last_arrival_from: std::collections::HashMap<SocketAddr, u64>,
        /// The sleep for the earliest parked packet, kept across calls so a
        /// re-entered or cancelled `recv_from` reuses it instead of
        /// registering another VirtualTime wakeup for the same deadline.
        /// When an earlier packet arrives and the deadline changes, the old
        /// sleep is dropped but its wakeup stays registered (VirtualTime has
        /// no deregistration): it costs one extra driver step and a spurious
        /// wake when its deadline passes, nothing else.
        wait: Option<(u64, PendingSleep)>,
    }

    impl MockSocket {
        /// Create a new MockSocket with the given configuration.
        pub async fn new(
            packet_drop_policy: PacketDropPolicy,
            packet_delay_policy: PacketDelayPolicy,
            addr: SocketAddr,
            channels: Channels,
        ) -> Self {
            let (outbound, inbound) = mpsc::unbounded_channel();
            let registered = outbound.downgrade();
            channels.insert(addr, outbound);
            static SEED: AtomicU64 = AtomicU64::new(0xfeedbeef);
            MockSocket {
                inbound: Mutex::new(inbound),
                this: addr,
                packet_drop_policy,
                packet_delay_policy,
                num_packets_sent: AtomicUsize::new(0),
                rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(
                    SEED.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
                )),
                channels,
                virtual_time: None,
                link: None,
                egress: None,
                pending_inbound: std::sync::Mutex::new(PendingInbound::default()),
                registered,
                delivered: AtomicU64::new(0),
            }
        }

        /// Create a new MockSocket with VirtualTime support for instant delay simulation.
        ///
        /// When `time_source` is provided, packet delays advance virtual time instead of
        /// waiting wall-clock time. This enables instant simulation of high-RTT scenarios.
        pub async fn with_time_source(
            packet_drop_policy: PacketDropPolicy,
            packet_delay_policy: PacketDelayPolicy,
            addr: SocketAddr,
            channels: Channels,
            time_source: Option<crate::simulation::VirtualTime>,
        ) -> Self {
            let (outbound, inbound) = mpsc::unbounded_channel();
            let registered = outbound.downgrade();
            channels.insert(addr, outbound);
            static SEED: AtomicU64 = AtomicU64::new(0xfeedbeef);
            MockSocket {
                inbound: Mutex::new(inbound),
                this: addr,
                packet_drop_policy,
                packet_delay_policy,
                num_packets_sent: AtomicUsize::new(0),
                rng: std::sync::Mutex::new(rand::rngs::SmallRng::seed_from_u64(
                    SEED.fetch_add(1, std::sync::atomic::Ordering::SeqCst),
                )),
                channels,
                virtual_time: time_source,
                link: None,
                egress: None,
                pending_inbound: std::sync::Mutex::new(PendingInbound::default()),
                registered,
                delivered: AtomicU64::new(0),
            }
        }
    }

    impl Socket for MockSocket {
        async fn bind(_addr: SocketAddr) -> Result<Self, std::io::Error> {
            unimplemented!()
        }

        async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            // Cancel-safe: every packet taken off the channel is parked in
            // `pending_inbound` before any await, and leaves it only when it
            // is delivered. Only this socket's listener calls recv_from.
            let mut inbound = self.inbound.try_lock().unwrap();
            loop {
                for _ in 0..MAX_INBOUND_DRAIN {
                    let Ok(packet) = inbound.try_recv() else {
                        break;
                    };
                    self.park_inbound(packet);
                }
                let next_at = self
                    .pending()
                    .heap
                    .peek()
                    .map(|std::cmp::Reverse((at, ..))| *at);
                match (next_at, &self.virtual_time) {
                    (Some(at), Some(vt)) if at > vt.now_nanos() => {
                        // Wait for its arrival time, unless something that
                        // may arrive earlier comes in first. `biased` keeps
                        // the polling order fixed for reproducibility.
                        let mut closed = false;
                        tokio::select! {
                            biased;
                            packet = inbound.recv() => match packet {
                                Some(packet) => self.park_inbound(packet),
                                None => closed = true,
                            },
                            _ = self.wait_until(vt, at) => {}
                        }
                        if closed {
                            self.wait_until(vt, at).await;
                        }
                    }
                    (Some(_), _) => {
                        let Some(std::cmp::Reverse((_, _, remote, packet))) =
                            self.pending().heap.pop()
                        else {
                            continue;
                        };
                        buf[..packet.len()].copy_from_slice(&packet[..]);
                        self.delivered.fetch_add(1, Ordering::Relaxed);
                        return Ok((packet.len(), remote));
                    }
                    (None, _) => match inbound.recv().await {
                        Some(packet) => self.park_inbound(packet),
                        None => {
                            tracing::error!(this = %self.this, "connection closed");
                            return Err(std::io::ErrorKind::ConnectionAborted.into());
                        }
                    },
                }
            }
        }

        fn egress_cap(&self) -> Option<&crate::transport::egress_cap::EgressCap> {
            self.egress.as_ref()
        }

        /// As `DemuxSocket`: the take pays for the datagram, and what it did
        /// not use goes back.
        async fn send_to_paced(
            &self,
            buf: &[u8],
            target: SocketAddr,
            take: crate::transport::egress_cap::EgressTake<'_>,
        ) -> std::io::Result<usize> {
            let sent = self.send_unmetered(buf, target).await?;
            take.sent(sent);
            Ok(sent)
        }

        /// Charged to the egress cap, if any, as `DemuxSocket` charges an
        /// unpaced send.
        async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            let sent = self.send_unmetered(buf, target).await?;
            if let Some(cap) = &self.egress {
                cap.charge_unpaced(sent);
            }
            Ok(sent)
        }

        fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            let sent = if self.link.is_some() {
                self.send_via_link(buf, target)?
            } else {
                let (_delay, available_at_nanos) = self.compute_delay_and_timestamp();
                self.send_packet_internal(buf, target, available_at_nanos)?
            };
            if let Some(cap) = &self.egress {
                cap.charge_unpaced(sent);
            }
            Ok(sent)
        }
    }

    impl MockSocket {
        /// Datagrams handed to this socket's reader so far. Once it equals
        /// the number sent to the socket, the listener has read them all.
        #[cfg(test)]
        pub(crate) fn delivered(&self) -> u64 {
            self.delivered.load(Ordering::Relaxed)
        }

        /// Datagrams this socket has sent, including those to addresses no
        /// socket listens at.
        #[cfg(test)]
        pub(crate) fn sent(&self) -> usize {
            self.num_packets_sent.load(Ordering::Relaxed)
        }

        /// A send through the link or the channels, not charged to the cap.
        async fn send_unmetered(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            if self.link.is_some() {
                let result = self.send_via_link(buf, target);
                tokio::task::yield_now().await;
                return result;
            }
            let (delay, available_at_nanos) = self.compute_delay_and_timestamp();

            // Send packet with delivery timestamp (don't advance VirtualTime here)
            let result = self.send_packet_internal(buf, target, available_at_nanos);

            // For non-VirtualTime with delay, use wall-clock sleep
            if self.virtual_time.is_none() && !delay.is_zero() {
                tokio::time::sleep(delay).await;
            } else {
                // Just yield to let receiver process
                tokio::task::yield_now().await;
            }

            result
        }

        fn pending(&self) -> std::sync::MutexGuard<'_, PendingInbound> {
            self.pending_inbound
                .lock()
                .unwrap_or_else(|e| e.into_inner())
        }

        fn park_inbound(&self, packet: MockDatagram) {
            let mut pending = self.pending();
            let last = pending.last_arrival_from.entry(packet.from).or_insert(0);
            let at = packet.available_at_nanos.max(*last);
            *last = at;
            pending.heap.push(std::cmp::Reverse((
                at,
                packet.order,
                packet.from,
                packet.data,
            )));
        }

        /// Resolves once VirtualTime reaches `at`, reusing the sleep left by
        /// an earlier call for the same deadline.
        fn wait_until<'a>(
            &'a self,
            vt: &'a crate::simulation::VirtualTime,
            at: u64,
        ) -> impl std::future::Future<Output = ()> + 'a {
            std::future::poll_fn(move |cx| {
                let mut pending = self.pending();
                if pending.wait.as_ref().map(|(deadline, _)| *deadline) != Some(at) {
                    pending.wait = Some((at, vt.sleep_until(at)));
                }
                let Some((_, sleep)) = pending.wait.as_mut() else {
                    return std::task::Poll::Pending;
                };
                let ready = sleep.as_mut().poll(cx);
                if ready.is_ready() {
                    pending.wait = None;
                }
                ready
            })
        }

        /// Route a packet through the link model, which decides whether and
        /// when it arrives. A dropped packet still reports success, like UDP.
        fn send_via_link(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            let (Some(link), Some(vt)) = (&self.link, &self.virtual_time) else {
                return Err(std::io::ErrorKind::Unsupported.into());
            };
            assert!(self.this != target, "cannot send to self");
            // No socket at the target: nothing to deliver to, so the link
            // does not record a delivery that never happens.
            let Some(sender) = self.channels.get(&target).map(|v| v.value().clone()) else {
                return Ok(0);
            };
            for arrival in link.on_send(vt.now_nanos(), self.this, target, buf) {
                sender
                    .send(MockDatagram {
                        from: self.this,
                        data: buf.to_vec(),
                        available_at_nanos: arrival.at_nanos,
                        order: arrival.seq,
                    })
                    .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            }
            Ok(buf.len())
        }

        /// Compute delay and delivery timestamp based on packet delay policy.
        fn compute_delay_and_timestamp(&self) -> (Duration, u64) {
            let delay = match &self.packet_delay_policy {
                PacketDelayPolicy::NoDelay => Duration::ZERO,
                PacketDelayPolicy::Fixed(delay) => *delay,
                PacketDelayPolicy::Uniform { min, max } => {
                    let range = max.as_nanos().saturating_sub(min.as_nanos());
                    if range == 0 {
                        *min
                    } else {
                        let random_nanos = {
                            let mut rng = self.rng.try_lock().unwrap();
                            rng.random::<u128>() % range
                        };
                        *min + Duration::from_nanos(random_nanos as u64)
                    }
                }
            };

            // Calculate delivery timestamp based on current VirtualTime + delay
            let available_at_nanos = if let Some(ref vt) = self.virtual_time {
                vt.now_nanos() + delay.as_nanos() as u64
            } else {
                0 // No VirtualTime, deliver immediately
            };

            (delay, available_at_nanos)
        }

        /// Internal packet send with explicit delivery timestamp.
        fn send_packet_internal(
            &self,
            buf: &[u8],
            target: SocketAddr,
            available_at_nanos: u64,
        ) -> std::io::Result<usize> {
            let packet_idx = self.num_packets_sent.fetch_add(1, Ordering::Release);
            match &self.packet_drop_policy {
                PacketDropPolicy::ReceiveAll => {}
                PacketDropPolicy::Factor(factor) => {
                    if *factor > self.rng.try_lock().unwrap().random::<f64>() {
                        tracing::trace!(id=%packet_idx, %self.this, "drop packet");
                        return Ok(buf.len());
                    }
                }
                PacketDropPolicy::Ranges(ranges) => {
                    if ranges.iter().any(|r| r.contains(&packet_idx)) {
                        tracing::trace!(id=%packet_idx, %self.this, "drop packet");
                        return Ok(buf.len());
                    }
                }
            }

            assert!(self.this != target, "cannot send to self");
            let Some(sender) = self.channels.get(&target).map(|v| v.value().clone()) else {
                return Ok(0);
            };
            sender
                .send(MockDatagram {
                    from: self.this,
                    data: buf.to_vec(),
                    available_at_nanos,
                    order: SEND_ORDER.fetch_add(1, Ordering::Relaxed),
                })
                .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
            Ok(buf.len())
        }
    }

    impl Drop for MockSocket {
        fn drop(&mut self) {
            // Only this socket's own registration: a newer socket at the same
            // address may already have replaced it.
            if let Some(ours) = self.registered.upgrade() {
                self.channels
                    .remove_if(&self.this, |_, sender| sender.same_channel(&ours));
            }
        }
    }

    /// Create a mock peer connection for testing/benchmarking.
    ///
    /// Returns the peer's public key, outbound connection handler, and socket address.
    pub async fn create_mock_peer(
        packet_drop_policy: PacketDropPolicy,
        channels: Channels,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket>,
        SocketAddr,
    )> {
        create_mock_peer_internal(
            packet_drop_policy,
            PacketDelayPolicy::NoDelay,
            false,
            channels,
            None,
            None,
        )
        .await
        .map(|(pk, (o, _), s)| (pk, o, s))
    }

    /// Create a mock peer connection with custom delay policy for testing/benchmarking.
    ///
    /// Returns the peer's public key, outbound connection handler, and socket address.
    pub async fn create_mock_peer_with_delay(
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        channels: Channels,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket>,
        SocketAddr,
    )> {
        create_mock_peer_internal(
            packet_drop_policy,
            packet_delay_policy,
            false,
            channels,
            None,
            None,
        )
        .await
        .map(|(pk, (o, _), s)| (pk, o, s))
    }

    /// Create a mock peer connection with custom delay and bandwidth limit for testing/benchmarking.
    ///
    /// Returns the peer's public key, outbound connection handler, and socket address.
    pub async fn create_mock_peer_with_bandwidth(
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        channels: Channels,
        bandwidth_limit: Option<usize>,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket>,
        SocketAddr,
    )> {
        create_mock_peer_internal(
            packet_drop_policy,
            packet_delay_policy,
            false,
            channels,
            bandwidth_limit,
            None,
        )
        .await
        .map(|(pk, (o, _), s)| (pk, o, s))
    }

    /// Create a mock peer connection with virtual time support for benchmarking.
    ///
    /// When `time_source` is provided, the entire transport stack uses VirtualTime
    /// for all timing operations. Delays advance virtual time instead of waiting
    /// real time. This enables instant simulation of high-RTT scenarios
    /// (e.g., 300ms RTT completes in ~1ms wall time).
    ///
    /// Returns the peer's public key, outbound connection handler, and socket address.
    pub async fn create_mock_peer_with_virtual_time(
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        channels: Channels,
        time_source: crate::simulation::VirtualTime,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket, crate::simulation::VirtualTime>,
        SocketAddr,
    )> {
        create_mock_peer_internal_vt(
            packet_drop_policy,
            packet_delay_policy,
            false,
            channels,
            None,
            Some(time_source),
        )
        .await
        .map(|(pk, (o, _), s)| (pk, o, s))
    }

    /// Create a mock gateway connection for testing/benchmarking.
    ///
    /// Returns the gateway's public key, outbound handler, inbound connection receiver, and socket address.
    pub async fn create_mock_gateway(
        packet_drop_policy: PacketDropPolicy,
        channels: Channels,
    ) -> Result<
        (
            TransportPublicKey,
            (
                OutboundConnectionHandler<MockSocket>,
                mpsc::Receiver<PeerConnection<MockSocket>>,
            ),
            SocketAddr,
        ),
        anyhow::Error,
    > {
        create_mock_peer_internal(
            packet_drop_policy,
            PacketDelayPolicy::NoDelay,
            true,
            channels,
            None,
            None,
        )
        .await
    }

    /// A gateway on `vt`, returned with its socket so a test can wait until
    /// the listener has read every datagram sent to it
    /// ([`MockSocket::delivered`]).
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    pub(crate) async fn create_mock_gateway_on(
        channels: Channels,
        vt: crate::simulation::VirtualTime,
    ) -> (
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket, crate::simulation::VirtualTime>,
        mpsc::Receiver<PeerConnection<MockSocket, crate::simulation::VirtualTime>>,
        SocketAddr,
        Arc<MockSocket>,
    ) {
        let keypair = TransportKeypair::new();
        let public = keypair.public.clone();
        let port = MOCK_PEER_PORT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
        let socket = Arc::new(
            MockSocket::with_time_source(
                PacketDropPolicy::ReceiveAll,
                PacketDelayPolicy::NoDelay,
                addr,
                channels,
                Some(vt.clone()),
            )
            .await,
        );
        let (handler, conns) = OutboundConnectionHandler::new_test_with_congestion_config(
            addr,
            socket.clone(),
            keypair,
            true,
            None,
            vt,
            None,
        )
        .expect("failed to create gateway");
        (public, handler, conns, addr, socket)
    }

    /// Deliver `data` to the socket at `to` as if sent from `from`, which
    /// need not be a registered address (an unauthenticated source).
    #[cfg(test)]
    pub(crate) fn inject_datagram(
        channels: &Channels,
        to: SocketAddr,
        from: SocketAddr,
        data: &[u8],
    ) {
        channels
            .get(&to)
            .expect("a socket is listening at the target")
            .send(MockDatagram {
                from,
                data: data.to_vec(),
                available_at_nanos: 0,
                order: SEND_ORDER.fetch_add(1, Ordering::Relaxed),
            })
            .expect("the socket is open");
    }

    /// A mock node, a gateway or not, at a caller-chosen `addr` with a
    /// caller-chosen `keypair`, so a test can stop a node and start another
    /// at the same address with the same or a different key. Returns its
    /// outbound handler and its accepted inbound connections.
    pub async fn create_mock_node_at_addr(
        gateway: bool,
        addr: SocketAddr,
        keypair: TransportKeypair,
        channels: Channels,
    ) -> anyhow::Result<(
        OutboundConnectionHandler<MockSocket>,
        mpsc::Receiver<PeerConnection<MockSocket>>,
    )> {
        let socket = Arc::new(
            MockSocket::new(
                PacketDropPolicy::ReceiveAll,
                PacketDelayPolicy::NoDelay,
                addr,
                channels,
            )
            .await,
        );
        Ok(OutboundConnectionHandler::new_test(
            addr, socket, keypair, gateway,
        )?)
    }

    /// Create a mock (non-gateway) peer whose version-carrying-ack floor (#5161)
    /// is overridden, with a caller-chosen packet-drop policy.
    ///
    /// Both parameters are needed together for the peer-to-peer arm:
    /// `create_mock_gateway_with_ack_floor` hardcodes `gateway = true`, so
    /// without this no NAT-traversal pair could carry a floor override — and the
    /// drop policy is what forces the intro/ack RACE that arm exists to handle.
    pub async fn create_mock_peer_with_ack_floor(
        packet_drop_policy: PacketDropPolicy,
        channels: Channels,
        ack_version_floor_override: Option<(u8, u8, u16)>,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket>,
        SocketAddr,
    )> {
        create_mock_peer_internal(
            packet_drop_policy,
            PacketDelayPolicy::NoDelay,
            false,
            channels,
            None,
            ack_version_floor_override,
        )
        .await
        .map(|(pk, (o, _), s)| (pk, o, s))
    }

    /// Create a mock gateway whose version-carrying-ack floor (#5161) is
    /// overridden, so a test can exercise BOTH sides of the gate without
    /// depending on the crate's current version.
    pub async fn create_mock_gateway_with_ack_floor(
        channels: Channels,
        ack_version_floor_override: Option<(u8, u8, u16)>,
    ) -> Result<
        (
            TransportPublicKey,
            (
                OutboundConnectionHandler<MockSocket>,
                mpsc::Receiver<PeerConnection<MockSocket>>,
            ),
            SocketAddr,
        ),
        anyhow::Error,
    > {
        create_mock_peer_internal(
            PacketDropPolicy::ReceiveAll,
            PacketDelayPolicy::NoDelay,
            true,
            channels,
            None,
            ack_version_floor_override,
        )
        .await
    }

    /// One port allocator for every mock-peer constructor, so peers built by
    /// different constructors never share an address (a collision could let
    /// an address-keyed assertion pass on another test's traffic).
    static MOCK_PEER_PORT: AtomicU16 = AtomicU16::new(25000);

    #[allow(clippy::too_many_arguments)]
    async fn create_mock_peer_internal(
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        gateway: bool,
        channels: Channels,
        bandwidth_limit: Option<usize>,
        ack_version_floor_override: Option<(u8, u8, u16)>,
    ) -> Result<
        (
            TransportPublicKey,
            (
                OutboundConnectionHandler<MockSocket>,
                mpsc::Receiver<PeerConnection<MockSocket>>,
            ),
            SocketAddr,
        ),
        anyhow::Error,
    > {
        let peer_keypair = TransportKeypair::new();
        let peer_pub = peer_keypair.public.clone();
        let port = MOCK_PEER_PORT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let socket = Arc::new(
            MockSocket::new(
                packet_drop_policy,
                packet_delay_policy,
                (Ipv4Addr::LOCALHOST, port).into(),
                channels,
            )
            .await,
        );
        let (peer_conn, inbound_conn) = OutboundConnectionHandler::new_test_with_options(
            (Ipv4Addr::LOCALHOST, port).into(),
            socket,
            peer_keypair,
            gateway,
            bandwidth_limit,
            ack_version_floor_override,
        )
        .expect("failed to create peer");
        Ok((
            peer_pub,
            (peer_conn, inbound_conn),
            (Ipv4Addr::LOCALHOST, port).into(),
        ))
    }

    /// Internal function with VirtualTime support for instant delay simulation.
    ///
    /// When time_source is provided, the entire transport stack uses VirtualTime
    /// for all timing operations (MockSocket delays, protocol timers, retransmit checks).
    async fn create_mock_peer_internal_vt(
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        gateway: bool,
        channels: Channels,
        bandwidth_limit: Option<usize>,
        time_source: Option<crate::simulation::VirtualTime>,
    ) -> Result<
        (
            TransportPublicKey,
            (
                OutboundConnectionHandler<MockSocket, crate::simulation::VirtualTime>,
                mpsc::Receiver<PeerConnection<MockSocket, crate::simulation::VirtualTime>>,
            ),
            SocketAddr,
        ),
        anyhow::Error,
    > {
        create_mock_peer_internal_vt_with_congestion(
            packet_drop_policy,
            packet_delay_policy,
            gateway,
            channels,
            bandwidth_limit,
            time_source,
            None,
            None,
            None,
        )
        .await
    }

    /// Internal function with VirtualTime and congestion control support.
    ///
    /// This is the most flexible internal peer creation function, supporting:
    /// - VirtualTime for instant delay simulation
    /// - Custom congestion control algorithm selection (BBR or LEDBAT)
    #[allow(clippy::too_many_arguments)]
    async fn create_mock_peer_internal_vt_with_congestion(
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        gateway: bool,
        channels: Channels,
        bandwidth_limit: Option<usize>,
        time_source: Option<crate::simulation::VirtualTime>,
        congestion_config: Option<CongestionControlConfig>,
        link: Option<Arc<crate::transport::link_model::LinkModel>>,
        cap_rate: Option<u64>,
    ) -> Result<
        (
            TransportPublicKey,
            (
                OutboundConnectionHandler<MockSocket, crate::simulation::VirtualTime>,
                mpsc::Receiver<PeerConnection<MockSocket, crate::simulation::VirtualTime>>,
            ),
            SocketAddr,
        ),
        anyhow::Error,
    > {
        let peer_keypair = TransportKeypair::new();
        let peer_pub = peer_keypair.public.clone();
        let port = MOCK_PEER_PORT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);

        // Use provided time source or create a new one
        let vt = time_source.unwrap_or_default();

        let mut socket = MockSocket::with_time_source(
            packet_drop_policy,
            packet_delay_policy,
            (Ipv4Addr::LOCALHOST, port).into(),
            channels,
            Some(vt.clone()),
        )
        .await;
        socket.link = link;
        socket.egress =
            cap_rate.map(|rate| crate::transport::egress_cap::EgressCap::new(rate, vt.clone()));
        let socket = Arc::new(socket);

        // Use the same VirtualTime for both MockSocket and protocol layer
        let (peer_conn, inbound_conn) = OutboundConnectionHandler::new_test_with_congestion_config(
            (Ipv4Addr::LOCALHOST, port).into(),
            socket,
            peer_keypair,
            gateway,
            bandwidth_limit,
            vt,
            congestion_config,
        )
        .expect("failed to create peer");
        Ok((
            peer_pub,
            (peer_conn, inbound_conn),
            (Ipv4Addr::LOCALHOST, port).into(),
        ))
    }

    /// Create a mock peer connection with VirtualTime and custom congestion control.
    ///
    /// This function supports selecting the congestion control algorithm
    /// for benchmarking purposes. Pass `None` for `congestion_config` to use the
    /// default (`CongestionControlAlgorithm::default()`, FixedRate).
    ///
    /// Returns the peer's public key, outbound connection handler, and socket address.
    pub async fn create_mock_peer_with_congestion_config(
        packet_drop_policy: PacketDropPolicy,
        packet_delay_policy: PacketDelayPolicy,
        channels: Channels,
        time_source: crate::simulation::VirtualTime,
        congestion_config: Option<CongestionControlConfig>,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket, crate::simulation::VirtualTime>,
        SocketAddr,
    )> {
        create_mock_peer_internal_vt_with_congestion(
            packet_drop_policy,
            packet_delay_policy,
            false,
            channels,
            None,
            Some(time_source),
            congestion_config,
            None,
            None,
        )
        .await
        .map(|(pk, (o, _), s)| (pk, o, s))
    }

    /// Create a mock peer whose every packet goes through `link`, a shared
    /// [`LinkModel`](crate::transport::link_model::LinkModel) that applies a
    /// bottleneck queue, propagation delay, loss and scheduled spikes on
    /// virtual time. The socket's own drop and delay policies are unused.
    pub async fn create_mock_peer_with_link_model(
        link: Arc<crate::transport::link_model::LinkModel>,
        channels: Channels,
        time_source: crate::simulation::VirtualTime,
        congestion_config: Option<CongestionControlConfig>,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket, crate::simulation::VirtualTime>,
        SocketAddr,
    )> {
        create_mock_peer_with_link_model_and_cap(
            link,
            channels,
            time_source,
            congestion_config,
            None,
        )
        .await
    }

    /// [`create_mock_peer_with_link_model`] with a node-wide egress cap at
    /// `cap_rate` bytes per second on the socket, as `total-bandwidth-limit`
    /// gives a real node.
    pub async fn create_mock_peer_with_link_model_and_cap(
        link: Arc<crate::transport::link_model::LinkModel>,
        channels: Channels,
        time_source: crate::simulation::VirtualTime,
        congestion_config: Option<CongestionControlConfig>,
        cap_rate: Option<u64>,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket, crate::simulation::VirtualTime>,
        SocketAddr,
    )> {
        create_mock_peer_internal_vt_with_congestion(
            PacketDropPolicy::ReceiveAll,
            PacketDelayPolicy::NoDelay,
            false,
            channels,
            None,
            Some(time_source),
            congestion_config,
            Some(link),
            cap_rate,
        )
        .await
        .map(|(pk, (o, _), s)| (pk, o, s))
    }

    #[cfg(test)]
    mod link_socket_tests {
        use futures::FutureExt;

        use super::*;
        use crate::simulation::VirtualTime;
        use crate::transport::link_model::{HostLink, LinkEvent, LinkModel, Loss};

        async fn linked_socket(
            channels: &Channels,
            vt: &VirtualTime,
            link: &Arc<LinkModel>,
        ) -> (MockSocket, SocketAddr) {
            let port = MOCK_PEER_PORT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
            let mut socket = MockSocket::with_time_source(
                PacketDropPolicy::ReceiveAll,
                PacketDelayPolicy::NoDelay,
                addr,
                channels.clone(),
                Some(vt.clone()),
            )
            .await;
            socket.link = Some(link.clone());
            (socket, addr)
        }

        fn fixture() -> (VirtualTime, Arc<LinkModel>, Channels) {
            let link = LinkModel::new(
                HostLink {
                    uplink_bps: 0,
                    queue_bytes: 0,
                    one_way_delay: Duration::from_millis(100),
                    loss: Loss::None,
                },
                1,
            );
            (
                VirtualTime::new(),
                Arc::new(link),
                Arc::new(crate::util::compact_dashmap()),
            )
        }

        /// The listener polls `recv_from` inside a `select!`, so it is
        /// routinely dropped while waiting for a packet's arrival time.
        #[tokio::test]
        async fn recv_from_keeps_a_packet_when_cancelled_mid_wait() {
            let (vt, link, channels) = fixture();
            let (a, a_addr) = linked_socket(&channels, &vt, &link).await;
            let (b, b_addr) = linked_socket(&channels, &vt, &link).await;
            a.send_to(b"hello", b_addr).await.unwrap();
            let mut buf = [0u8; 64];
            assert!(
                b.recv_from(&mut buf).now_or_never().is_none(),
                "not due for 100 ms"
            );
            vt.advance(Duration::from_millis(100));
            let (n, from) = b
                .recv_from(&mut buf)
                .now_or_never()
                .expect("due now, and must not have been lost by the cancelled call")
                .unwrap();
            assert_eq!((&buf[..n], from), (&b"hello"[..], a_addr));
        }

        /// `PacketDelayPolicy::Uniform` draws an independent delay per packet,
        /// but packets from one source must still arrive in the order sent.
        #[tokio::test]
        async fn uniform_delay_keeps_each_sources_order() {
            let vt = VirtualTime::new();
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let mut sockets = Vec::new();
            for _ in 0..2 {
                let port = MOCK_PEER_PORT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
                let socket = MockSocket::with_time_source(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::Uniform {
                        min: Duration::from_millis(1),
                        max: Duration::from_millis(100),
                    },
                    addr,
                    channels.clone(),
                    Some(vt.clone()),
                )
                .await;
                sockets.push((socket, addr));
            }
            let (a, _) = &sockets[0];
            let (b, b_addr) = &sockets[1];
            for i in 0..50u8 {
                a.send_to(&[i], *b_addr).await.unwrap();
            }
            vt.advance(Duration::from_millis(200));
            let mut buf = [0u8; 8];
            let got: Vec<u8> = (0..50)
                .map(|_| {
                    let (n, _) = b.recv_from(&mut buf).now_or_never().expect("due").unwrap();
                    assert_eq!(n, 1);
                    buf[0]
                })
                .collect();
            assert_eq!(got, (0..50).collect::<Vec<u8>>());
        }

        /// Re-entering `recv_from` for the same not-yet-due packet reuses one
        /// VirtualTime wakeup instead of registering a new one each time.
        #[tokio::test]
        async fn waiting_recv_from_registers_one_wakeup_per_deadline() {
            let (vt, link, channels) = fixture();
            let (a, _) = linked_socket(&channels, &vt, &link).await;
            let (b, b_addr) = linked_socket(&channels, &vt, &link).await;
            a.send_to(b"x", b_addr).await.unwrap();
            let mut buf = [0u8; 8];
            let before = vt.pending_wakeup_count();
            for _ in 0..10 {
                assert!(b.recv_from(&mut buf).now_or_never().is_none());
            }
            assert_eq!(vt.pending_wakeup_count(), before + 1);
        }

        /// Equal arrival times are ordered by the link model's sequence
        /// number, not by the order the packets reached the channel (two
        /// concurrent `send_to` calls can enqueue in the opposite order to
        /// the one the model decided).
        #[tokio::test]
        async fn equal_arrivals_follow_the_models_order_not_the_channels() {
            let (vt, link, channels) = fixture();
            let (_b, b_addr) = linked_socket(&channels, &vt, &link).await;
            let b = &_b;
            // A sorts after C by address, so neither address nor channel
            // order can produce the expected result; only `order` can.
            let a_addr: SocketAddr = (Ipv4Addr::LOCALHOST, 2).into();
            let c_addr: SocketAddr = (Ipv4Addr::LOCALHOST, 1).into();
            let tx = channels.get(&b_addr).unwrap().value().clone();
            for (from, data, order) in [(c_addr, b"second", 8), (a_addr, b"first!", 7)] {
                tx.send(MockDatagram {
                    from,
                    data: data.to_vec(),
                    available_at_nanos: 100,
                    order,
                })
                .unwrap();
            }
            vt.advance(Duration::from_nanos(100));
            let mut buf = [0u8; 8];
            for (want, from) in [(&b"first!"[..], a_addr), (&b"second"[..], c_addr)] {
                let (n, got_from) = b.recv_from(&mut buf).now_or_never().expect("due").unwrap();
                assert_eq!((&buf[..n], got_from), (want, from));
            }
        }

        /// FIFO is per path: a packet from one peer must not wait behind a
        /// later-arriving packet from another.
        #[tokio::test]
        async fn a_delayed_packet_does_not_block_another_peers_earlier_one() {
            let (vt, link, channels) = fixture();
            let (a, a_addr) = linked_socket(&channels, &vt, &link).await;
            let (b, b_addr) = linked_socket(&channels, &vt, &link).await;
            let (c, c_addr) = linked_socket(&channels, &vt, &link).await;
            link.schedule(LinkEvent::DelaySpike {
                start: Duration::ZERO,
                duration: Duration::from_secs(1),
                extra_delay: Duration::from_secs(1),
                from: Some(a_addr),
            });
            a.send_to(b"late", b_addr).await.unwrap();
            c.send_to(b"early", b_addr).await.unwrap();
            let mut buf = [0u8; 64];
            vt.advance(Duration::from_millis(100));
            let (n, from) = b.recv_from(&mut buf).now_or_never().expect("due").unwrap();
            assert_eq!((&buf[..n], from), (&b"early"[..], c_addr));
            assert!(b.recv_from(&mut buf).now_or_never().is_none());
            vt.advance(Duration::from_secs(1));
            let (n, from) = b.recv_from(&mut buf).now_or_never().expect("due").unwrap();
            assert_eq!((&buf[..n], from), (&b"late"[..], a_addr));
        }
    }

    // Test infrastructure for multi-peer communication tests (reserved for future use)
    #[allow(dead_code)]
    trait TestFixture: Clone + Send + Sync + 'static {
        type Message: DeserializeOwned + Serialize + Send + Debug + 'static;
        fn expected_iterations(&self) -> usize;
        fn gen_msg(&mut self) -> Self::Message;
        fn assert_message_ok(&self, peer_idx: usize, msg: Self::Message) -> bool;
    }

    #[allow(dead_code)]
    struct TestConfig {
        packet_drop_policy: PacketDropPolicy,
        peers: usize,
        wait_time: Duration,
    }

    impl Default for TestConfig {
        fn default() -> Self {
            Self {
                packet_drop_policy: PacketDropPolicy::ReceiveAll,
                peers: 2,
                wait_time: Duration::from_secs(10), // Increased for CI reliability
            }
        }
    }

    #[allow(dead_code)]
    async fn run_test<G: TestFixture>(
        config: TestConfig,
        generators: Vec<G>,
    ) -> anyhow::Result<()> {
        assert_eq!(generators.len(), config.peers);
        let mut peer_keys_and_addr = vec![];
        let mut peer_conns = vec![];
        let channels = Arc::new(crate::util::compact_dashmap());
        for _ in 0..config.peers {
            let (peer_pub, peer, peer_addr) =
                create_mock_peer(config.packet_drop_policy.clone(), channels.clone()).await?;
            peer_keys_and_addr.push((peer_pub, peer_addr));
            peer_conns.push(peer);
        }

        let mut tasks = vec![];
        let barrier = Arc::new(tokio::sync::Barrier::new(config.peers));
        for (i, (mut peer, test_generator)) in peer_conns.into_iter().zip(generators).enumerate() {
            let mut peer_keys_and_addr = peer_keys_and_addr.clone();
            peer_keys_and_addr.remove(i);
            let barrier_cp = barrier.clone();
            let peer = GlobalExecutor::spawn(async move {
                let mut conns = FuturesOrdered::new();
                let mut establish_conns = Vec::new();
                barrier_cp.wait().await;
                for (peer_pub, peer_addr) in &peer_keys_and_addr {
                    let peer_conn = tokio::time::timeout(
                        Duration::from_secs(30), // Increased connection timeout for CI reliability
                        peer.connect(peer_pub.clone(), *peer_addr).await,
                    );
                    establish_conns.push(peer_conn);
                }
                let connections = futures::future::try_join_all(establish_conns)
                    .await?
                    .into_iter()
                    .collect::<Result<Vec<_>, _>>()?;
                // additional wait time so we can clear up any additional messages that may need to be sent
                let extra_wait = if config.wait_time.as_secs() > 10 {
                    Duration::from_secs(3)
                } else {
                    Duration::from_millis(200)
                };
                for ((_, peer_addr), mut peer_conn) in
                    peer_keys_and_addr.into_iter().zip(connections)
                {
                    let mut test_gen_cp = test_generator.clone();
                    conns.push_back(async move {
                        let mut messages = vec![];
                        let mut to = tokio::time::interval(config.wait_time);
                        to.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                        to.tick().await;
                        let start = tokio::time::Instant::now();
                        let iters = test_gen_cp.expected_iterations();
                        while messages.len() < iters {
                            peer_conn.send(test_gen_cp.gen_msg()).await?;
                            let msg = tokio::select! {
                                _ = to.tick() => {
                                    return Err::<_, anyhow::Error>(
                                        anyhow::anyhow!(
                                            "timeout waiting for messages, total time: {time:.2}; done iters {iter}",
                                            time = start.elapsed().as_secs_f64(),
                                            iter = messages.len()
                                        )
                                    );
                                }
                                msg = peer_conn.recv() => {
                                    msg
                                }
                            };
                            match msg {
                                Ok(msg) => {
                                    let output_as_str: G::Message = bincode::deserialize(&msg)?;
                                    messages.push(output_as_str);
                                    info!("{peer_addr:?} received {} messages", messages.len());
                                }
                                Err(error) => {
                                    tracing::error!(%error, "error receiving message");
                                    return Err(error.into());
                                }
                            }
                        }
                        let _sent = peer_conn.send(test_gen_cp.gen_msg()).await;

                        tracing::info!(%peer_addr, "finished");
                        let _recv = tokio::time::timeout(extra_wait, peer_conn.recv()).await;
                        Ok(messages)
                    });
                }
                let results = conns.try_collect::<Vec<_>>().await?;
                Ok::<_, anyhow::Error>((results, test_generator))
            });
            tasks.push(peer);
        }

        let all_results = futures::future::try_join_all(tasks)
            .await?
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        for (peer_results, test_gen) in all_results {
            for (idx, result) in peer_results.into_iter().enumerate() {
                assert_eq!(result.len(), test_gen.expected_iterations());
                for msg in result {
                    assert!(test_gen.assert_message_ok(idx, msg));
                }
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn simulate_nat_traversal() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(Default::default(), channels).await?;

        // Expected negotiated version is our own compiled PROTOC_VERSION, since
        // both mock peers run the same build.
        let expected_version = version_cmp::parse_version_bytes(&PROTOC_VERSION).version;

        let peer_b = GlobalExecutor::spawn(async move {
            let peer_a_conn = peer_b.connect(peer_a_pub, peer_a_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(500), peer_a_conn).await??;
            Ok::<_, anyhow::Error>(conn.remote_version())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(peer_b_pub, peer_b_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(500), peer_b_conn).await??;
            Ok::<_, anyhow::Error>(conn.remote_version())
        });

        let (a, b) = tokio::try_join!(peer_a, peer_b)?;
        let a_version = a?;
        let b_version = b?;

        // This is a symmetric peer-to-peer hole-punch (no gateway), so each side
        // captures the remote version while parsing the other's intro packet on
        // the RemoteInbound path. Whichever side races ahead to the AckConnection
        // path instead reports None here, because both mock peers run this build
        // and this build is below `GATEWAY_ACK_VERSION_MIN_VERSION` — so we
        // require any captured version to match and at least one side to capture
        // it. `nat_traversal_ack_racer_learns_version_from_the_ack` is the test
        // that forces that race deliberately, with the floor overridden, and
        // shows the ack now carries a version for the racing side (#5161).
        for v in [a_version, b_version].into_iter().flatten() {
            assert_eq!(v, expected_version);
        }
        assert!(
            a_version.is_some() || b_version.is_some(),
            "at least one side should capture the remote protocol version on the RemoteInbound path"
        );
        Ok(())
    }

    #[ignore = "should be fixed"]
    #[tokio::test]
    async fn simulate_nat_traversal_drop_first_packets_for_all() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(PacketDropPolicy::Ranges(vec![0..1]), channels.clone()).await?;
        let (peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(PacketDropPolicy::Ranges(vec![0..1]), channels).await?;

        let peer_b = GlobalExecutor::spawn(async move {
            let peer_a_conn = peer_b.connect(peer_a_pub, peer_a_addr).await;
            let _conn = tokio::time::timeout(Duration::from_secs(500), peer_a_conn).await??;
            Ok::<_, anyhow::Error>(())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(peer_b_pub, peer_b_addr).await;
            let _conn = tokio::time::timeout(Duration::from_secs(500), peer_b_conn).await??;
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::try_join!(peer_a, peer_b)?;
        a?;
        b?;
        Ok(())
    }

    #[tokio::test]
    async fn simulate_nat_traversal_drop_first_packets_of_peerb() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(PacketDropPolicy::Ranges(vec![0..1]), channels).await?;

        let peer_b = GlobalExecutor::spawn(async move {
            let peer_a_conn = peer_b.connect(peer_a_pub, peer_a_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(500), peer_a_conn).await??;
            let _recv = tokio::time::timeout(Duration::from_secs(3), conn.recv()).await;
            Ok::<_, anyhow::Error>(())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(peer_b_pub, peer_b_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(500), peer_b_conn).await??;
            let _recv = tokio::time::timeout(Duration::from_secs(3), conn.recv()).await;
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::try_join!(peer_a, peer_b)?;
        a?;
        b?;
        Ok(())
    }

    #[tokio::test]
    async fn simulate_nat_traversal_drop_packet_ranges_of_peerb_killed() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (peer_b_pub, mut peer_b, peer_b_addr) = create_mock_peer(
            PacketDropPolicy::Ranges(vec![0..1, 3..usize::MAX]),
            channels,
        )
        .await?;

        let peer_b = GlobalExecutor::spawn(async move {
            let peer_a_conn = peer_b.connect(peer_a_pub, peer_a_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(2), peer_a_conn).await??;
            conn.send("some data").await.inspect_err(|error| {
                tracing::error!(%error, "error while sending message to peer a");
            })?;
            tracing::info!("Dropping peer b");
            Ok::<_, anyhow::Error>(())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(peer_b_pub, peer_b_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(2), peer_b_conn).await??;
            let b = tokio::time::timeout(Duration::from_secs(2), conn.recv()).await??;
            // we should receive the message
            assert_eq!(&b[8..], b"some data");
            tracing::info!("Peer a received package from peer b");
            tokio::time::sleep(Duration::from_secs(3)).await;
            // conn should be broken as the remote peer cannot receive message and ping
            // Use timeout to avoid hanging if connection detection is slow
            let res = tokio::time::timeout(Duration::from_secs(10), conn.recv()).await;
            if res.is_err() {
                tracing::error!(
                    "Test timeout: connection detection took longer than 10s - investigate if this causes test failures"
                );
            }
            assert!(res.is_err() || res.unwrap().is_err());
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::try_join!(peer_a, peer_b)?;
        a?;
        b?;

        Ok(())
    }

    #[tokio::test]
    async fn simulate_nat_traversal_drop_packet_ranges_of_peerb() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        // Drop pattern: packet 0 dropped (retry succeeds at count 1), packets 1-2 succeed
        // (backoff resets), packets 3-4 dropped (retry succeeds at count 5).
        // With RFC 6298 exponential backoff: 1s + 2s = 3s for the 3..5 range.
        // Original 3..9 (6 consecutive drops) would take 1+2+4+8+16+32=63s, exceeding
        // reasonable connection timeout - that scenario should fail, not recover.
        let (peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(PacketDropPolicy::Ranges(vec![0..1, 3..5]), channels).await?;

        let peer_b = GlobalExecutor::spawn(async move {
            let peer_a_conn = peer_b.connect(peer_a_pub, peer_a_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(15), peer_a_conn)
                .await
                .inspect_err(|_| tracing::error!("peer a timed out"))?
                .inspect_err(|error| tracing::error!(%error, "error while connecting to peer a"))?;
            tracing::info!("Connected peer b to peer a");
            conn.send("some foo").await.inspect_err(|error| {
                tracing::error!(%error, "error while sending 1st message");
            })?;
            tokio::time::sleep(Duration::from_secs(2)).await;
            // although we drop some packets, we still alive
            conn.send("some data").await.inspect_err(|error| {
                tracing::error!(%error, "error while sending 2nd message");
            })?;
            let _recv = tokio::time::timeout(Duration::from_secs(10), conn.recv()).await;
            Ok::<_, anyhow::Error>(conn)
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(peer_b_pub, peer_b_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(15), peer_b_conn)
                .await
                .inspect_err(|_| tracing::error!("peer b timed out"))?
                .inspect_err(|error| tracing::error!(%error, "error while connecting to peer b"))?;
            tracing::info!("Connected peer a to peer b");

            // we should receive the message
            let b = conn.recv().await.inspect_err(|error| {
                tracing::error!(%error, "error while receiving 1st message");
            })?;
            assert_eq!(&b[8..], b"some foo");
            // conn should not be broken
            let b = conn.recv().await.inspect_err(|error| {
                tracing::error!(%error, "error while receiving 2nd message");
            })?;
            assert_eq!(&b[8..], b"some data");
            let _sent = conn.send("complete").await.inspect_err(|error| {
                tracing::error!(%error, "error while sending 3rd message");
            });
            Ok::<_, anyhow::Error>(conn)
        });

        let (a, b) = tokio::try_join!(peer_a, peer_b)?;
        let _a = a?;
        let _b = b?;

        Ok(())
    }

    #[tokio::test]
    async fn simulate_gateway_connection() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_a_pub, mut peer_a, _peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels).await?;

        let expected_version = version_cmp::parse_version_bytes(&PROTOC_VERSION).version;

        let gw = GlobalExecutor::spawn(async move {
            let gw_conn = gw_conn.recv();
            let gw = tokio::time::timeout(Duration::from_secs(10), gw_conn)
                .await?
                .ok_or(anyhow::anyhow!("no connection"))?;
            // Gateway/acceptor side captures the joiner's version from its intro packet.
            Ok::<_, anyhow::Error>(gw.remote_version())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(gw_pub, gw_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(60), peer_b_conn).await??;
            // Joiner->gateway side: the gateway now tells us its version in the
            // ack (#5161), gated on ours. Same build here, and the sim/test
            // default floor is unreachable-high only when explicitly set — this
            // constructor leaves the production floor in place.
            Ok::<_, anyhow::Error>(conn.remote_version())
        });

        let (joiner_view, gw_view) = tokio::try_join!(peer_a, gw)?;
        assert_eq!(
            gw_view?,
            Some(expected_version),
            "gateway should capture the joiner's protocol version"
        );
        // Both mock peers run this build, so whether the joiner learns the
        // gateway's version here depends purely on whether this build is at or
        // above the production floor. Asserting a bare `None` would make this
        // test flip at the 0.2.120 release.
        //
        // The expectation is derived by comparing the crate version against the
        // floor DIRECTLY, not via `version_supports_ack_version` — that is the
        // predicate under test, and computing the expectation with it makes the
        // assertion tautological. It was written that way first, and a
        // reviewer's mutation showed that the catastrophic regression (a gateway
        // emitting V2 to EVERY peer regardless of version, breaking every
        // pre-0.2.120 joiner's handshake) left the test green.
        let joiner_view = joiner_view?;
        let crate_at_or_above_floor =
            expected_version >= version_cmp::GATEWAY_ACK_VERSION_MIN_VERSION;
        assert_eq!(
            joiner_view.is_some(),
            crate_at_or_above_floor,
            "joiner's view of the gateway version must follow the production floor exactly"
        );
        Ok(())
    }

    /// `join_versions` (#5940): a completed gateway handshake is counted once,
    /// under the joiner's version and the legacy transport.
    #[tokio::test]
    async fn a_completed_gateway_join_is_counted() -> anyhow::Result<()> {
        use crate::transport::join_versions::{JoinTransport, test_registry};
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_pub, mut peer, _peer_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels).await?;
        let counters = test_registry::isolate(gw_addr);

        let pending = peer.connect(gw_pub, gw_addr).await;
        let _joiner = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        let _gateway = tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
            .await?
            .ok_or(anyhow::anyhow!("no connection"))?;

        let counts = counters.take();
        let legacy: u64 = counts[0].iter().sum();
        assert_eq!(legacy, 1, "one completed handshake, one join");
        assert_eq!(
            counts[0][0], 1,
            "counted under this build's own version (slot 0)"
        );
        assert_eq!(counts[1].iter().sum::<u64>(), 0, "nothing is Native");
        assert_eq!(JoinTransport::ALL[0], JoinTransport::LegacyIntro);
        Ok(())
    }

    /// `join_versions` (#5940): an intro the gateway decodes and acks is NOT a
    /// join. The joiner's packets after its intro are dropped, so the gateway
    /// never gets the joiner's final ack. The gateway's ack has reached the
    /// joiner by the time its connect returns, so the gateway has decoded the
    /// intro and passed the version check: a count taken at intro receipt or
    /// at the version check would already be here.
    #[tokio::test]
    async fn an_intro_without_a_completed_handshake_is_not_counted() -> anyhow::Result<()> {
        use crate::transport::join_versions::test_registry;
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_pub, mut peer, _peer_addr) = create_mock_peer(
            PacketDropPolicy::Ranges(vec![1..usize::MAX]),
            channels.clone(),
        )
        .await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels).await?;
        let counters = test_registry::isolate(gw_addr);

        let pending = peer.connect(gw_pub, gw_addr).await;
        let joined = tokio::time::timeout(Duration::from_secs(60), pending).await?;
        assert!(
            joined.is_ok(),
            "the joiner got the gateway's ack, so the gateway handled the intro"
        );
        assert!(
            gw_conn.try_recv().is_err(),
            "the gateway must not have completed the handshake"
        );
        let counts = counters.take();
        assert_eq!(
            counts.iter().flatten().sum::<u64>(),
            0,
            "an intro is not a join"
        );
        Ok(())
    }

    /// `join_versions` (#5940): a NON-gateway completes the same server-side
    /// handshake when it accepts a restarted peer's intro on an established
    /// connection, and that is not a gateway join. Pins the `is_gateway`
    /// check in the `gw_connection_tasks` success arm: without it this
    /// reconnect is counted.
    #[tokio::test]
    async fn a_non_gateway_accepting_a_restarted_peer_does_not_count_a_join() -> anyhow::Result<()>
    {
        use crate::transport::join_versions::test_registry;
        let channels = Arc::new(crate::util::compact_dashmap());
        let (listener_pub, (mut listener, mut listener_inbound), listener_addr) =
            create_mock_peer_internal(
                Default::default(),
                PacketDelayPolicy::NoDelay,
                false,
                channels.clone(),
                None,
                None,
            )
            .await?;
        let counters = test_registry::isolate(listener_addr);
        let restarting_addr = crate::transport::test_net::subnet().addr(1);

        // The two peers hole-punch to each other, so the listener holds an
        // established connection to `restarting_addr`.
        let (first_pub, mut first, _) =
            create_mock_peer_at_addr(Default::default(), restarting_addr, channels.clone()).await?;
        let listener_pub_for_first = listener_pub.clone();
        let first_side = GlobalExecutor::spawn(async move {
            let pending = first.connect(listener_pub_for_first, listener_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(60), pending).await??;
            Ok::<_, anyhow::Error>((first, conn))
        });
        let pending = listener.connect(first_pub, restarting_addr).await;
        let _listener_side = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        let (first, first_conn) = first_side.await??;

        // The peer restarts at the same address with a new identity and sends
        // its intro to the listener, which accepts it as a reconnect.
        drop(first_conn);
        drop(first);
        let (_restarted_pub, mut restarted, _) =
            create_mock_peer_at_addr(Default::default(), restarting_addr, channels).await?;
        let pending = restarted.connect(listener_pub, listener_addr).await;
        let _restarted_conn = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        let reconnect = tokio::time::timeout(Duration::from_secs(10), listener_inbound.recv())
            .await?
            .ok_or(anyhow::anyhow!("listener accepted no reconnect"))?;
        assert_eq!(
            reconnect.remote_addr(),
            restarting_addr,
            "the listener completed the reconnect handshake, so the gated arm ran"
        );

        let counts = counters.take();
        assert_eq!(
            counts.iter().flatten().sum::<u64>(),
            0,
            "a non-gateway's reconnect handshake is not a gateway join"
        );
        Ok(())
    }

    /// A peer that restarts after our session to it ended is still accepted
    /// through the existing NAT hole (#3673), also when the ended session's
    /// entry has already been swept: the sweep turns it into `RecentlyClosed`,
    /// and a valid restart intro on that entry is accepted like one on an
    /// `Established` entry. Without that, the intro is dropped and the peer
    /// needs a full NAT traversal.
    #[tokio::test(start_paused = true)]
    async fn a_non_gateway_accepts_a_restart_after_the_ended_session_was_swept()
    -> anyhow::Result<()> {
        let (logs, log_guard) = crate::util::test_log_capture::install();
        let channels = Arc::new(crate::util::compact_dashmap());
        let (listener_pub, (mut listener, mut listener_inbound), listener_addr) =
            create_mock_peer_internal(
                Default::default(),
                PacketDelayPolicy::NoDelay,
                false,
                channels.clone(),
                None,
                None,
            )
            .await?;
        let restarting_addr = crate::transport::test_net::subnet().addr(1);
        let bystander_addr = crate::transport::test_net::subnet().addr(2);

        let (first_pub, mut first, _) =
            create_mock_peer_at_addr(Default::default(), restarting_addr, channels.clone()).await?;
        let listener_pub_for_first = listener_pub.clone();
        let first_side = GlobalExecutor::spawn(async move {
            let pending = first.connect(listener_pub_for_first, listener_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(60), pending).await??;
            Ok::<_, anyhow::Error>((first, conn))
        });
        let pending = listener.connect(first_pub, restarting_addr).await;
        let listener_side = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        let (first, first_conn) = first_side.await??;

        // The session ends on our side (what the unanswered-ping and idle
        // timeouts do): the entry stays `Established` with a closed channel.
        drop(listener_side);
        drop(first_conn);
        drop(first);

        // Time passes past the sweep interval. The sweep runs on the next
        // iteration of the listener loop, which an unrelated stray intro from
        // a bystander triggers; it must not be the restarted peer's own intro.
        tokio::time::advance(RATE_LIMIT_CLEANUP_INTERVAL + Duration::from_secs(1)).await;
        let (_bystander_pub, mut bystander, _) =
            create_mock_peer_at_addr(Default::default(), bystander_addr, channels.clone()).await?;
        let bystander_task = GlobalExecutor::spawn(async move {
            let pending = bystander.connect(listener_pub.clone(), listener_addr).await;
            drop(tokio::time::timeout(Duration::from_secs(5), pending).await);
            (bystander, listener_pub)
        });
        tokio::time::sleep(Duration::from_millis(500)).await;

        let (_restarted_pub, mut restarted, _) =
            create_mock_peer_at_addr(Default::default(), restarting_addr, channels).await?;
        let (_, listener_pub) = bystander_task.await?;
        let pending = restarted.connect(listener_pub, listener_addr).await;
        let _restarted_conn = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        let reconnect = tokio::time::timeout(Duration::from_secs(10), listener_inbound.recv())
            .await?
            .ok_or(anyhow::anyhow!("listener accepted no reconnect"))?;
        assert_eq!(
            reconnect.remote_addr(),
            restarting_addr,
            "the listener accepted the restarted peer's intro"
        );

        // Fail closed: if the sweep had not run, the intro would have been
        // accepted by the `Established` restart path and this test would pass
        // without touching the `RecentlyClosed` branch. Require the log of
        // that branch, and none from the other one.
        drop(log_guard);
        let logs = logs.lock().unwrap();
        assert!(
            logs.iter()
                .any(|l| l.contains("new intro on recently closed connection")),
            "the restart must be accepted by the RecentlyClosed branch; captured: {logs:?}"
        );
        assert!(
            !logs
                .iter()
                .any(|l| l.contains("new intro on established connection")),
            "the Established restart path must not have handled it; captured: {logs:?}"
        );
        Ok(())
    }

    /// The transport holds the peer key the node recorded: the key dialled
    /// on the joiner's side, and none on the gateway's side until the node
    /// gives it one at promotion. A key given when none is held is set; the
    /// held key given again is confirmed; any other key is refused and
    /// counted, and the held key is kept.
    #[tokio::test]
    async fn the_transport_keeps_the_dialled_or_promoted_key() -> anyhow::Result<()> {
        use crate::transport::PeerConnectionApi;
        use crate::transport::metrics::{ConnIdentity, TRANSPORT_METRICS};
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_pub, mut peer, peer_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels).await?;
        // Each side records under its remote's address.
        TRANSPORT_METRICS.watch_conn_identity(gw_addr);
        TRANSPORT_METRICS.watch_conn_identity(peer_addr);

        let gw = GlobalExecutor::spawn(async move {
            tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("no connection"))
        });
        let pending = peer.connect(gw_pub.clone(), gw_addr).await;
        let mut joiner = tokio::time::timeout(Duration::from_secs(60), pending).await??;
        let mut gateway = gw.await??;

        let other = TransportKeypair::new().public().clone();
        assert_eq!(joiner.peer_identity(), Some(&gw_pub), "the dialled key");
        PeerConnectionApi::set_peer_identity(&mut joiner, gw_pub.clone());
        PeerConnectionApi::set_peer_identity(&mut joiner, other.clone());
        assert_eq!(joiner.peer_identity(), Some(&gw_pub), "kept");
        assert_eq!(
            TRANSPORT_METRICS.conn_identity_from(gw_addr),
            vec![
                ConnIdentity::TransportKeySame,
                ConnIdentity::TransportKeyRefused
            ]
        );

        assert_eq!(gateway.peer_identity(), None, "nothing dialled");
        PeerConnectionApi::set_peer_identity(&mut gateway, peer_pub.clone());
        assert_eq!(gateway.peer_identity(), Some(&peer_pub));
        PeerConnectionApi::set_peer_identity(&mut gateway, other);
        assert_eq!(gateway.peer_identity(), Some(&peer_pub), "kept");
        assert_eq!(
            TRANSPORT_METRICS.conn_identity_from(peer_addr),
            vec![
                ConnIdentity::TransportKeySet,
                ConnIdentity::TransportKeyRefused
            ]
        );
        Ok(())
    }

    /// Each node's configured `bandwidth-limit` reaches the connections it
    /// establishes, on the gateway's accept path and on the joiner's path, so
    /// the rate update can apply it (#6047). Each side gets a distinct limit,
    /// so a site that passed the other node's value, or none, fails here.
    #[tokio::test]
    async fn bandwidth_limit_reaches_gateway_and_joiner_connections() -> anyhow::Result<()> {
        const JOINER_LIMIT: usize = 400_000;
        const GATEWAY_LIMIT: usize = 600_000;
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_, (mut joiner, _joiner_inbound), _) = create_mock_peer_internal(
            Default::default(),
            Default::default(),
            false,
            channels.clone(),
            Some(JOINER_LIMIT),
            None,
        )
        .await?;
        let (gw_pub, (_gw_out, mut gw_inbound), gw_addr) = create_mock_peer_internal(
            Default::default(),
            Default::default(),
            true,
            channels,
            Some(GATEWAY_LIMIT),
            None,
        )
        .await?;

        let connecting = joiner.connect(gw_pub, gw_addr).await;
        let (joiner_conn, gw_conn) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(connecting, gw_inbound.recv())
        })
        .await?;
        let joiner_conn = joiner_conn?;
        let gw_conn = gw_conn.ok_or_else(|| anyhow::anyhow!("gateway accepted nothing"))?;

        assert_eq!(joiner_conn.bandwidth_limit(), Some(JOINER_LIMIT));
        assert_eq!(gw_conn.bandwidth_limit(), Some(GATEWAY_LIMIT));
        // Both limits bind (below FixedRate's rate), so each connection's
        // initial rate, and with it the bucket's capacity, comes from its limit.
        assert_eq!(
            joiner_conn.pacing_capacity(),
            (JOINER_LIMIT / 10).max(MIN_BUCKET_CAPACITY_BYTES),
            "joiner initial burst"
        );
        assert_eq!(
            gw_conn.pacing_capacity(),
            (GATEWAY_LIMIT / 10).max(MIN_BUCKET_CAPACITY_BYTES),
            "gateway initial burst"
        );
        Ok(())
    }

    /// A `bandwidth-limit` above the congestion controller's rate must not
    /// give a new connection a larger initial burst than no limit would. The
    /// bucket's capacity is set once from the initial rate (`rate / 10`), so
    /// when the raw limit set the initial rate, a 10 MB/s limit under FixedRate
    /// gave every connection a 1 MB burst for its whole life (the #3702 burst).
    /// Checked on
    /// both the gateway's accept path and the joiner's path.
    #[tokio::test]
    async fn bandwidth_limit_above_the_controller_rate_keeps_the_default_burst()
    -> anyhow::Result<()> {
        const LIMIT: usize = 10_000_000;
        let fixed_rate = crate::transport::fixed_rate::DEFAULT_RATE_BYTES_PER_SEC;
        assert!(LIMIT > fixed_rate, "test premise: the limit must not bind");
        let expected_capacity = (fixed_rate / 10).max(MIN_BUCKET_CAPACITY_BYTES);

        let channels = Arc::new(crate::util::compact_dashmap());
        let (_, (mut joiner, _joiner_inbound), _) = create_mock_peer_internal(
            Default::default(),
            Default::default(),
            false,
            channels.clone(),
            Some(LIMIT),
            None,
        )
        .await?;
        let (gw_pub, (_gw_out, mut gw_inbound), gw_addr) = create_mock_peer_internal(
            Default::default(),
            Default::default(),
            true,
            channels,
            Some(LIMIT),
            None,
        )
        .await?;

        let connecting = joiner.connect(gw_pub, gw_addr).await;
        let (joiner_conn, gw_conn) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(connecting, gw_inbound.recv())
        })
        .await?;
        let joiner_conn = joiner_conn?;
        let gw_conn = gw_conn.ok_or_else(|| anyhow::anyhow!("gateway accepted nothing"))?;

        assert_eq!(joiner_conn.pacing_capacity(), expected_capacity, "joiner");
        assert_eq!(gw_conn.pacing_capacity(), expected_capacity, "gateway");
        Ok(())
    }

    /// Hole-punches A to B with B's intro dropped, so (as in
    /// `nat_traversal_ack_racer_learns_version_from_the_ack`) A never parses an
    /// intro and completes on B's ack, while B completes by answering A's intro
    /// (`RemoteInbound`). Asserts each side's arm, then returns each side's
    /// `(bandwidth_limit, pacing_capacity)`. Test-only: this module also builds
    /// under the `bench` feature, where those accessors do not exist.
    #[cfg(test)]
    async fn hole_punch_with_limits(
        a_limit: usize,
        b_limit: usize,
    ) -> anyhow::Result<((Option<usize>, usize), (Option<usize>, usize))> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (a_pub, mut peer_a, a_addr) = create_mock_peer_with_bandwidth(
            PacketDropPolicy::ReceiveAll,
            Default::default(),
            channels.clone(),
            Some(a_limit),
        )
        .await?;
        let (b_pub, mut peer_b, b_addr) = create_mock_peer_with_bandwidth(
            PacketDropPolicy::Ranges(vec![0..1]),
            Default::default(),
            channels,
            Some(b_limit),
        )
        .await?;

        let a_side = GlobalExecutor::spawn(async move {
            let conn = peer_a.connect(b_pub, b_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(30), conn).await??;
            Ok::<_, anyhow::Error>((conn.bandwidth_limit(), conn.pacing_capacity()))
        });
        let b_side = GlobalExecutor::spawn(async move {
            let conn = peer_b.connect(a_pub, a_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(30), conn).await??;
            Ok::<_, anyhow::Error>((conn.bandwidth_limit(), conn.pacing_capacity()))
        });
        let (a, b) = tokio::try_join!(a_side, b_side)?;
        // Unwrap first, so a failed connect is not reported as a wrong arm.
        let (a, b) = (a?, b?);
        assert!(
            !completed_in_remote_inbound(a_addr, b_addr),
            "premise: A completed on the ack arm"
        );
        assert!(
            completed_in_remote_inbound(b_addr, a_addr),
            "premise: B completed in the RemoteInbound arm"
        );
        Ok((a, b))
    }

    /// The same as `bandwidth_limit_reaches_gateway_and_joiner_connections`
    /// for a peer-to-peer hole-punch, with each side forced onto a different
    /// traversal arm (see `hole_punch_with_limits`), so a regression in either
    /// arm's setup site fails every run. Run twice with the binding and the
    /// non-binding limit swapped between the arms, so each arm is checked both
    /// for a limit that sets its initial burst (capacity = limit / 10) and for
    /// one above FixedRate's 1.25 MB/s that must keep the default burst
    /// (125 000 bytes).
    #[tokio::test]
    async fn bandwidth_limit_reaches_hole_punched_connections() -> anyhow::Result<()> {
        // (A's limit, B's limit, A's expected capacity, B's expected capacity)
        let runs = [
            (400_000, 20_000_000, 40_000, 125_000),
            (10_000_000, 600_000, 125_000, 60_000),
        ];
        for (a_limit, b_limit, a_capacity, b_capacity) in runs {
            let (a, b) = hole_punch_with_limits(a_limit, b_limit).await?;
            assert_eq!(
                a,
                (Some(a_limit), a_capacity),
                "ack-arm connection, limits ({a_limit}, {b_limit})"
            );
            assert_eq!(
                b,
                (Some(b_limit), b_capacity),
                "RemoteInbound-arm connection, limits ({a_limit}, {b_limit})"
            );
        }
        Ok(())
    }

    /// Once `GlobalBandwidthManager::clear_per_connection_limit()` runs (after
    /// a live dashboard update), newly established UDP connections on all three
    /// setup paths (inbound accept, outbound ack, and hole-punched
    /// `RemoteInbound`) mask the startup `bandwidth_limit` to `None` and size
    /// their initial token bucket from the controller's rate (#6045).
    #[tokio::test]
    async fn cleared_per_connection_limit_is_masked_on_new_udp_connections() -> anyhow::Result<()> {
        const LEGACY_LIMIT: usize = 400_000;
        const CC_CAPACITY: usize = 125_000; // FixedRate 1.25 MB/s / 10

        async fn make_peer(
            packet_drop_policy: PacketDropPolicy,
            channels: Channels,
            is_gateway: bool,
            gbm: Arc<GlobalBandwidthManager>,
        ) -> anyhow::Result<(
            TransportPublicKey,
            OutboundConnectionHandler<MockSocket>,
            mpsc::Receiver<PeerConnection<MockSocket>>,
            SocketAddr,
        )> {
            let kp = TransportKeypair::new();
            let pub_key = kp.public.clone();
            let port = MOCK_PEER_PORT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
            let socket = Arc::new(
                MockSocket::new(packet_drop_policy, Default::default(), addr, channels).await,
            );
            let (handler, inbound, _listen) = OutboundConnectionHandler::config_listener(
                socket,
                kp,
                is_gateway,
                addr,
                UdpTransportConfig {
                    bandwidth_limit: Some(LEGACY_LIMIT),
                    global_bandwidth: Some(gbm),
                    ..UdpTransportConfig::default()
                },
                None,
                None,
            )?;
            Ok((pub_key, handler, inbound.new_connection_notifier, addr))
        }

        // 0. Control: before clearing, a dormant GlobalBandwidthManager (total == 0)
        // must keep the startup legacy `bandwidth_limit` intact.
        let ctrl_channels = Arc::new(crate::util::compact_dashmap());
        let ctrl_joiner_gbm = Arc::new(GlobalBandwidthManager::new(0, None));
        let ctrl_gw_gbm = Arc::new(GlobalBandwidthManager::new(0, None));
        let (_, mut ctrl_joiner, _ctrl_joiner_inbound, _) = make_peer(
            PacketDropPolicy::ReceiveAll,
            ctrl_channels.clone(),
            false,
            ctrl_joiner_gbm,
        )
        .await?;
        let (ctrl_gw_pub, _ctrl_gw_out, mut ctrl_gw_inbound, ctrl_gw_addr) = make_peer(
            PacketDropPolicy::ReceiveAll,
            ctrl_channels,
            true,
            ctrl_gw_gbm,
        )
        .await?;
        let (ctrl_joiner_conn, ctrl_gw_conn) =
            tokio::time::timeout(Duration::from_secs(30), async {
                tokio::join!(
                    ctrl_joiner.connect(ctrl_gw_pub, ctrl_gw_addr).await,
                    ctrl_gw_inbound.recv()
                )
            })
            .await?;
        let ctrl_joiner_conn = ctrl_joiner_conn?;
        let ctrl_gw_conn =
            ctrl_gw_conn.ok_or_else(|| anyhow::anyhow!("control gateway accepted nothing"))?;
        assert_eq!(ctrl_joiner_conn.bandwidth_limit(), Some(LEGACY_LIMIT));
        assert_eq!(ctrl_joiner_conn.pacing_capacity(), LEGACY_LIMIT / 10);
        assert_eq!(ctrl_gw_conn.bandwidth_limit(), Some(LEGACY_LIMIT));
        assert_eq!(ctrl_gw_conn.pacing_capacity(), LEGACY_LIMIT / 10);

        // 1. Gateway inbound accept + joiner outbound ack path.
        let channels = Arc::new(crate::util::compact_dashmap());
        let joiner_gbm = Arc::new(GlobalBandwidthManager::new(0, None));
        let gw_gbm = Arc::new(GlobalBandwidthManager::new(0, None));
        let (_, mut joiner, _joiner_inbound, _) = make_peer(
            PacketDropPolicy::ReceiveAll,
            channels.clone(),
            false,
            joiner_gbm.clone(),
        )
        .await?;
        let (gw_pub, _gw_out, mut gw_inbound, gw_addr) = make_peer(
            PacketDropPolicy::ReceiveAll,
            channels.clone(),
            true,
            gw_gbm.clone(),
        )
        .await?;

        joiner_gbm.clear_per_connection_limit();
        gw_gbm.clear_per_connection_limit();

        let (joiner_conn, gw_conn) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(joiner.connect(gw_pub, gw_addr).await, gw_inbound.recv())
        })
        .await?;
        let joiner_conn = joiner_conn?;
        let gw_conn = gw_conn.ok_or_else(|| anyhow::anyhow!("gateway accepted nothing"))?;
        assert_eq!(
            joiner_conn.bandwidth_limit(),
            None,
            "outbound ack path must mask cleared bandwidth_limit"
        );
        assert_eq!(joiner_conn.pacing_capacity(), CC_CAPACITY);
        assert_eq!(
            gw_conn.bandwidth_limit(),
            None,
            "inbound accept path must mask cleared bandwidth_limit"
        );
        assert_eq!(gw_conn.pacing_capacity(), CC_CAPACITY);

        // 2. Hole-punched peers (drop B's first intro so A completes on the ack
        // arm and B completes in the RemoteInbound arm, matching
        // `hole_punch_with_limits`).
        let hp_channels = Arc::new(crate::util::compact_dashmap());
        let a_gbm = Arc::new(GlobalBandwidthManager::new(0, None));
        let b_gbm = Arc::new(GlobalBandwidthManager::new(0, None));
        let (a_pub, mut a, _a_inbound, a_addr) = make_peer(
            PacketDropPolicy::ReceiveAll,
            hp_channels.clone(),
            false,
            a_gbm.clone(),
        )
        .await?;
        let (b_pub, mut b, _b_inbound, b_addr) = make_peer(
            PacketDropPolicy::Ranges(vec![0..1]),
            hp_channels,
            false,
            b_gbm.clone(),
        )
        .await?;

        a_gbm.clear_per_connection_limit();
        b_gbm.clear_per_connection_limit();

        let connect_a = GlobalExecutor::spawn(async move {
            let conn = a.connect(b_pub, b_addr).await;
            Ok::<_, anyhow::Error>(tokio::time::timeout(Duration::from_secs(30), conn).await??)
        });
        let connect_b = GlobalExecutor::spawn(async move {
            let conn = b.connect(a_pub, a_addr).await;
            Ok::<_, anyhow::Error>(tokio::time::timeout(Duration::from_secs(30), conn).await??)
        });
        let (conn_a, conn_b) = tokio::try_join!(connect_a, connect_b)?;
        let (conn_a, conn_b) = (conn_a?, conn_b?);
        assert!(
            !completed_in_remote_inbound(a_addr, b_addr),
            "premise: A completed on the ack arm"
        );
        assert!(
            completed_in_remote_inbound(b_addr, a_addr),
            "premise: B completed in the RemoteInbound arm"
        );
        assert_eq!(conn_a.bandwidth_limit(), None);
        assert_eq!(conn_a.pacing_capacity(), CC_CAPACITY);
        assert_eq!(
            conn_b.bandwidth_limit(),
            None,
            "RemoteInbound arm must mask cleared bandwidth_limit"
        );
        assert_eq!(conn_b.pacing_capacity(), CC_CAPACITY);
        Ok(())
    }

    /// The joiner learns its external address from the gateway's handshake
    /// ack, and that report reaches the NAT-mapping telemetry. Asserted on
    /// this test's gateway address, so concurrent tests cannot satisfy it.
    #[tokio::test]
    async fn gateway_ack_reports_observed_external_addr() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_pub, mut peer, _peer_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels).await?;
        let gw = GlobalExecutor::spawn(async move {
            tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("no connection"))
                .map(|_| ())
        });
        let joiner = GlobalExecutor::spawn(async move {
            let conn = peer.connect(gw_pub, gw_addr).await;
            let _connection = tokio::time::timeout(Duration::from_secs(60), conn).await??;
            Ok::<_, anyhow::Error>(())
        });
        let (j, g) = tokio::try_join!(joiner, gw)?;
        j?;
        g?;
        assert!(
            crate::transport::TRANSPORT_METRICS.observed_addr_reported_by(gw_addr),
            "the gateway ack's view of our address must be recorded, with the gateway as reporter"
        );
        Ok(())
    }

    /// Through the real handler path: a traversal to a peer that never
    /// answers fails at its deadline and is classified as no-response.
    /// Asserted on this test's (unique) remote address, so concurrent tests
    /// cannot satisfy it; the classification itself is pinned by
    /// `classification_table`.
    #[tokio::test]
    async fn unanswered_nat_traversal_is_classified_no_response() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_pub, mut peer, _peer_addr) =
            create_mock_peer(Default::default(), channels).await?;
        let silent_addr: SocketAddr = "10.255.0.9:9".parse().unwrap();
        let silent_pub = TransportKeypair::new().public().clone();
        let conn = peer.connect(silent_pub, silent_addr).await;
        let result = tokio::time::timeout(Duration::from_secs(30), conn).await?;
        assert!(
            result.is_err(),
            "nobody answers, so the traversal must fail"
        );
        assert_eq!(
            crate::transport::TRANSPORT_METRICS.nat_failures_for(silent_addr),
            vec![crate::transport::metrics::NatFailureKind::NoResponse],
            "exactly one failure, classified as no-response"
        );
        Ok(())
    }

    /// Polls `done` every 10 ms until it holds, failing after 10 s.
    #[cfg(test)]
    async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Through the real handler path: the origin given to the connector is
    /// the one the admitted attempt and its failure are recorded under.
    #[tokio::test]
    async fn nat_attempt_is_recorded_under_its_origin() -> anyhow::Result<()> {
        use crate::transport::metrics::NatAttemptOrigin;
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_pub, mut peer, _peer_addr) =
            create_mock_peer(Default::default(), channels).await?;
        let silent_addr: SocketAddr = "10.255.0.10:9".parse().unwrap();
        let silent_pub = TransportKeypair::new().public().clone();
        let conn = peer
            .connect_with_origin(silent_pub, silent_addr, NatAttemptOrigin::ConnectAcceptor)
            .await;
        let result = tokio::time::timeout(Duration::from_secs(30), conn).await?;
        assert!(result.is_err(), "nobody answers");
        let metrics = &crate::transport::TRANSPORT_METRICS;
        assert_eq!(
            metrics.nat_attempt_origins_for(silent_addr),
            vec![NatAttemptOrigin::ConnectAcceptor]
        );
        assert_eq!(
            metrics.nat_failure_origins_for(silent_addr),
            vec![NatAttemptOrigin::ConnectAcceptor]
        );
        Ok(())
    }

    /// Through the real handler path: when both sides punch, each records
    /// the attempt and its establishment under the origin it dialled with.
    #[tokio::test]
    async fn established_traversal_is_recorded_under_its_origin() -> anyhow::Result<()> {
        use crate::transport::metrics::NatAttemptOrigin;
        let channels = Arc::new(crate::util::compact_dashmap());
        let (a_pub, mut a, a_addr) = create_mock_peer(Default::default(), channels.clone()).await?;
        let (b_pub, mut b, b_addr) = create_mock_peer(Default::default(), channels).await?;
        let to_a = GlobalExecutor::spawn(async move {
            let conn = b
                .connect_with_origin(a_pub, a_addr, NatAttemptOrigin::ConnectAcceptor)
                .await;
            let conn = tokio::time::timeout(Duration::from_secs(30), conn).await??;
            Ok::<_, anyhow::Error>(conn)
        });
        let to_b = GlobalExecutor::spawn(async move {
            let conn = a
                .connect_with_origin(b_pub, b_addr, NatAttemptOrigin::ConnectJoiner)
                .await;
            let conn = tokio::time::timeout(Duration::from_secs(30), conn).await??;
            Ok::<_, anyhow::Error>(conn)
        });
        let (x, y) = tokio::try_join!(to_a, to_b)?;
        // Held until both sides have established.
        let (_x, _y) = (x?, y?);
        let metrics = &crate::transport::TRANSPORT_METRICS;
        // Each attempt is logged under its remote: B dialled A, A dialled B.
        assert_eq!(
            metrics.nat_attempt_origins_for(a_addr),
            vec![NatAttemptOrigin::ConnectAcceptor]
        );
        assert_eq!(
            metrics.nat_established_origins_for(a_addr),
            vec![NatAttemptOrigin::ConnectAcceptor]
        );
        assert_eq!(
            metrics.nat_attempt_origins_for(b_addr),
            vec![NatAttemptOrigin::ConnectJoiner]
        );
        assert_eq!(
            metrics.nat_established_origins_for(b_addr),
            vec![NatAttemptOrigin::ConnectJoiner]
        );
        Ok(())
    }

    /// Through the real handler path at a non-gateway: an intro from an
    /// unknown address is `Other`; one from another port of an IP being
    /// punched is `SameIpOtherPort`; one from an address whose traversal
    /// just failed is `AfterDeadline`. A non-intro packet is not counted.
    /// Asserted per (unique) source address, so concurrent tests cannot
    /// satisfy it.
    #[tokio::test]
    async fn stray_intros_at_a_non_gateway_are_classified() -> anyhow::Result<()> {
        use crate::transport::crypto::PACKET_TYPE_INTRO;
        use crate::transport::metrics::{NatAttemptOrigin, StrayIntro};
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_pub, mut peer, peer_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let inject = |from: SocketAddr, first_byte: u8| {
            let mut data = vec![0u8; 64];
            data[0] = first_byte;
            channels
                .get(&peer_addr)
                .expect("the peer's inbound channel")
                .send(MockDatagram {
                    from,
                    data,
                    available_at_nanos: 0,
                    order: SEND_ORDER.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
                })
                .expect("the peer is listening");
        };
        let metrics = &crate::transport::TRANSPORT_METRICS;
        let unknown: SocketAddr = "10.255.1.1:7".parse().unwrap();
        let not_intro: SocketAddr = "10.255.1.3:7".parse().unwrap();
        let target: SocketAddr = "10.255.1.2:9".parse().unwrap();
        let sibling: SocketAddr = "10.255.1.2:10".parse().unwrap();

        inject(not_intro, 0x7f);
        inject(unknown, PACKET_TYPE_INTRO);
        wait_until("the unknown intro is counted", || {
            !metrics.stray_intros_from(unknown).is_empty()
        })
        .await;

        let conn = peer
            .connect_with_origin(
                TransportKeypair::new().public().clone(),
                target,
                NatAttemptOrigin::RingPeerNoTransport,
            )
            .await;
        wait_until("the traversal is admitted", || {
            !metrics.nat_attempt_origins_for(target).is_empty()
        })
        .await;
        inject(sibling, PACKET_TYPE_INTRO);
        wait_until("the sibling intro is counted", || {
            !metrics.stray_intros_from(sibling).is_empty()
        })
        .await;
        let result = tokio::time::timeout(Duration::from_secs(30), conn).await?;
        assert!(result.is_err(), "nobody answers, so the traversal fails");

        inject(target, PACKET_TYPE_INTRO);
        wait_until("the late intro is counted", || {
            !metrics.stray_intros_from(target).is_empty()
        })
        .await;

        assert_eq!(metrics.stray_intros_from(unknown), vec![StrayIntro::Other]);
        assert_eq!(
            metrics.stray_intros_from(sibling),
            vec![StrayIntro::SameIpOtherPort]
        );
        assert_eq!(
            metrics.stray_intros_from(target),
            vec![StrayIntro::AfterDeadline]
        );
        assert!(
            metrics.stray_intros_from(not_intro).is_empty(),
            "only intro packets are counted"
        );
        Ok(())
    }

    /// **The peer-to-peer half of #5161.** The version-carrying ack is not only
    /// a gateway mechanism: `traverse_nat`'s `RemoteInbound` arm sends an ack
    /// too, and the peer receiving it may have raced ahead to its own
    /// `AckConnection` arm without ever parsing our intro. On that link the ack
    /// is the ONLY channel through which a version can travel.
    ///
    /// Forcing the race is the whole difficulty, and is why this drops peer B's
    /// first packet. Without the drop both peers parse each other's intro on the
    /// `StartOutbound` path and learn versions the old way, so the assertion
    /// holds with or without the fix — the first version of this test did
    /// exactly that and a mutation confirmed it was vacuous. With B's intro
    /// dropped, A never parses one, stays in `StartOutbound`, and receives B's
    /// ack instead: precisely the arm that used to yield `None`.
    ///
    /// The pre-existing `simulate_nat_traversal` cannot cover this either — it
    /// requires only that AT LEAST ONE side captured a version, precisely
    /// because the loser of the race captured nothing.
    #[tokio::test]
    async fn nat_traversal_ack_racer_learns_version_from_the_ack() -> anyhow::Result<()> {
        // A floor every build clears, so this does not move with the crate
        // version.
        const REACHABLE_FLOOR: (u8, u8, u16) = (0, 0, 0);

        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) = create_mock_peer_with_ack_floor(
            PacketDropPolicy::ReceiveAll,
            channels.clone(),
            Some(REACHABLE_FLOOR),
        )
        .await?;
        // Drop B's first outbound packet — its intro — so A cannot learn B's
        // version by parsing one.
        let (peer_b_pub, mut peer_b, peer_b_addr) = create_mock_peer_with_ack_floor(
            PacketDropPolicy::Ranges(vec![0..1]),
            channels,
            Some(REACHABLE_FLOOR),
        )
        .await?;

        let expected_version = version_cmp::parse_version_bytes(&PROTOC_VERSION).version;

        let peer_b = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(
                Duration::from_secs(500),
                peer_b.connect(peer_a_pub, peer_a_addr).await,
            )
            .await??;
            Ok::<_, anyhow::Error>(conn.remote_version())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(
                Duration::from_secs(500),
                peer_a.connect(peer_b_pub, peer_b_addr).await,
            )
            .await??;
            Ok::<_, anyhow::Error>(conn.remote_version())
        });

        let (a_version, b_version) = tokio::try_join!(peer_a, peer_b)?;
        assert_eq!(
            a_version?,
            Some(expected_version),
            "peer A never saw peer B's intro, so B's ack is the only place A \
             could have learned B's version — before #5161 this was None"
        );
        assert_eq!(
            b_version?,
            Some(expected_version),
            "peer B parsed A's intro and should be unaffected"
        );
        Ok(())
    }

    /// **#5161, the fix.** A joiner at or above the floor learns the gateway's
    /// protocol version from the ack — the whole point of the issue, since the
    /// joiner never parses an intro packet from a gateway and previously had no
    /// other channel for it.
    #[tokio::test]
    async fn joiner_learns_gateway_version_when_at_or_above_the_floor() -> anyhow::Result<()> {
        // A floor every build clears, so the assertion does not move with the
        // crate version.
        const REACHABLE_FLOOR: (u8, u8, u16) = (0, 0, 0);

        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_a_pub, mut peer_a, _peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway_with_ack_floor(channels, Some(REACHABLE_FLOOR)).await?;

        let expected_version = version_cmp::parse_version_bytes(&PROTOC_VERSION).version;

        let gw = GlobalExecutor::spawn(async move {
            let gw = tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("no connection"))?;
            Ok::<_, anyhow::Error>(gw.remote_version())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(
                Duration::from_secs(60),
                peer_a.connect(gw_pub, gw_addr).await,
            )
            .await??;
            Ok::<_, anyhow::Error>(conn.remote_version())
        });

        let (joiner_view, gw_view) = tokio::try_join!(peer_a, gw)?;
        assert_eq!(
            joiner_view?,
            Some(expected_version),
            "the joiner MUST record the gateway's version from AckConnectionV2 — \
             without it every version-gated wire feature fails closed on gateway links"
        );
        assert_eq!(
            gw_view?,
            Some(expected_version),
            "the gateway still learns the joiner's version from its intro packet"
        );
        Ok(())
    }

    /// **#5161, the compatibility guarantee.** A gateway must NOT emit
    /// `AckConnectionV2` to a joiner below the floor: such a peer does not carry
    /// the variant index, cannot deserialize the ack, and would fail to complete
    /// the handshake at all.
    ///
    /// Simulated by raising the gateway's floor out of reach, which puts the
    /// same-build joiner below it. The joiner still connects (proving the legacy
    /// path is intact end to end) and learns nothing — exactly today's
    /// behaviour. The byte-level half of this guarantee is
    /// `symmetric_message::test::ack_ok_produces_identical_bytes_to_pre_5161_encoding`.
    #[tokio::test]
    async fn pre_floor_joiner_gets_the_legacy_ack_and_still_connects() -> anyhow::Result<()> {
        // Unreachable by any real build, so the same-build joiner is "pre-floor".
        const UNREACHABLE_FLOOR: (u8, u8, u16) = (255, 255, 65535);

        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_a_pub, mut peer_a, _peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway_with_ack_floor(channels, Some(UNREACHABLE_FLOOR)).await?;

        let gw = GlobalExecutor::spawn(async move {
            let gw = tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("no connection"))?;
            Ok::<_, anyhow::Error>(gw.remote_version())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(
                Duration::from_secs(60),
                peer_a.connect(gw_pub, gw_addr).await,
            )
            .await??;
            Ok::<_, anyhow::Error>((conn.remote_version(), conn.remote_addr()))
        });

        let (joiner_view, gw_view) = tokio::try_join!(peer_a, gw)?;
        let (joiner_remote_version, joiner_remote_addr) = joiner_view?;
        assert_eq!(
            joiner_remote_addr, gw_addr,
            "the pre-floor handshake must still COMPLETE — the legacy ack path is intact"
        );
        assert_eq!(
            joiner_remote_version, None,
            "a pre-floor joiner must be told nothing: it cannot decode AckConnectionV2"
        );
        assert!(
            gw_view?.is_some(),
            "the gateway's own view is unaffected by the gate"
        );
        Ok(())
    }

    #[ignore = "should be fixed"]
    #[tokio::test]
    async fn simulate_gateway_connection_drop_first_packets_of_gateway() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_a_pub, mut peer_a, _peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(PacketDropPolicy::Ranges(vec![0..1]), channels.clone()).await?;

        let gw = GlobalExecutor::spawn(async move {
            let gw_conn = gw_conn.recv();
            let _gw = tokio::time::timeout(Duration::from_secs(10), gw_conn)
                .await?
                .ok_or(anyhow::anyhow!("no connection"))?;
            Ok::<_, anyhow::Error>(())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(gw_pub, gw_addr).await;
            let _conn = tokio::time::timeout(Duration::from_secs(500), peer_b_conn).await??;
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::try_join!(peer_a, gw)?;
        a?;
        b?;
        Ok(())
    }

    #[ignore = "should be fixed"]
    #[tokio::test]
    async fn simulate_gateway_connection_drop_first_packets_for_all() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_a_pub, mut peer_a, _peer_a_addr) =
            create_mock_peer(PacketDropPolicy::Ranges(vec![0..1]), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(PacketDropPolicy::Ranges(vec![0..1]), channels).await?;

        let gw = GlobalExecutor::spawn(async move {
            let gw_conn = gw_conn.recv();
            let _gw = tokio::time::timeout(Duration::from_secs(10), gw_conn)
                .await?
                .ok_or(anyhow::anyhow!("no connection"))?;
            Ok::<_, anyhow::Error>(())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(gw_pub, gw_addr).await;
            let _conn = tokio::time::timeout(Duration::from_secs(10), peer_b_conn).await??;
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::try_join!(peer_a, gw)?;
        a?;
        b?;
        Ok(())
    }

    #[tokio::test]
    async fn simulate_gateway_connection_drop_first_packets_of_peer() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (_peer_a_pub, mut peer_a, _peer_a_addr) =
            create_mock_peer(PacketDropPolicy::Ranges(vec![0..1]), channels.clone()).await?;
        let (gw_pub, (_oc, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels).await?;

        let gw = GlobalExecutor::spawn(async move {
            let gw_conn = gw_conn.recv();
            let _gw = tokio::time::timeout(Duration::from_secs(10), gw_conn)
                .await?
                .ok_or(anyhow::anyhow!("no connection"))?;
            Ok::<_, anyhow::Error>(())
        });

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(gw_pub, gw_addr).await;
            let _conn = tokio::time::timeout(Duration::from_secs(10), peer_b_conn).await??;
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::try_join!(peer_a, gw)?;
        a?;
        b?;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "Flaky in CI - connection to remote closed errors"]
    async fn simulate_send_short_message() -> anyhow::Result<()> {
        #[derive(Clone, Copy)]
        struct TestData(&'static str);

        impl TestFixture for TestData {
            type Message = String;
            fn expected_iterations(&self) -> usize {
                10
            }

            fn gen_msg(&mut self) -> Self::Message {
                self.0.to_string()
            }

            fn assert_message_ok(&self, _peer_idx: usize, msg: Self::Message) -> bool {
                msg == "foo"
            }
        }

        run_test(
            TestConfig {
                peers: 10,
                wait_time: Duration::from_secs(60), // Increased timeout for CI reliability
                ..Default::default()
            },
            Vec::from_iter((0..10).map(|_| TestData("foo"))),
        )
        .await
    }

    /// Tests sending a large short message using the high-level send() API.
    /// Uses a simple connection pattern for reliability.
    ///
    /// The max short message size is MAX_DATA_SIZE - SymmetricMessage::short_message_overhead().
    /// We test with a payload just under MAX_DATA_SIZE to verify short message handling
    /// near the boundary. The payload must fit in MAX_DATA_SIZE minus serialization and
    /// SymmetricMessage overhead.
    #[tokio::test]
    async fn simulate_send_max_short_message() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(Default::default(), channels).await?;

        // Use a large payload that will be sent as a short message.
        // Must be small enough that bincode serialization + SymmetricMessage overhead
        // fits within MAX_DATA_SIZE (currently 1171 bytes).
        let test_data: Vec<u8> = (0..1000).map(|i| (i % 256) as u8).collect();
        let expected_len = test_data.len();

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(peer_b_pub, peer_b_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(5), peer_b_conn).await??;
            let msg = tokio::time::timeout(Duration::from_secs(5), conn.recv()).await??;
            let deserialized: Vec<u8> = bincode::deserialize(&msg)?;
            assert_eq!(deserialized.len(), expected_len);
            Ok::<_, anyhow::Error>(())
        });

        let peer_b = GlobalExecutor::spawn(async move {
            let peer_a_conn = peer_b.connect(peer_a_pub, peer_a_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(5), peer_a_conn).await??;
            // Small delay to ensure peer_a's recv() is ready before we send.
            // Without this, the send can complete before peer_a starts receiving,
            // causing the message to be lost in the mock transport.
            tokio::time::sleep(Duration::from_millis(100)).await;
            conn.send(test_data).await?;
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::join!(peer_a, peer_b);
        a??;
        b??;
        Ok(())
    }

    /// Tests that sending a message larger than MAX_DATA_SIZE fails as expected.
    #[tokio::test]
    async fn simulate_send_max_short_message_plus_1() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());
        let (peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;
        let (peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(Default::default(), channels).await?;

        let peer_a = GlobalExecutor::spawn(async move {
            let peer_b_conn = peer_a.connect(peer_b_pub, peer_b_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(1), peer_b_conn).await??;
            let _recv = tokio::time::timeout(Duration::from_secs(1), conn.recv()).await??;
            Ok::<_, anyhow::Error>(())
        });

        let peer_b = GlobalExecutor::spawn(async move {
            let peer_a_conn = peer_b.connect(peer_a_pub, peer_a_addr).await;
            let mut conn = tokio::time::timeout(Duration::from_secs(1), peer_a_conn).await??;
            let data = vec![0u8; MAX_DATA_SIZE + 1];
            let data =
                tokio::task::spawn_blocking(move || bincode::serialize(&data).unwrap()).await?;
            // This should panic or return an error since data is too large
            conn.outbound_short_message(data).await?;
            Ok::<_, anyhow::Error>(())
        });

        let (a, b) = tokio::join!(peer_a, peer_b);
        // peer_a should get an error (timeout waiting for message)
        assert!(a?.is_err());
        // peer_b task should error when trying to send oversized message
        let b_result = b?;
        assert!(b_result.is_err(), "Expected error from peer_b, got Ok");
        Ok(())
    }

    #[tokio::test]
    async fn simulate_send_streamed_message() -> anyhow::Result<()> {
        #[derive(Clone, Copy)]
        struct TestData(&'static str);

        impl TestFixture for TestData {
            type Message = String;
            fn expected_iterations(&self) -> usize {
                10
            }

            fn gen_msg(&mut self) -> Self::Message {
                self.0.repeat(3000)
            }

            fn assert_message_ok(&self, _: usize, msg: Self::Message) -> bool {
                if self.0 == "foo" {
                    msg.contains("bar") && msg.len() == "bar".len() * 3000
                } else {
                    msg.contains("foo") && msg.len() == "foo".len() * 3000
                }
            }
        }

        run_test(
            TestConfig::default(),
            vec![TestData("foo"), TestData("bar")],
        )
        .await
    }

    #[ignore = "should be fixed"]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn simulate_packet_dropping() -> anyhow::Result<()> {
        #[derive(Clone, Copy)]
        struct TestData(&'static str);

        impl TestFixture for TestData {
            type Message = String;
            fn expected_iterations(&self) -> usize {
                10
            }

            fn gen_msg(&mut self) -> Self::Message {
                self.0.repeat(1000)
            }

            fn assert_message_ok(&self, _: usize, msg: Self::Message) -> bool {
                if self.0 == "foo" {
                    msg.contains("bar") && msg.len() == "bar".len() * 1000
                } else {
                    msg.contains("foo") && msg.len() == "foo".len() * 1000
                }
            }
        }

        let mut tests = FuturesOrdered::new();
        let mut rng = rand::rngs::StdRng::seed_from_u64(3);
        let mut test_no = 0;
        for _ in 0..2 {
            for factor in std::iter::repeat(())
                .map(|_| rng.random::<f64>())
                .filter(|x| *x > 0.05 && *x < 0.25)
                .take(3)
            {
                let wait_time = Duration::from_secs(((factor * 5.0 * 15.0) + 15.0) as u64);
                tracing::info!(
                    "test #{test_no}: packet loss factor: {factor} (wait time: {wait_time})",
                    wait_time = wait_time.as_secs()
                );

                let now = tokio::time::Instant::now();
                tests.push_back(GlobalExecutor::spawn(
                    run_test(
                        TestConfig {
                            packet_drop_policy: PacketDropPolicy::Factor(factor),
                            wait_time,
                            ..Default::default()
                        },
                        vec![TestData("foo"), TestData("bar")],
                    )
                    .inspect(move |r| {
                        let msg = if r.is_ok() {
                            format!(
                                "successfully, total time: {}s (t/o: {}s, factor: {factor:.3})",
                                now.elapsed().as_secs(),
                                wait_time.as_secs()
                            )
                        } else {
                            format!(
                                "with error, total time: {}s (t/o: {}s, factor: {factor:.3})",
                                now.elapsed().as_secs(),
                                wait_time.as_secs()
                            )
                        };
                        if r.is_err() {
                            tracing::error!("test #{test_no} finished {}", msg);
                        } else {
                            tracing::info!("test #{test_no} finished {}", msg);
                        }
                    }),
                ));
                test_no += 1;
            }

            while let Some(result) = tests.next().await {
                result??;
            }
        }

        Ok(())
    }

    /// Test that a peer reconnecting from a different port is handled correctly.
    ///
    /// This simulates the scenario from issue #2235 where:
    /// 1. Peer connects to gateway from port A - succeeds
    /// 2. Peer disconnects (connection dropped)
    /// 3. Peer reconnects from port B (new ephemeral port)
    /// 4. Gateway should recognize this as a new session and accept immediately
    ///
    /// The bug was that the gateway retained stale crypto state, causing AEAD
    /// decryption failures on the new connection.
    #[tokio::test]
    async fn gateway_handles_peer_reconnection_from_different_port() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());

        // Create the gateway
        let (gw_pub, (gw_outbound, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels.clone()).await?;

        // Create peer A at port X
        let (_peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;

        tracing::info!(
            "Step 1: Peer A at {} connecting to gateway at {}",
            peer_a_addr,
            gw_addr
        );

        // Peer A connects to gateway
        let gw_task = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("gateway: no inbound connection"))?;
            tracing::info!("Gateway received connection from {}", conn.remote_addr());
            Ok::<_, anyhow::Error>((gw_conn, conn))
        });

        let peer_a_conn = tokio::time::timeout(
            Duration::from_secs(10),
            peer_a.connect(gw_pub.clone(), gw_addr).await,
        )
        .await??;
        tracing::info!("Peer A connected successfully");

        let (mut gw_conn, _gw_peer_a_conn) = gw_task.await??;

        // Step 2: Simulate peer disconnect by dropping the connection
        // The gateway still has state for the old connection in remote_connections
        tracing::info!("Step 2: Dropping peer A connection");
        drop(peer_a_conn);
        drop(peer_a);

        // Give a moment for cleanup (in reality this could be much longer)
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Step 3: Create a new peer at a DIFFERENT port (simulating restart with new ephemeral port)
        // This peer uses the same shared channels so packets can still route
        tracing::info!("Step 3: Creating peer B at different port");
        let (_peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;

        // Verify this is testing the same-IP-different-port scenario
        assert_eq!(
            peer_a_addr.ip(),
            peer_b_addr.ip(),
            "Test requires both peers to have same IP (simulating reconnection)"
        );
        assert_ne!(
            peer_a_addr.port(),
            peer_b_addr.port(),
            "Peer B should have different port than peer A"
        );
        tracing::info!(
            "Peer B created at {} (different from peer A at {})",
            peer_b_addr,
            peer_a_addr
        );

        // Step 4: Peer B connects to gateway - this should work on first attempt
        tracing::info!("Step 4: Peer B connecting to gateway");

        let gw_task = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(5), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("gateway: no inbound connection for peer B"))?;
            tracing::info!(
                "Gateway received connection from {} (peer B)",
                conn.remote_addr()
            );
            Ok::<_, anyhow::Error>(conn)
        });

        let start = tokio::time::Instant::now();
        let peer_b_conn = tokio::time::timeout(
            Duration::from_secs(5),
            peer_b.connect(gw_pub.clone(), gw_addr).await,
        )
        .await??;
        let elapsed = start.elapsed();

        tracing::info!("Peer B connected in {:?}", elapsed);

        let _gw_peer_b_conn = gw_task.await??;

        // Verify the connection works by checking addresses match
        assert_eq!(peer_b_conn.remote_addr(), gw_addr);

        // The connection should have completed quickly (within the first attempt window)
        // If the bug exists, this would take multiple retries (~12 attempts at ~250ms each = 3 seconds)
        assert!(
            elapsed < Duration::from_secs(2),
            "Connection took {:?}, which suggests multiple retry attempts were needed. \
             This indicates stale crypto state issue from #2235.",
            elapsed
        );

        // Cleanup
        drop(peer_b_conn);
        drop(peer_b);
        drop(gw_outbound);

        Ok(())
    }

    /// Test that multiple peers behind the same NAT (same IP, different ports) can
    /// connect simultaneously without interfering with each other.
    ///
    /// This verifies that the stale connection cleanup (issue #2235) doesn't break
    /// legitimate multi-peer scenarios where multiple devices share the same public IP.
    #[tokio::test]
    async fn multiple_peers_behind_same_nat() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());

        // Create the gateway
        let (gw_pub, (_gw_outbound, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels.clone()).await?;

        // Create peer A (first device behind NAT)
        let (_peer_a_pub, mut peer_a, peer_a_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;

        // Create peer B (second device behind NAT, same IP different port)
        let (_peer_b_pub, mut peer_b, peer_b_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;

        // Verify both peers have same IP but different ports (simulating NAT)
        assert_eq!(
            peer_a_addr.ip(),
            peer_b_addr.ip(),
            "Both peers should have same IP (behind same NAT)"
        );
        assert_ne!(
            peer_a_addr.port(),
            peer_b_addr.port(),
            "Peers should have different ports"
        );

        tracing::info!(
            "Testing multiple peers behind same NAT: Peer A at {}, Peer B at {}",
            peer_a_addr,
            peer_b_addr
        );

        // Step 1: Peer A connects to gateway
        let gw_task_a = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("gateway: no connection from peer A"))?;
            tracing::info!(
                "Gateway received connection from peer A: {}",
                conn.remote_addr()
            );
            Ok::<_, anyhow::Error>((gw_conn, conn))
        });

        let peer_a_conn = tokio::time::timeout(
            Duration::from_secs(10),
            peer_a.connect(gw_pub.clone(), gw_addr).await,
        )
        .await??;
        tracing::info!("Peer A connected successfully");

        let (mut gw_conn, gw_peer_a_conn) = gw_task_a.await??;

        // Step 2: Peer B connects to gateway (while peer A is still connected)
        let gw_task_b = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!("gateway: no connection from peer B"))?;
            tracing::info!(
                "Gateway received connection from peer B: {}",
                conn.remote_addr()
            );
            Ok::<_, anyhow::Error>((gw_conn, conn))
        });

        let peer_b_conn = tokio::time::timeout(
            Duration::from_secs(10),
            peer_b.connect(gw_pub.clone(), gw_addr).await,
        )
        .await??;
        tracing::info!("Peer B connected successfully");

        let (_gw_conn, gw_peer_b_conn) = gw_task_b.await??;

        // Step 3: Verify BOTH connections are still valid
        // The critical check: peer A's connection should NOT have been disrupted
        // when peer B connected from the same IP
        assert_eq!(
            peer_a_conn.remote_addr(),
            gw_addr,
            "Peer A connection should still be valid"
        );
        assert_eq!(
            peer_b_conn.remote_addr(),
            gw_addr,
            "Peer B connection should be valid"
        );
        assert_eq!(
            gw_peer_a_conn.remote_addr(),
            peer_a_addr,
            "Gateway should still have peer A's connection"
        );
        assert_eq!(
            gw_peer_b_conn.remote_addr(),
            peer_b_addr,
            "Gateway should have peer B's connection"
        );

        tracing::info!("Both peers successfully connected and remain active");

        Ok(())
    }

    /// Create a mock peer at a specific socket address for testing.
    ///
    /// This allows testing scenarios where a peer reconnects from the same IP:port.
    #[allow(dead_code)]
    async fn create_mock_peer_at_addr(
        packet_drop_policy: PacketDropPolicy,
        addr: SocketAddr,
        channels: Channels,
    ) -> anyhow::Result<(
        TransportPublicKey,
        OutboundConnectionHandler<MockSocket>,
        SocketAddr,
    )> {
        let peer_keypair = TransportKeypair::new();
        let peer_pub = peer_keypair.public.clone();
        let socket = Arc::new(
            MockSocket::new(
                packet_drop_policy,
                PacketDelayPolicy::NoDelay,
                addr,
                channels,
            )
            .await,
        );
        let (peer_conn, _inbound_conn) =
            OutboundConnectionHandler::new_test(addr, socket, peer_keypair, false)
                .expect("failed to create peer");
        Ok((peer_pub, peer_conn, addr))
    }

    /// Create a mock gateway at a specific socket address for testing.
    ///
    /// This allows testing scenarios where a gateway restarts at the same IP:port with new keys.
    #[allow(dead_code)]
    async fn create_mock_gateway_at_addr(
        packet_drop_policy: PacketDropPolicy,
        addr: SocketAddr,
        channels: Channels,
    ) -> anyhow::Result<(
        TransportPublicKey,
        (
            OutboundConnectionHandler<MockSocket>,
            mpsc::Receiver<PeerConnection<MockSocket>>,
        ),
        SocketAddr,
    )> {
        let gw_keypair = TransportKeypair::new();
        let gw_pub = gw_keypair.public.clone();
        let socket = Arc::new(
            MockSocket::new(
                packet_drop_policy,
                PacketDelayPolicy::NoDelay,
                addr,
                channels,
            )
            .await,
        );
        let (gw_conn, inbound_conn) =
            OutboundConnectionHandler::new_test(addr, socket, gw_keypair, true)
                .expect("failed to create gateway");
        Ok((gw_pub, (gw_conn, inbound_conn), addr))
    }

    /// Test that a peer reconnecting to a gateway after gateway restart is handled correctly.
    ///
    /// This simulates the scenario from issue #2470 where:
    /// 1. Peer connects to Gateway A (identity X) at gw_addr
    /// 2. Gateway A restarts (simulated by dropping and recreating)
    /// 3. Gateway B (identity Y) starts at the SAME gw_addr
    /// 4. Peer tries to reconnect to gw_addr with Gateway B's public key
    ///
    /// The bug was that the peer retained the old session with Gateway A's encryption keys.
    /// When the peer called connect() again, the old code would return the stale connection
    /// instead of establishing a fresh handshake with Gateway B's new keys.
    ///
    /// The fix clears any existing remote_connections entry when connect() is called,
    /// ensuring a fresh handshake occurs.
    #[tokio::test]
    async fn peer_handles_gateway_restart_same_addr_new_identity() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());

        // Use a fixed port for the gateway to simulate restart at same address
        let gw_addr: SocketAddr = (Ipv4Addr::LOCALHOST, 55555).into();

        // Step 1: Create Gateway A with identity X
        tracing::info!("Step 1: Creating Gateway A (identity X) at {}", gw_addr);
        let (gw_a_pub, (gw_a_outbound, mut gw_a_conn), _) =
            create_mock_gateway_at_addr(Default::default(), gw_addr, channels.clone()).await?;
        tracing::info!("Gateway A public key: {:?}", gw_a_pub);

        // Create the peer at a regular address
        let (_peer_pub, mut peer, _peer_addr) =
            create_mock_peer(Default::default(), channels.clone()).await?;

        // Peer connects to Gateway A
        let gw_task = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(10), gw_a_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!(
                    "Gateway A: no inbound connection from peer"
                ))?;
            tracing::info!(
                "Gateway A received connection from peer at {}",
                conn.remote_addr()
            );
            Ok::<_, anyhow::Error>(conn)
        });

        let peer_conn_a = tokio::time::timeout(
            Duration::from_secs(10),
            peer.connect(gw_a_pub.clone(), gw_addr).await,
        )
        .await??;
        tracing::info!("Peer connected to Gateway A successfully");

        let _gw_a_peer_conn = gw_task.await??;

        // Verify the connection works
        assert_eq!(peer_conn_a.remote_addr(), gw_addr);

        // Step 2: Simulate gateway restart by dropping Gateway A
        tracing::info!("Step 2: Simulating Gateway A restart (dropping connection and handler)");
        drop(peer_conn_a);
        drop(gw_a_outbound);

        // Give time for cleanup
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Step 3: Create Gateway B with NEW identity (Y) at the SAME address
        tracing::info!(
            "Step 3: Creating Gateway B (NEW identity Y) at SAME address {}",
            gw_addr
        );
        let (gw_b_pub, (_gw_b_outbound, mut gw_b_conn), _) =
            create_mock_gateway_at_addr(Default::default(), gw_addr, channels.clone()).await?;
        tracing::info!("Gateway B public key: {:?}", gw_b_pub);

        // Verify this test is actually testing new identity
        assert_ne!(
            gw_a_pub, gw_b_pub,
            "Gateway B must have different identity than Gateway A"
        );

        // Step 4: Peer reconnects to Gateway B (new identity) at same address
        // This is where the bug manifests:
        // - Peer still has remote_connections entry for gw_addr with Gateway A's session
        // - Without the fix: connect() returns stale connection with wrong keys
        // - With the fix: connect() clears stale entry and does fresh handshake
        tracing::info!("Step 4: Peer reconnecting to Gateway B (new identity) at same address");

        let gw_task = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(5), gw_b_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!(
                    "Gateway B: no inbound connection from peer (bug #2470 - peer didn't clear stale session)"
                ))?;
            tracing::info!(
                "Gateway B received connection from peer at {}",
                conn.remote_addr()
            );
            Ok::<_, anyhow::Error>(conn)
        });

        let start = tokio::time::Instant::now();
        let peer_conn_b = tokio::time::timeout(
            Duration::from_secs(5),
            peer.connect(gw_b_pub.clone(), gw_addr).await,
        )
        .await??;
        let elapsed = start.elapsed();

        tracing::info!("Peer reconnected to Gateway B in {:?}", elapsed);

        let _gw_b_peer_conn = gw_task.await??;

        // Verify the connection works
        assert_eq!(peer_conn_b.remote_addr(), gw_addr);

        // The connection should complete quickly
        assert!(
            elapsed < Duration::from_secs(2),
            "Connection took {:?}, which suggests the peer failed to clear stale session. \
             This is bug #2470: peer doesn't reset session when gateway restarts with new identity.",
            elapsed
        );

        tracing::info!("Test passed: Peer successfully reconnected to restarted gateway");

        Ok(())
    }

    /// Test that a peer reconnecting from the SAME IP:port with a NEW identity is handled correctly.
    ///
    /// This simulates the scenario from issue #2277 where:
    /// 1. Peer A (identity X) connects to gateway from IP:port
    /// 2. Peer A disconnects (peer restarts, clears state, gets new identity)
    /// 3. Peer B (identity Y) tries to connect from SAME IP:port (NAT assigns same mapping)
    /// 4. Gateway should recognize this as a new peer and establish a fresh session
    ///
    /// The bug was that the gateway retained the old session with peer A's encryption keys,
    /// causing peer B's handshake packets to fail decryption and be silently dropped.
    #[tokio::test]
    async fn gateway_handles_peer_reconnection_same_addr_new_identity() -> anyhow::Result<()> {
        let channels = Arc::new(crate::util::compact_dashmap());

        // Create the gateway
        let (gw_pub, (gw_outbound, mut gw_conn), gw_addr) =
            create_mock_gateway(Default::default(), channels.clone()).await?;

        // Use a fixed port for testing the same-address scenario
        let peer_addr: SocketAddr = (Ipv4Addr::LOCALHOST, 44444).into();

        // Step 1: Create peer A with identity X at the fixed address
        tracing::info!(
            "Step 1: Creating peer A (identity X) at {} connecting to gateway at {}",
            peer_addr,
            gw_addr
        );

        let (peer_a_pub, mut peer_a, _) =
            create_mock_peer_at_addr(Default::default(), peer_addr, channels.clone()).await?;

        tracing::info!("Peer A public key: {:?}", peer_a_pub);

        // Peer A connects to gateway
        let gw_task = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(10), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!(
                    "gateway: no inbound connection from peer A"
                ))?;
            tracing::info!(
                "Gateway received connection from peer A at {}",
                conn.remote_addr()
            );
            Ok::<_, anyhow::Error>((gw_conn, conn))
        });

        let peer_a_conn = tokio::time::timeout(
            Duration::from_secs(10),
            peer_a.connect(gw_pub.clone(), gw_addr).await,
        )
        .await??;
        tracing::info!("Peer A connected successfully");

        let (mut gw_conn, _gw_peer_a_conn) = gw_task.await??;

        // Step 2: Simulate peer restart by dropping everything related to peer A
        // This simulates: peer process killed, state cleared, restarted with new identity
        tracing::info!("Step 2: Simulating peer A restart (dropping connection and handler)");
        drop(peer_a_conn);
        drop(peer_a);

        // Give time for cleanup (in reality this could be much longer)
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Step 3: Create peer B with NEW identity (Y) at the SAME address
        // This simulates the NAT assigning the same external IP:port to the restarted peer
        tracing::info!(
            "Step 3: Creating peer B (NEW identity Y) at SAME address {}",
            peer_addr
        );

        let (peer_b_pub, mut peer_b, _) =
            create_mock_peer_at_addr(Default::default(), peer_addr, channels.clone()).await?;

        tracing::info!("Peer B public key: {:?}", peer_b_pub);

        // Verify this test is actually testing new identity
        assert_ne!(
            peer_a_pub, peer_b_pub,
            "Peer B must have different identity than peer A"
        );

        // Step 4: Peer B (new identity) connects to gateway from same IP:port
        // This is where the bug manifests:
        // - Gateway still has remote_connections entry for peer_addr with peer A's session
        // - Peer B's handshake packets arrive, get sent to peer A's session handler
        // - Decryption fails because peer B is using different keys
        // - Handshake silently fails
        tracing::info!("Step 4: Peer B (new identity) connecting to gateway from same address");

        let gw_task = GlobalExecutor::spawn(async move {
            let conn = tokio::time::timeout(Duration::from_secs(5), gw_conn.recv())
                .await?
                .ok_or(anyhow::anyhow!(
                    "gateway: no inbound connection from peer B (bug #2277)"
                ))?;
            tracing::info!(
                "Gateway received connection from peer B at {}",
                conn.remote_addr()
            );
            Ok::<_, anyhow::Error>(conn)
        });

        let start = tokio::time::Instant::now();
        let peer_b_conn = tokio::time::timeout(
            Duration::from_secs(5),
            peer_b.connect(gw_pub.clone(), gw_addr).await,
        )
        .await??;
        let elapsed = start.elapsed();

        tracing::info!("Peer B connected in {:?}", elapsed);

        let _gw_peer_b_conn = gw_task.await??;

        // Verify the connection works
        assert_eq!(peer_b_conn.remote_addr(), gw_addr);

        // The connection should complete quickly
        assert!(
            elapsed < Duration::from_secs(2),
            "Connection took {:?}, which suggests the gateway failed to recognize the new identity. \
             This is bug #2277: gateway doesn't reset session when peer restarts with new identity.",
            elapsed
        );

        // Cleanup
        drop(peer_b_conn);
        drop(peer_b);
        drop(gw_outbound);

        Ok(())
    }

    /// Wraps a [`MockSocket`] and makes `recv_from` return the queued errors,
    /// one per call, before it delivers any packet. Lets a test drive the
    /// listener's receive-error handling with real OS error codes.
    #[cfg(test)]
    struct RecvErrorInjectingSocket {
        inner: MockSocket,
        errors: std::sync::Mutex<std::collections::VecDeque<std::io::Error>>,
    }

    #[cfg(test)]
    impl Socket for RecvErrorInjectingSocket {
        async fn bind(_addr: SocketAddr) -> Result<Self, std::io::Error> {
            unimplemented!()
        }

        async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            let injected = self.errors.lock().unwrap().pop_front();
            if let Some(err) = injected {
                return Err(err);
            }
            self.inner.recv_from(buf).await
        }

        async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            self.inner.send_to(buf, target).await
        }

        fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            self.inner.send_to_blocking(buf, target)
        }
    }

    /// Start a non-gateway listener whose socket first returns `errors`, and
    /// hand back its listen task so the test can see whether it exited.
    #[cfg(test)]
    async fn spawn_listener_with_recv_errors(
        port: u16,
        channels: Channels,
        errors: Vec<std::io::Error>,
    ) -> (
        TransportPublicKey,
        OutboundConnectionHandler<RecvErrorInjectingSocket>,
        tokio::task::JoinHandle<TransportError>,
        SocketAddr,
    ) {
        let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
        let socket = RecvErrorInjectingSocket {
            inner: MockSocket::new(Default::default(), Default::default(), addr, channels).await,
            errors: std::sync::Mutex::new(errors.into()),
        };
        let keypair = TransportKeypair::new();
        let public = keypair.public.clone();
        let (handler, _new_connections, listen_handle) =
            OutboundConnectionHandler::config_listener(
                Arc::new(socket),
                keypair,
                false,
                addr,
                UdpTransportConfig::default(),
                None,
                None,
            )
            .expect("listener setup");
        (public, handler, listen_handle, addr)
    }

    /// The UDP listener must survive receive errors that say nothing about the
    /// socket itself: a message-size error, a network reset or an unreachable
    /// host/network report (all of which Windows can return from `recv_from`),
    /// and an error kind the classifier has never heard of. Each used to end
    /// the listen task, which force-exits the node. After the
    /// errors the listener must still read packets, shown by completing a
    /// handshake through it.
    #[tokio::test]
    async fn listener_survives_nonfatal_recv_errors_and_keeps_receiving() -> anyhow::Result<()> {
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let errors = vec![
            std::io::Error::from_raw_os_error(10040), // WSAEMSGSIZE
            std::io::Error::from_raw_os_error(10052), // WSAENETRESET
            std::io::Error::from_raw_os_error(10065), // WSAEHOSTUNREACH
            std::io::Error::from_raw_os_error(10051), // WSAENETUNREACH
            std::io::Error::from(std::io::ErrorKind::HostUnreachable),
            std::io::Error::from(std::io::ErrorKind::NetworkUnreachable),
            std::io::Error::other("an error the classifier does not know"),
        ];
        let (a_pub, mut peer_a, listen_a, a_addr) =
            spawn_listener_with_recv_errors(47_100, channels.clone(), errors).await;
        let (b_pub, mut peer_b, b_addr) = create_mock_peer(Default::default(), channels).await?;

        let b_task = GlobalExecutor::spawn(async move {
            let conn = peer_b.connect(a_pub, a_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(10), conn).await??;
            Ok::<_, anyhow::Error>(conn)
        });
        let conn = peer_a.connect(b_pub, b_addr).await;
        let a_to_b = tokio::time::timeout(Duration::from_secs(10), conn).await??;
        let b_to_a = b_task.await??;
        assert_eq!(a_to_b.remote_addr(), b_addr);
        assert_eq!(b_to_a.remote_addr(), a_addr);

        assert!(
            !listen_a.is_finished(),
            "listener must keep running after non-fatal recv errors"
        );
        listen_a.abort();
        Ok(())
    }

    /// The other half of the contract: an error that means the socket itself
    /// is gone must still end the listen task, otherwise the node sits alive
    /// but deaf and is never restarted.
    #[tokio::test]
    async fn listener_exits_on_fatal_recv_error() {
        #[allow(unused_mut)]
        let mut fatal = vec![
            (std::io::Error::from_raw_os_error(10038), "WSAENOTSOCK"),
            (std::io::Error::from_raw_os_error(10058), "WSAESHUTDOWN"),
            (
                std::io::Error::from(std::io::ErrorKind::NotConnected),
                "NotConnected",
            ),
        ];
        #[cfg(unix)]
        fatal.push((std::io::Error::from_raw_os_error(libc::EBADF), "EBADF"));

        for (i, (err, name)) in fatal.into_iter().enumerate() {
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let (_pub, _handler, listen, _addr) =
                spawn_listener_with_recv_errors(47_200 + i as u16, channels, vec![err]).await;
            let exited = tokio::time::timeout(Duration::from_secs(5), listen).await;
            assert!(
                matches!(
                    exited,
                    Ok(Ok(TransportError::Udp(UdpError(UdpErrorKind::IO(_)))))
                ),
                "{name}: listener must exit with the IO error, got {exited:?}"
            );
        }
    }

    #[cfg(test)]
    enum RecvStep {
        /// Advance virtual time by the duration, then fail the read.
        Error(Duration, std::io::Error),
        /// Deliver a datagram.
        Packet(SocketAddr, Vec<u8>),
    }

    #[cfg(test)]
    #[derive(Default)]
    struct ScriptProgress {
        /// The listener asked for a read after the last step.
        finished: std::sync::atomic::AtomicBool,
        /// The listener dropped its socket, i.e. the listen task ended.
        dropped: std::sync::atomic::AtomicBool,
    }

    /// A socket whose reads follow a fixed script, advancing a [`VirtualTime`]
    /// as it goes, so a test can put minutes of receive errors in front of the
    /// listener instantly. Sends are discarded.
    #[cfg(test)]
    struct ScriptedRecvSocket {
        script: std::sync::Mutex<std::collections::VecDeque<RecvStep>>,
        time: VirtualTime,
        progress: Arc<ScriptProgress>,
    }

    #[cfg(test)]
    impl Socket for ScriptedRecvSocket {
        async fn bind(_addr: SocketAddr) -> Result<Self, std::io::Error> {
            unimplemented!()
        }

        async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            let step = self.script.lock().unwrap().pop_front();
            match step {
                Some(RecvStep::Error(elapsed, err)) => {
                    self.time.advance(elapsed);
                    Err(err)
                }
                Some(RecvStep::Packet(from, data)) => {
                    buf[..data.len()].copy_from_slice(&data);
                    Ok((data.len(), from))
                }
                None => {
                    self.progress.finished.store(true, Ordering::SeqCst);
                    std::future::pending().await
                }
            }
        }

        async fn send_to(&self, buf: &[u8], _target: SocketAddr) -> std::io::Result<usize> {
            Ok(buf.len())
        }

        fn send_to_blocking(&self, buf: &[u8], _target: SocketAddr) -> std::io::Result<usize> {
            Ok(buf.len())
        }
    }

    #[cfg(test)]
    impl Drop for ScriptedRecvSocket {
        fn drop(&mut self) {
            self.progress.dropped.store(true, Ordering::SeqCst);
        }
    }

    /// Run a VirtualTime listener over `script` and report whether it read
    /// past the end of the script (`true`) or ended its listen task (`false`).
    #[cfg(test)]
    async fn listener_survives_script(script: Vec<RecvStep>) -> bool {
        run_scripted_listener(script).await.0
    }

    /// [`listener_survives_script`], also returning the listener's handler so
    /// a test can see what the listener did with the datagrams it read.
    #[cfg(test)]
    async fn run_scripted_listener(
        script: Vec<RecvStep>,
    ) -> (
        bool,
        OutboundConnectionHandler<ScriptedRecvSocket, VirtualTime>,
    ) {
        run_scripted_listener_on(script, |socket| socket).await
    }

    /// [`run_scripted_listener`] over the scripted socket as wrapped by
    /// `wrap`, e.g. in the `DemuxSocket` the transport binds.
    #[cfg(test)]
    async fn run_scripted_listener_on<S: Socket>(
        script: Vec<RecvStep>,
        wrap: impl FnOnce(ScriptedRecvSocket) -> S,
    ) -> (bool, OutboundConnectionHandler<S, VirtualTime>) {
        let time = VirtualTime::new();
        let progress = Arc::new(ScriptProgress::default());
        let socket = ScriptedRecvSocket {
            script: std::sync::Mutex::new(script.into()),
            time: time.clone(),
            progress: progress.clone(),
        };
        let addr: SocketAddr = (Ipv4Addr::LOCALHOST, 47_300).into();
        let (handler, _new_connections) =
            OutboundConnectionHandler::<_, VirtualTime>::config_listener_with_virtual_time(
                Arc::new(wrap(socket)),
                TransportKeypair::new(),
                false,
                addr,
                None,
                None,
                None,
                time,
                None,
            )
            .expect("listener setup");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let finished = progress.finished.load(Ordering::SeqCst);
            let dropped = progress.dropped.load(Ordering::SeqCst);
            if finished || dropped {
                return (finished && !dropped, handler);
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "listener neither finished the script nor exited"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[cfg(test)]
    fn unclassified_errors(count: usize) -> impl Iterator<Item = RecvStep> {
        (0..count).map(|_| {
            RecvStep::Error(
                Duration::from_millis(100),
                std::io::Error::other("scripted"),
            )
        })
    }

    /// A successful read in the listen loop must reset the error run. 700
    /// unclassified errors over 70 s, one datagram, then 400 more: without the
    /// reset the run holds 1000 errors over 100 s and the listener exits.
    #[tokio::test]
    async fn listener_successful_read_resets_recv_error_run() {
        let from: SocketAddr = (Ipv4Addr::LOCALHOST, 47_301).into();
        let script = unclassified_errors(700)
            .chain([RecvStep::Packet(from, vec![0u8; 64])])
            .chain(unclassified_errors(400))
            .collect();
        assert!(
            listener_survives_script(script).await,
            "the datagram between the two error runs must reset the run"
        );
    }

    /// Control for the test above: the same 1100 errors with no datagram
    /// between them do end the listener, so the survival above is due to the
    /// read and not to the script being too short to trigger an exit.
    #[tokio::test]
    async fn listener_exits_on_persistent_unclassified_recv_errors() {
        assert!(
            !listener_survives_script(unclassified_errors(1100).collect()).await,
            "1100 unclassified errors over 110 s with no read must end the listener"
        );
    }

    /// The socket-health signal counts every datagram the socket delivered,
    /// not only those the listener handles: through the `DemuxSocket` the
    /// transport binds, a QUIC-class datagram (dropped, since no QUIC
    /// ingress is enabled) between two unclassified error runs resets the
    /// run as a legacy datagram does. Without the reset the run holds 1000
    /// errors over 100 s and the listener exits.
    #[tokio::test]
    async fn listener_quic_datagram_through_demux_resets_recv_error_run() {
        let from: SocketAddr = (Ipv4Addr::LOCALHOST, 47_303).into();
        let script = unclassified_errors(700)
            .chain([RecvStep::Packet(from, vec![0xC3, 0, 0, 0])])
            .chain(unclassified_errors(400))
            .collect();
        let (survived, _) =
            run_scripted_listener_on(script, |socket| DemuxSocket::wrap(socket, None)).await;
        assert!(
            survived,
            "the QUIC-class datagram between the two error runs must reset the run"
        );
    }

    /// Control for the test above: through the same `DemuxSocket`, 1100
    /// unclassified errors with no datagram between them still end the
    /// listener.
    #[tokio::test]
    async fn listener_through_demux_exits_on_persistent_unclassified_recv_errors() {
        let (survived, _) = run_scripted_listener_on(unclassified_errors(1100).collect(), |s| {
            DemuxSocket::wrap(s, None)
        })
        .await;
        assert!(
            !survived,
            "1100 unclassified errors over 110 s with no read must end the listener"
        );
    }

    /// Transient errors never end the listener and never delay it. 13,000 of
    /// them over 650 s with no successful read, then a datagram, then 7,000
    /// more: the listener must survive all 20,000 and handle the datagram in
    /// between. Each error advances virtual time only when the listener asks
    /// for its next read, so any sleep on this path (which waits on that same
    /// clock) would stall the listener and fail the test, while the yield the
    /// long run triggers does not.
    #[tokio::test]
    async fn listener_reads_through_long_transient_error_run() {
        fn transient(count: usize) -> impl Iterator<Item = RecvStep> {
            (0..count).map(|_| {
                RecvStep::Error(
                    Duration::from_millis(50),
                    std::io::Error::from_raw_os_error(10051), // WSAENETUNREACH
                )
            })
        }
        // An intro-typed datagram from an unknown address, which a
        // non-gateway counts as a stray intro once it has read it.
        let from: SocketAddr = (Ipv4Addr::new(127, 0, 0, 9), 47_302).into();
        let mut datagram = vec![0u8; 64];
        datagram[0] = crate::transport::crypto::PACKET_TYPE_INTRO;
        let script = transient(13_000)
            .chain([RecvStep::Packet(from, datagram)])
            .chain(transient(7_000))
            .collect();
        let (survived, _handler) = run_scripted_listener(script).await;
        assert!(survived, "transient errors must never end the listener");
        assert!(
            !crate::transport::TRANSPORT_METRICS
                .stray_intros_from(from)
                .is_empty(),
            "the datagram in the middle of the run must have been handled"
        );
    }

    /// The error an AF_INET6 socket bound to `[::1]` returns for every
    /// off-host destination on Linux (measured), and also what a network
    /// that is coming back returns: ENETUNREACH, as a real OS error so the
    /// tests can check its text reaches the log (#5871).
    #[cfg(test)]
    fn enetunreach() -> std::io::Error {
        #[cfg(unix)]
        {
            std::io::Error::from_raw_os_error(libc::ENETUNREACH)
        }
        #[cfg(not(unix))]
        {
            std::io::Error::from_raw_os_error(10051) // WSAENETUNREACH
        }
    }

    /// Wraps a [`MockSocket`] and fails with [`enetunreach`] every send for
    /// which `fail(send_index, packet)` is true. Counts the failed sends.
    #[cfg(test)]
    struct SendErrorInjectingSocket {
        inner: MockSocket,
        fail: fn(usize, &[u8]) -> bool,
        sends: AtomicUsize,
        failures: Arc<AtomicUsize>,
    }

    #[cfg(test)]
    impl Socket for SendErrorInjectingSocket {
        async fn bind(_addr: SocketAddr) -> Result<Self, std::io::Error> {
            unimplemented!()
        }

        async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
            self.inner.recv_from(buf).await
        }

        async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            let index = self.sends.fetch_add(1, Ordering::SeqCst);
            if (self.fail)(index, buf) {
                self.failures.fetch_add(1, Ordering::SeqCst);
                return Err(enetunreach());
            }
            self.inner.send_to(buf, target).await
        }

        fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
            self.inner.send_to_blocking(buf, target)
        }
    }

    #[cfg(test)]
    fn is_intro(buf: &[u8]) -> bool {
        PacketData::<UnknownEncryption, MAX_PACKET_SIZE>::from_buf(buf).is_intro_packet()
    }

    /// Start a listener on `port` whose sends `fail` selects fail.
    #[cfg(test)]
    async fn spawn_listener_with_send_errors(
        port: u16,
        is_gateway: bool,
        channels: Channels,
        fail: fn(usize, &[u8]) -> bool,
    ) -> (
        TransportPublicKey,
        OutboundConnectionHandler<SendErrorInjectingSocket>,
        SocketAddr,
        Arc<AtomicUsize>,
    ) {
        let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
        let failures = Arc::new(AtomicUsize::new(0));
        let socket = SendErrorInjectingSocket {
            inner: MockSocket::new(Default::default(), Default::default(), addr, channels).await,
            fail,
            sends: AtomicUsize::new(0),
            failures: failures.clone(),
        };
        let keypair = TransportKeypair::new();
        let public = keypair.public.clone();
        let (handler, _new_connections, _listen_handle) =
            OutboundConnectionHandler::config_listener(
                Arc::new(socket),
                keypair,
                is_gateway,
                addr,
                UdpTransportConfig::default(),
                None,
                None,
            )
            .expect("listener setup");
        (public, handler, addr, failures)
    }

    /// Wait until some captured line satisfies `pred`, or give up after 10 s.
    ///
    /// The capture is thread-local, so the tests using it rely on the default
    /// current-thread `#[tokio::test]` runtime, which polls the listener and
    /// handshake tasks on the test's own thread.
    #[cfg(test)]
    async fn wait_for_log(
        logs: &crate::util::test_log_capture::CapturedLogs,
        pred: impl Fn(&str) -> bool,
    ) -> Option<String> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(line) = logs.lock().unwrap().iter().find(|l| pred(l)) {
                return Some(line.clone());
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// #5871: when every handshake send fails, the outbound attempt must
    /// end with an error naming the send failure and the destination, not
    /// `ChannelClosed` ("transport handler channel closed, socket likely
    /// closed"), and the OS error itself must reach the log. It must also
    /// keep re-sending until the attempt's deadline, as it does for a lost
    /// datagram, rather than giving up on the first failure.
    #[tokio::test]
    async fn nat_traversal_send_failure_reports_os_error_not_channel_closed() {
        let (logs, guard) = crate::util::test_log_capture::install();
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let (_pub, mut peer, _addr, failures) =
            spawn_listener_with_send_errors(47_400, false, channels, |_, _| true).await;
        let remote_addr: SocketAddr = (Ipv4Addr::LOCALHOST, 47_401).into();
        let remote_pub = TransportKeypair::new().public;

        let conn = peer.connect(remote_pub, remote_addr).await;
        let result = tokio::time::timeout(Duration::from_secs(10), conn)
            .await
            .expect("a failing attempt must end at its deadline, not hang");
        let err = match result {
            Ok(_) => panic!("every send failed, so the handshake cannot succeed"),
            Err(err) => err,
        };
        assert!(
            matches!(
                err,
                TransportError::Udp(UdpError(UdpErrorKind::SendFailed(addr, std::io::ErrorKind::NetworkUnreachable)))
                    if addr == remote_addr
            ),
            "expected SendFailed({remote_addr}, NetworkUnreachable), got {err:?}"
        );
        // The user-visible "Failed NAT traversal" line prints this Display.
        assert_eq!(
            err.to_string(),
            format!("send to {remote_addr} failed: network unreachable")
        );
        // NAT_TRAVERSAL_MAX_ATTEMPTS is 10 under cfg(test) at a ~250 ms
        // cadence; 5 shows sustained re-sending without depending on the
        // scheduler delivering all 10 before the deadline.
        assert!(
            failures.load(Ordering::SeqCst) >= 5,
            "a send failure must not end the attempt at once; the intro loop \
             re-sends as for a lost datagram (failures = {})",
            failures.load(Ordering::SeqCst)
        );

        let os_error = format!("os error {}", enetunreach().raw_os_error().unwrap());
        let peer_field = format!("peer_addr={remote_addr}");
        let line = wait_for_log(&logs, |l| {
            l.starts_with("WARN") && l.contains(&os_error) && l.contains(&peer_field)
        })
        .await;
        drop(guard);
        assert!(
            line.is_some(),
            "a WARN naming the OS error and the destination must be logged; captured: {:?}",
            logs.lock().unwrap()
        );
    }

    /// #5871, the other half of the retry decision: a send failure that
    /// clears (a network coming back) must not kill the attempt. The first
    /// two sends fail; the handshake must still complete.
    #[tokio::test]
    async fn nat_traversal_survives_send_failures_that_clear() -> anyhow::Result<()> {
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let (a_pub, mut peer_a, a_addr, failures) =
            spawn_listener_with_send_errors(47_410, false, channels.clone(), |i, _| i < 2).await;
        let (b_pub, mut peer_b, b_addr) = create_mock_peer(Default::default(), channels).await?;

        let b_task = GlobalExecutor::spawn(async move {
            let conn = peer_b.connect(a_pub, a_addr).await;
            let conn = tokio::time::timeout(Duration::from_secs(10), conn).await??;
            Ok::<_, anyhow::Error>(conn)
        });
        let conn = peer_a.connect(b_pub, b_addr).await;
        let a_to_b = tokio::time::timeout(Duration::from_secs(10), conn).await??;
        let b_to_a = b_task.await??;
        assert_eq!(a_to_b.remote_addr(), b_addr);
        assert_eq!(b_to_a.remote_addr(), a_addr);
        assert_eq!(
            failures.load(Ordering::SeqCst),
            2,
            "the test only means something if the injected failures happened"
        );
        Ok(())
    }

    /// Run one outbound attempt from a listener whose sends `fail` selects,
    /// at a target that receives every packet and never answers. Returns the
    /// attempt's error, the number of failed sends, and the captured logs.
    #[cfg(test)]
    async fn attempt_against_silent_target(
        port: u16,
        fail: fn(usize, &[u8]) -> bool,
    ) -> (TransportError, usize, Vec<String>) {
        let (logs, guard) = crate::util::test_log_capture::install();
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let (_pub, mut peer, _addr, failures) =
            spawn_listener_with_send_errors(port, false, channels.clone(), fail).await;
        let remote_addr: SocketAddr = (Ipv4Addr::LOCALHOST, port + 1).into();
        // Registered in `channels`, so sends to it succeed; nothing reads it.
        let _silent = MockSocket::new(
            Default::default(),
            Default::default(),
            remote_addr,
            channels,
        )
        .await;

        let conn = peer
            .connect(TransportKeypair::new().public, remote_addr)
            .await;
        let result = tokio::time::timeout(Duration::from_secs(10), conn)
            .await
            .expect("the attempt must end at its deadline");
        drop(guard);
        let err = match result {
            Ok(_) => panic!("a target that never answers cannot complete a handshake"),
            Err(err) => err,
        };
        let captured = logs.lock().unwrap().clone();
        (err, failures.load(Ordering::SeqCst), captured)
    }

    /// #5871: sends that fail and then recover, followed by a remote that
    /// never answers, must end as an ordinary unanswered attempt, not as a
    /// send failure (the last send went out). The failures must still be
    /// visible: the final warn carries their count and the last OS error.
    #[tokio::test]
    async fn nat_traversal_recovered_send_failures_end_as_unanswered_attempt() {
        let (err, failures, logs) = attempt_against_silent_target(47_450, |i, _| i < 2).await;
        assert_eq!(failures, 2, "the injected failures must have happened");
        assert!(
            matches!(err, TransportError::ConnectionEstablishmentFailure { .. }),
            "the last send succeeded, so this is not a send failure; got {err:?}"
        );
        assert!(
            !logs
                .iter()
                .any(|l| l.contains("sends to the remote are failing")),
            "must not claim sends are failing after they recovered; captured: {logs:?}"
        );
        let os_error = format!("os error {}", enetunreach().raw_os_error().unwrap());
        assert!(
            logs.iter().any(|l| l.starts_with("WARN")
                && l.contains("max connection attempts reached")
                && l.contains("failed_sends=2")
                && l.contains(&os_error)),
            "the final warn must report the 2 failed sends and the OS error; captured: {logs:?}"
        );
    }

    /// The mirror of the test above: sends that succeed and then start
    /// failing end the attempt with the send error, counted in the warn.
    #[tokio::test]
    async fn nat_traversal_send_failures_at_the_end_report_send_error() {
        let (err, failures, logs) = attempt_against_silent_target(47_460, |i, _| i >= 3).await;
        assert!(failures >= 1, "the injected failures must have happened");
        assert!(
            matches!(
                err,
                TransportError::Udp(UdpError(UdpErrorKind::SendFailed(
                    _,
                    std::io::ErrorKind::NetworkUnreachable
                )))
            ),
            "the last send failed, so the attempt reports it; got {err:?}"
        );
        assert!(
            logs.iter().any(|l| l.starts_with("WARN")
                && l.contains("sends to the remote are failing")
                && l.contains(&format!("failed_sends={failures}"))),
            "the final warn must count the failed sends; captured: {logs:?}"
        );
    }

    /// #5871, the one-shot send at the end of the joiner's handshake: the
    /// joiner's intro reaches the gateway, but its reply to the gateway's ack
    /// fails. There is nothing left in the attempt to re-send it, so the
    /// attempt ends at once, with the send error rather than `ChannelClosed`.
    #[tokio::test]
    async fn joiner_ack_send_failure_reports_send_error() -> anyhow::Result<()> {
        let (logs, guard) = crate::util::test_log_capture::install();
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let (gw_pub, (_gw_handler, _gw_conns), gw_addr) =
            create_mock_gateway(Default::default(), channels.clone()).await?;
        let (_pub, mut joiner, _addr, failures) =
            spawn_listener_with_send_errors(47_420, false, channels, |_, buf| !is_intro(buf)).await;

        let conn = joiner.connect(gw_pub, gw_addr).await;
        let result = tokio::time::timeout(Duration::from_secs(10), conn).await?;
        let err = match result {
            Ok(_) => panic!("the joiner's ack could not be sent, so it must not report success"),
            Err(err) => err,
        };
        assert!(
            matches!(
                err,
                TransportError::Udp(UdpError(UdpErrorKind::SendFailed(addr, std::io::ErrorKind::NetworkUnreachable)))
                    if addr == gw_addr
            ),
            "expected SendFailed({gw_addr}, NetworkUnreachable), got {err:?}"
        );
        assert_eq!(failures.load(Ordering::SeqCst), 1);

        // Outbound failures are ours to fix, so they log at WARN (inbound
        // ones, which a spoofed intro can trigger, log at INFO).
        let os_error = format!("os error {}", enetunreach().raw_os_error().unwrap());
        let line = wait_for_log(&logs, |l| {
            l.starts_with("WARN")
                && l.contains("direction=\"outbound\"")
                && l.contains(&os_error)
                && l.contains(&format!("peer_addr={gw_addr}"))
        })
        .await;
        drop(guard);
        assert!(
            line.is_some(),
            "a WARN naming the outbound direction, OS error and gateway must be logged; \
             captured: {:?}",
            logs.lock().unwrap()
        );
        Ok(())
    }

    /// #5871, gateway side: when the gateway's ack to a joiner cannot be
    /// sent, the failed handshake must be logged with the send error and
    /// the OS error, not as `ChannelClosed`.
    #[tokio::test]
    async fn gateway_ack_send_failure_logs_send_error() -> anyhow::Result<()> {
        let (logs, guard) = crate::util::test_log_capture::install();
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let (gw_pub, _gw, gw_addr, failures) =
            spawn_listener_with_send_errors(47_430, true, channels.clone(), |_, _| true).await;
        let (_pub, mut joiner, joiner_addr) =
            create_mock_peer(Default::default(), channels).await?;

        let conn = joiner.connect(gw_pub, gw_addr).await;
        let joiner_task =
            GlobalExecutor::spawn(tokio::time::timeout(Duration::from_secs(10), conn));

        let send_failed = format!("send to {joiner_addr} failed");
        let failed_line = wait_for_log(&logs, |l| {
            l.contains("Failed to establish gateway connection")
        })
        .await;
        let os_error = format!("os error {}", enetunreach().raw_os_error().unwrap());
        let info_line = wait_for_log(&logs, |l| {
            l.starts_with("INFO")
                && l.contains(&os_error)
                && l.contains(&format!("peer_addr={joiner_addr}"))
        })
        .await;
        joiner_task.abort();
        drop(guard);

        let failed_line = failed_line.unwrap_or_else(|| {
            panic!(
                "the gateway must log the failed handshake; captured: {:?}",
                logs.lock().unwrap()
            )
        });
        assert!(
            failed_line.contains(&send_failed),
            "the failure must name the send error and the joiner, got: {failed_line}"
        );
        assert!(
            !failed_line.contains("channel closed"),
            "a send error is not a closed channel, got: {failed_line}"
        );
        assert!(
            info_line.is_some(),
            "an INFO naming the OS error and the joiner must be logged; captured: {:?}",
            logs.lock().unwrap()
        );
        assert!(failures.load(Ordering::SeqCst) >= 1);
        Ok(())
    }

    /// #5871, gateway side, version mismatch: the `ack_error` that tells an
    /// incompatible joiner why it was refused is best effort. If it cannot
    /// be sent, the handshake must still end as a version mismatch (which is
    /// what makes the listener remember the peer as outdated), and the send
    /// error must be logged with the OS error, not reported as
    /// `ChannelClosed`.
    #[tokio::test]
    async fn gateway_version_mismatch_ack_send_failure_still_reports_mismatch() {
        let (logs, guard) = crate::util::test_log_capture::install();
        let channels: Channels = Arc::new(crate::util::compact_dashmap());
        let (gw_pub, _gw, gw_addr, failures) =
            spawn_listener_with_send_errors(47_440, true, channels.clone(), |_, _| true).await;

        // An old-format 0.0.1 version, below every build's min_compatible.
        let joiner_addr: SocketAddr = (Ipv4Addr::LOCALHOST, 47_441).into();
        let raw = MockSocket::new(
            Default::default(),
            Default::default(),
            joiner_addr,
            channels,
        )
        .await;
        let old_version: [u8; 8] = [0, 0, 1, 0, 0, 0, 0, 0];
        assert!(version_cmp::is_compatible(&PROTOC_VERSION, &old_version).is_err());
        let mut intro = [0u8; 8 + 16];
        intro[..8].copy_from_slice(&old_version);
        let packet = PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&intro, &gw_pub);
        raw.send_to(packet.data(), gw_addr).await.unwrap();

        let failed_line = wait_for_log(&logs, |l| {
            l.contains("Failed to establish gateway connection")
        })
        .await;
        let os_error = format!("os error {}", enetunreach().raw_os_error().unwrap());
        let info_line = wait_for_log(&logs, |l| {
            l.starts_with("INFO")
                && l.contains(&os_error)
                && l.contains(&format!("peer_addr={joiner_addr}"))
        })
        .await;
        drop(guard);

        let failed_line = failed_line.unwrap_or_else(|| {
            panic!(
                "the gateway must log the refused handshake; captured: {:?}",
                logs.lock().unwrap()
            )
        });
        assert!(
            failed_line.contains("Version incompatibility"),
            "an unsendable ack_error must not hide the version mismatch, got: {failed_line}"
        );
        assert!(
            info_line.is_some(),
            "an INFO naming the OS error and the joiner must be logged; captured: {:?}",
            logs.lock().unwrap()
        );
        assert_eq!(failures.load(Ordering::SeqCst), 1);
    }

    /// Completion of a hole-punch handshake on the side that answers the
    /// remote's intro (`traverse_nat`'s `RemoteInbound` arm): it completes
    /// only on a packet encrypted under that attempt's inbound session key,
    /// and still interoperates with peers that complete on any
    /// non-intro packet.
    #[cfg(test)]
    mod handshake_completion_tests {
        use super::*;
        use crate::simulation::VirtualTime;
        use crate::transport::packet_data::MAX_PACKET_SIZE;

        /// A remote driven by hand: it holds a keypair and an address on
        /// `channels`, reads what the peer under test sends it, and sends
        /// packets of the test's choosing.
        struct ScriptedRemote {
            keypair: TransportKeypair,
            addr: SocketAddr,
            inbound: mpsc::UnboundedReceiver<MockDatagram>,
            channels: Channels,
        }

        impl ScriptedRemote {
            fn new(channels: &Channels) -> Self {
                let port = MOCK_PEER_PORT.fetch_add(1, Ordering::SeqCst);
                let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
                let (tx, inbound) = mpsc::unbounded_channel();
                channels.insert(addr, tx);
                Self {
                    keypair: TransportKeypair::new(),
                    addr,
                    inbound,
                    channels: channels.clone(),
                }
            }

            fn send(&self, to: SocketAddr, data: &[u8]) {
                self.channels
                    .get(&to)
                    .expect("the peer under test is listening")
                    .send(MockDatagram {
                        from: self.addr,
                        data: data.to_vec(),
                        available_at_nanos: 0,
                        order: SEND_ORDER.fetch_add(1, Ordering::Relaxed),
                    })
                    .expect("the peer under test is listening");
            }

            /// The next datagram the peer under test sent us. Bounded in
            /// wall-clock time only so a broken handshake fails the test
            /// instead of hanging it; virtual time never advances here.
            async fn recv(&mut self) -> Vec<u8> {
                tokio::time::timeout(Duration::from_secs(10), self.inbound.recv())
                    .await
                    .expect("the peer under test sent nothing")
                    .expect("channel open")
                    .data
            }
        }

        impl Drop for ScriptedRemote {
            fn drop(&mut self) {
                self.channels.remove(&self.addr);
            }
        }

        fn cipher(key: [u8; 16]) -> Aes128Gcm {
            Aes128Gcm::new(&key.into())
        }

        /// Drive a peer under test into the `RemoteInbound` arm: it dials the
        /// scripted remote, the remote reads the peer's inbound key from its
        /// intro and answers with an intro of its own, and the peer's ack
        /// (under the remote's key) confirms the arm was reached.
        ///
        /// Returns the pending connection, the peer's address, the peer's
        /// inbound key and the remote's own key. Virtual time is never
        /// advanced, so the attempt cannot reach its deadline: it moves only
        /// when a packet arrives, which makes every step deterministic.
        async fn peer_waiting_for_completion(
            remote: &mut ScriptedRemote,
            channels: &Channels,
        ) -> anyhow::Result<(
            tokio::task::JoinHandle<
                Result<PeerConnection<MockSocket, VirtualTime>, TransportError>,
            >,
            SocketAddr,
            OutboundConnectionHandler<MockSocket, VirtualTime>,
            [u8; 16],
            [u8; 16],
        )> {
            peer_waiting_for_completion_at(remote, channels, VirtualTime::new()).await
        }

        /// [`peer_waiting_for_completion`] on a caller-owned clock.
        async fn peer_waiting_for_completion_at(
            remote: &mut ScriptedRemote,
            channels: &Channels,
            vt: VirtualTime,
        ) -> anyhow::Result<(
            tokio::task::JoinHandle<
                Result<PeerConnection<MockSocket, VirtualTime>, TransportError>,
            >,
            SocketAddr,
            OutboundConnectionHandler<MockSocket, VirtualTime>,
            [u8; 16],
            [u8; 16],
        )> {
            let (peer_pub, mut peer, peer_addr) = create_mock_peer_with_virtual_time(
                PacketDropPolicy::ReceiveAll,
                PacketDelayPolicy::NoDelay,
                channels.clone(),
                vt,
            )
            .await?;
            let conn = peer
                .connect(remote.keypair.public().clone(), remote.addr)
                .await;
            let conn = tokio::spawn(conn);

            // The peer's intro: protocol version + its inbound key, to our
            // public key.
            let intro = remote.recv().await;
            let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&intro)
                .try_decrypt_asym(remote.keypair.secret())
                .expect("the first packet is the peer's intro");
            let (_, peer_inbound_key) =
                split_asym_intro_payload(decrypted.data()).expect("well-formed intro");

            let mut remote_key = [0u8; 16];
            GlobalRng::fill_bytes(&mut remote_key);
            let mut payload = PROTOC_VERSION.to_vec();
            payload.extend_from_slice(&remote_key);
            let our_intro =
                PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, &peer_pub);
            remote.send(peer_addr, our_intro.data());

            // The peer acks under OUR key once it has read our intro.
            loop {
                let packet = PacketData::<_, MAX_PACKET_SIZE>::from_buf(remote.recv().await);
                if packet.is_intro_packet() {
                    continue;
                }
                let ack = packet
                    .try_decrypt_sym(&cipher(remote_key))
                    .expect("the peer's ack is under the key from our intro");
                let msg = SymmetricMessage::deser(ack.data())?;
                assert!(
                    ack_ok_parts(&msg.payload).is_some(),
                    "the peer answered our intro with a success ack"
                );
                break;
            }
            Ok((conn, peer_addr, peer, peer_inbound_key, remote_key))
        }

        /// Waits (wall clock) until `remote`'s dropped-packet count reaches
        /// `n`. The attempt only moves when a packet arrives, so once the
        /// count is reached nothing else is in flight.
        async fn wait_for_drops(remote: SocketAddr, n: usize) {
            let metrics = &crate::transport::TRANSPORT_METRICS;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            while metrics.handshake_unauthenticated_dropped_from(remote) < n {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "expected {n} dropped handshake packet(s) from {remote}, saw {}",
                    metrics.handshake_unauthenticated_dropped_from(remote)
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        async fn established(
            conn: tokio::task::JoinHandle<
                Result<PeerConnection<MockSocket, VirtualTime>, TransportError>,
            >,
        ) -> PeerConnection<MockSocket, VirtualTime> {
            tokio::time::timeout(Duration::from_secs(10), conn)
                .await
                .expect("the handshake completes")
                .expect("task")
                .expect("the handshake completes successfully")
        }

        /// The ordinary case: the remote's ack, under the peer's inbound key,
        /// completes the handshake and nothing is dropped.
        #[tokio::test]
        async fn handshake_completes_on_an_authenticated_ack() -> anyhow::Result<()> {
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let mut remote = ScriptedRemote::new(&channels);
            let (conn, peer_addr, _peer, peer_key, remote_key) =
                peer_waiting_for_completion(&mut remote, &channels).await?;

            let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
            remote.send(peer_addr, ack.data());

            let conn = established(conn).await;
            assert_eq!(conn.remote_addr(), remote.addr);
            assert!(completed_in_remote_inbound(peer_addr, remote.addr));
            assert_eq!(
                crate::transport::TRANSPORT_METRICS
                    .handshake_unauthenticated_dropped_from(remote.addr),
                0
            );
            Ok(())
        }

        /// Packets not encrypted under the peer's inbound key (one under
        /// another key, one of arbitrary bytes) do not complete the
        /// handshake: each is dropped and counted, the attempt stays pending,
        /// and a later ack under the right key still completes it.
        #[tokio::test]
        async fn unauthenticated_packet_does_not_complete_the_handshake() -> anyhow::Result<()> {
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let mut remote = ScriptedRemote::new(&channels);
            let (conn, peer_addr, _peer, peer_key, remote_key) =
                peer_waiting_for_completion(&mut remote, &channels).await?;

            let mut other_key = [0u8; 16];
            GlobalRng::fill_bytes(&mut other_key);
            assert_ne!(other_key, peer_key);
            let wrong_key_ack =
                SymmetricMessage::ack_ok(&cipher(other_key), remote_key, peer_addr)?;
            remote.send(peer_addr, wrong_key_ack.data());
            wait_for_drops(remote.addr, 1).await;
            assert!(
                !conn.is_finished(),
                "a packet under another key must not complete the handshake"
            );

            let mut junk = vec![0u8; 64];
            GlobalRng::fill_bytes(&mut junk);
            junk[0] = crate::transport::crypto::PACKET_TYPE_SYMMETRIC;
            remote.send(peer_addr, &junk);
            wait_for_drops(remote.addr, 2).await;
            assert!(
                !conn.is_finished(),
                "arbitrary bytes must not complete the handshake"
            );

            let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
            remote.send(peer_addr, ack.data());
            let conn = established(conn).await;
            assert_eq!(conn.remote_addr(), remote.addr);
            assert!(completed_in_remote_inbound(peer_addr, remote.addr));
            assert_eq!(
                crate::transport::TRANSPORT_METRICS
                    .handshake_unauthenticated_dropped_from(remote.addr),
                2,
                "the ack under the right key is not counted as dropped"
            );
            Ok(())
        }

        /// Dropped packets do not cause sends: after each one the attempt
        /// goes back to receiving, so a burst of them neither uses up the
        /// attempt's send budget nor sends acks outside the normal pacing.
        /// A later packet under the right key still completes it.
        #[tokio::test]
        async fn dropped_packets_do_not_cause_extra_sends() -> anyhow::Result<()> {
            const JUNK: usize = 20;
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let mut remote = ScriptedRemote::new(&channels);
            let (conn, peer_addr, _peer, peer_key, remote_key) =
                peer_waiting_for_completion(&mut remote, &channels).await?;

            for i in 0..JUNK {
                let mut junk = vec![0u8; 64];
                GlobalRng::fill_bytes(&mut junk);
                junk[0] = crate::transport::crypto::PACKET_TYPE_SYMMETRIC;
                remote.send(peer_addr, &junk);
                wait_for_drops(remote.addr, i + 1).await;
            }
            // Give a send that followed the last drop time to arrive. Virtual
            // time does not move, so no paced send is due.
            tokio::time::sleep(Duration::from_millis(50)).await;
            let mut sent_after_drops = 0;
            while remote.inbound.try_recv().is_ok() {
                sent_after_drops += 1;
            }
            assert_eq!(
                sent_after_drops, 0,
                "{JUNK} dropped packets caused {sent_after_drops} sends"
            );
            assert!(!conn.is_finished());

            let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
            remote.send(peer_addr, ack.data());
            let conn = established(conn).await;
            assert_eq!(conn.remote_addr(), remote.addr);
            assert!(completed_in_remote_inbound(peer_addr, remote.addr));
            Ok(())
        }

        /// A steady trickle of dropped packets, each arriving before the
        /// current 200 ms receive window ends, does not postpone the paced
        /// acks: they still go out at the baseline interval (window plus
        /// `INITIAL_INTERVAL`, about 250 ms). A drop must not restart the
        /// window.
        #[tokio::test]
        async fn dropped_packet_trickle_does_not_postpone_paced_acks() -> anyhow::Result<()> {
            const STEP: Duration = Duration::from_millis(50);
            const STEPS: usize = 12; // 600 ms of virtual time
            let vt = VirtualTime::new();
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let mut remote = ScriptedRemote::new(&channels);
            let (conn, peer_addr, _peer, peer_key, remote_key) =
                peer_waiting_for_completion_at(&mut remote, &channels, vt.clone()).await?;

            let mut acks_at_ms = Vec::new();
            for step in 0..STEPS {
                let mut junk = vec![0u8; 64];
                GlobalRng::fill_bytes(&mut junk);
                junk[0] = crate::transport::crypto::PACKET_TYPE_SYMMETRIC;
                remote.send(peer_addr, &junk);
                // Let the peer take the packet before time moves.
                tokio::time::sleep(Duration::from_millis(10)).await;
                vt.advance(STEP);
                // Let any send that is now due happen.
                tokio::time::sleep(Duration::from_millis(10)).await;
                while let Ok(packet) = remote.inbound.try_recv() {
                    let packet = PacketData::<_, MAX_PACKET_SIZE>::from_buf(packet.data);
                    if !packet.is_intro_packet()
                        && packet.try_decrypt_sym(&cipher(remote_key)).is_ok()
                    {
                        acks_at_ms.push((step + 1) * STEP.as_millis() as usize);
                    }
                }
            }
            wait_for_drops(remote.addr, STEPS).await;
            // Paced acks are due at about 250 ms and 500 ms after the first.
            assert!(
                acks_at_ms.len() >= 2,
                "dropped packets every {STEP:?} postponed the paced acks; acks at {acks_at_ms:?} ms"
            );
            assert!(
                acks_at_ms[0] <= 300 && acks_at_ms[1] <= 550,
                "paced acks were late: {acks_at_ms:?} ms"
            );
            assert!(!conn.is_finished());

            let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
            remote.send(peer_addr, ack.data());
            let _conn = established(conn).await;
            Ok(())
        }

        /// Marks `addr` as using the earlier completion rule (complete on any
        /// non-intro packet) until dropped.
        struct LegacyCompletion(SocketAddr);

        impl LegacyCompletion {
            fn new(addr: SocketAddr) -> Self {
                LEGACY_HANDSHAKE_COMPLETION.insert(addr);
                Self(addr)
            }
        }

        impl Drop for LegacyCompletion {
            fn drop(&mut self) {
                LEGACY_HANDSHAKE_COMPLETION.remove(&self.0);
            }
        }

        /// The earlier rule, which the interop tests below run one peer
        /// with: a packet under another key completes the handshake. This is
        /// what `unauthenticated_packet_does_not_complete_the_handshake` rules
        /// out, and it shows `LegacyCompletion` really selects that rule.
        #[tokio::test]
        async fn legacy_rule_completes_on_an_unauthenticated_packet() -> anyhow::Result<()> {
            let channels: Channels = Arc::new(crate::util::compact_dashmap());
            let mut remote = ScriptedRemote::new(&channels);
            let (conn, peer_addr, _peer, peer_key, remote_key) =
                peer_waiting_for_completion(&mut remote, &channels).await?;
            let _legacy = LegacyCompletion::new(peer_addr);

            let mut other_key = [0u8; 16];
            GlobalRng::fill_bytes(&mut other_key);
            assert_ne!(other_key, peer_key);
            let wrong_key_ack =
                SymmetricMessage::ack_ok(&cipher(other_key), remote_key, peer_addr)?;
            remote.send(peer_addr, wrong_key_ack.data());
            let conn = established(conn).await;
            assert_eq!(conn.remote_addr(), remote.addr);
            Ok(())
        }

        /// Which peer must complete in the `RemoteInbound` arm.
        #[derive(Clone, Copy)]
        enum InRemoteInbound {
            Checked,
            Legacy,
            Either,
        }

        /// Connects a peer with the check to a peer with the earlier rule,
        /// each dialing the other, under the given drop policies. Both must
        /// connect, and `expect` names the peer that must complete in the
        /// `RemoteInbound` arm.
        async fn checked_and_legacy_peers_connect(
            checked_policy: PacketDropPolicy,
            legacy_policy: PacketDropPolicy,
            expect: InRemoteInbound,
        ) -> anyhow::Result<()> {
            let channels = Arc::new(crate::util::compact_dashmap());
            let (checked_pub, mut checked, checked_addr) =
                create_mock_peer(checked_policy, channels.clone()).await?;
            let (legacy_pub, mut legacy, legacy_addr) =
                create_mock_peer(legacy_policy, channels).await?;
            let _legacy = LegacyCompletion::new(legacy_addr);

            let to_legacy = GlobalExecutor::spawn(async move {
                let conn = checked.connect(legacy_pub, legacy_addr).await;
                let conn = tokio::time::timeout(Duration::from_secs(30), conn).await??;
                Ok::<_, anyhow::Error>(conn.remote_addr())
            });
            let to_checked = GlobalExecutor::spawn(async move {
                let conn = legacy.connect(checked_pub, checked_addr).await;
                let conn = tokio::time::timeout(Duration::from_secs(30), conn).await??;
                Ok::<_, anyhow::Error>(conn.remote_addr())
            });
            let (a, b) = tokio::try_join!(to_legacy, to_checked)?;
            assert_eq!(a?, legacy_addr);
            assert_eq!(b?, checked_addr);
            let checked_arm = completed_in_remote_inbound(checked_addr, legacy_addr);
            let legacy_arm = completed_in_remote_inbound(legacy_addr, checked_addr);
            match expect {
                InRemoteInbound::Checked => assert!(
                    checked_arm,
                    "the checked peer must complete in the RemoteInbound arm"
                ),
                InRemoteInbound::Legacy => assert!(
                    legacy_arm,
                    "the legacy peer must complete in the RemoteInbound arm"
                ),
                InRemoteInbound::Either => {}
            }
            assert_eq!(
                crate::transport::TRANSPORT_METRICS
                    .handshake_unauthenticated_dropped_from(legacy_addr),
                0,
                "every completing packet a legacy peer sends is under the right key"
            );
            Ok(())
        }

        /// Interop: the checked peer completes in the `RemoteInbound` arm on
        /// a packet from a peer with the earlier rule.
        #[tokio::test]
        async fn checked_peer_completes_against_legacy_peer_in_remote_inbound() -> anyhow::Result<()>
        {
            // The checked peer's intro is dropped, so it reads the legacy
            // peer's intro first, acks it, and completes in the
            // `RemoteInbound` arm (the arm the check is in) on the legacy
            // peer's ack.
            checked_and_legacy_peers_connect(
                PacketDropPolicy::Ranges(vec![0..1]),
                PacketDropPolicy::ReceiveAll,
                InRemoteInbound::Checked,
            )
            .await
        }

        /// Interop: a peer with the earlier rule completes in the
        /// `RemoteInbound` arm against a checked peer.
        #[tokio::test]
        async fn legacy_peer_completes_against_checked_peer_in_remote_inbound() -> anyhow::Result<()>
        {
            // The legacy peer's intro is dropped, so the legacy peer is the
            // one in the `RemoteInbound` arm and the checked peer completes
            // on the ack path.
            checked_and_legacy_peers_connect(
                PacketDropPolicy::ReceiveAll,
                PacketDropPolicy::Ranges(vec![0..1]),
                InRemoteInbound::Legacy,
            )
            .await
        }

        /// Interop with no loss: both peers race, and whichever arms they
        /// take, they connect.
        #[tokio::test]
        async fn checked_and_legacy_peers_connect_without_loss() -> anyhow::Result<()> {
            checked_and_legacy_peers_connect(
                PacketDropPolicy::ReceiveAll,
                PacketDropPolicy::ReceiveAll,
                InRemoteInbound::Either,
            )
            .await
        }

        /// Packets that reach the listener behind the one that completes a
        /// handshake, before the new session is registered, are delivered to
        /// that session rather than left to the remote's retransmit (#2395).
        /// The scripted remote never retransmits, so a packet lost here never
        /// arrives.
        mod handshake_buffered {
            use super::*;

            const MESSAGES: [&[u8]; 3] = [b"first", b"second", b"third"];

            /// A packet under `to_peer`, as a remote sends it once its side of
            /// the handshake is complete.
            fn data(to_peer: [u8; 16], id: u32, body: &'static [u8]) -> Vec<u8> {
                SymmetricMessage::serialize_msg_to_packet_data(
                    id,
                    SymmetricMessagePayload::ShortMessage {
                        payload: bytes::Bytes::from_static(body),
                    },
                    &cipher(to_peer),
                    vec![],
                )
                .expect("encrypt")
                .data()
                .to_vec()
            }

            fn intro_to(peer: &TransportPublicKey, key: [u8; 16]) -> Vec<u8> {
                let mut payload = PROTOC_VERSION.to_vec();
                payload.extend_from_slice(&key);
                PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, peer)
                    .data()
                    .to_vec()
            }

            /// `conn` delivers exactly [`MESSAGES`], in order, having been
            /// handed nothing it could not decrypt.
            async fn assert_delivers_messages(conn: &mut PeerConnection<MockSocket, VirtualTime>) {
                for expected in MESSAGES {
                    let got = tokio::time::timeout(Duration::from_secs(10), conn.recv())
                        .await
                        .expect("a packet sent right behind the handshake was dropped")
                        .expect("the session is alive");
                    assert_eq!(got, expected, "delivered in the order sent");
                }
                assert_eq!(
                    conn.undecryptable_dropped(),
                    0,
                    "an intro queued during the handshake must not reach the session"
                );
            }

            /// The side that answered the remote's intro. All the packets are
            /// sent without yielding, so they are queued before the handshake
            /// task can run.
            #[tokio::test]
            async fn traverse_nat_remote_inbound_forwards_handshake_buffered_packets()
            -> anyhow::Result<()> {
                let vt = VirtualTime::new();
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (conn, peer_addr, _peer, peer_key, remote_key) =
                    peer_waiting_for_completion_at(&mut remote, &channels, vt).await?;

                let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
                remote.send(peer_addr, ack.data());
                for (id, body) in (1..).zip(MESSAGES) {
                    remote.send(peer_addr, &data(peer_key, id, body));
                }

                let mut conn = established(conn).await;
                assert!(completed_in_remote_inbound(peer_addr, remote.addr));
                assert_delivers_messages(&mut conn).await;
                Ok(())
            }

            /// The side whose intro was answered (the ack path). A copy of the
            /// remote's own intro, which a hole punch sends too, is queued
            /// between the ack and the data.
            #[tokio::test]
            async fn traverse_nat_start_outbound_forwards_handshake_buffered_packets()
            -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (peer_pub, mut peer, peer_addr) = create_mock_peer_with_virtual_time(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    channels.clone(),
                    VirtualTime::new(),
                )
                .await?;
                let conn = peer
                    .connect(remote.keypair.public().clone(), remote.addr)
                    .await;
                let conn = tokio::spawn(conn);
                let intro = PacketData::<_, MAX_PACKET_SIZE>::from_buf(remote.recv().await)
                    .try_decrypt_asym(remote.keypair.secret())
                    .expect("the first packet is the peer's intro");
                let (_, peer_key) =
                    split_asym_intro_payload(intro.data()).expect("well-formed intro");
                let mut remote_key = [0u8; 16];
                GlobalRng::fill_bytes(&mut remote_key);

                let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
                remote.send(peer_addr, ack.data());
                remote.send(peer_addr, &intro_to(&peer_pub, remote_key));
                for (id, body) in (1..).zip(MESSAGES) {
                    remote.send(peer_addr, &data(peer_key, id, body));
                }

                let mut conn = established(conn).await;
                assert!(!completed_in_remote_inbound(peer_addr, remote.addr));
                assert_delivers_messages(&mut conn).await;
                Ok(())
            }

            /// The same for a gateway admitting a joiner.
            #[tokio::test]
            async fn gateway_forwards_handshake_buffered_packets() -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (gw_pub, (_gw, mut gw_conns), gw_addr) = create_mock_peer_internal_vt(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    true,
                    channels.clone(),
                    None,
                    Some(VirtualTime::new()),
                )
                .await?;
                let mut joiner_key = [0u8; 16];
                GlobalRng::fill_bytes(&mut joiner_key);
                remote.send(gw_addr, &intro_to(&gw_pub, joiner_key));
                let gw_key = acked_key(&mut remote, joiner_key).await;

                let ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                remote.send(gw_addr, ack.data());
                for (id, body) in (1..).zip(MESSAGES) {
                    remote.send(gw_addr, &data(gw_key, id, body));
                }

                let mut conn = tokio::time::timeout(Duration::from_secs(10), gw_conns.recv())
                    .await?
                    .expect("the gateway hands over the connection");
                assert_delivers_messages(&mut conn).await;
                Ok(())
            }

            /// Where the remote's one ack arrives among [`MESSAGES`]: on time,
            /// after the first message, or never.
            const ACK_ARRIVALS: [Option<usize>; 3] = [Some(0), Some(1), None];

            /// Sends `to` the [`MESSAGES`], with the remote's ack at `ack_at`.
            /// Returns the bytes sent.
            fn send_messages(
                remote: &ScriptedRemote,
                to: SocketAddr,
                to_key: [u8; 16],
                remote_key: [u8; 16],
                ack_at: Option<usize>,
            ) -> anyhow::Result<u64> {
                let mut packets: Vec<Vec<u8>> = (1..)
                    .zip(MESSAGES)
                    .map(|(id, body)| data(to_key, id, body))
                    .collect();
                if let Some(ack_at) = ack_at {
                    let ack = SymmetricMessage::ack_ok(&cipher(to_key), remote_key, to)?;
                    packets.insert(ack_at, ack.data().to_vec());
                }
                for packet in &packets {
                    remote.send(to, packet);
                }
                Ok(packets.iter().map(|packet| packet.len() as u64).sum())
            }

            /// `conn` delivers [`MESSAGES`] and its dashboard count is `sent`:
            /// the packet that completed the handshake is counted exactly once,
            /// by the handshake or by the session.
            async fn assert_delivers_and_counts(
                conn: &mut PeerConnection<MockSocket, VirtualTime>,
                sent: u64,
            ) {
                assert_delivers_messages(conn).await;
                let received = crate::transport::TRANSPORT_METRICS
                    .per_peer_snapshot()
                    .into_iter()
                    .find(|(addr, _, _)| *addr == conn.remote_addr())
                    .map(|(_, _, received)| received);
                assert_eq!(received, Some(sent));
            }

            /// If the remote's ack is lost or late, its first message
            /// completes the handshake, and is still delivered.
            #[tokio::test]
            async fn traverse_nat_delivers_the_message_that_completes_the_handshake()
            -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                for ack_at in ACK_ARRIVALS {
                    let mut remote = ScriptedRemote::new(&channels);
                    let (conn, peer_addr, _peer, peer_key, remote_key) =
                        peer_waiting_for_completion(&mut remote, &channels).await?;

                    let sent = send_messages(&remote, peer_addr, peer_key, remote_key, ack_at)?;

                    let mut conn = established(conn).await;
                    assert!(completed_in_remote_inbound(peer_addr, remote.addr));
                    assert_delivers_and_counts(&mut conn, sent).await;
                }
                Ok(())
            }

            /// The same for a gateway admitting a joiner.
            #[tokio::test]
            async fn gateway_delivers_the_message_that_completes_the_handshake()
            -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let (gw_pub, (_gw, mut gw_conns), gw_addr) = create_mock_peer_internal_vt(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    true,
                    channels.clone(),
                    None,
                    Some(VirtualTime::new()),
                )
                .await?;
                for ack_at in ACK_ARRIVALS {
                    let mut remote = ScriptedRemote::new(&channels);
                    let mut joiner_key = [0u8; 16];
                    GlobalRng::fill_bytes(&mut joiner_key);
                    remote.send(gw_addr, &intro_to(&gw_pub, joiner_key));
                    let gw_key = acked_key(&mut remote, joiner_key).await;

                    let sent = send_messages(&remote, gw_addr, gw_key, joiner_key, ack_at)?;

                    let mut conn = tokio::time::timeout(Duration::from_secs(10), gw_conns.recv())
                        .await?
                        .expect("the gateway hands over the connection");
                    assert_delivers_and_counts(&mut conn, sent).await;
                }
                Ok(())
            }

            /// A refusal under the inbound key fails the handshake rather than
            /// completing it. Only a peer we dialled is believed about versions:
            /// a mismatch can make this node update, and anyone can send a
            /// gateway an intro.
            #[tokio::test]
            async fn a_refusal_fails_the_handshake() -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                // Older than us, so reading it never signals an update.
                let refusal = |key| SymmetricMessage::ack_error_for_version(&cipher(key), "0.0.1");

                let mut remote = ScriptedRemote::new(&channels);
                let (conn, peer_addr, _peer, peer_key, _) =
                    peer_waiting_for_completion(&mut remote, &channels).await?;
                remote.send(peer_addr, refusal(peer_key)?.data());
                let result = tokio::time::timeout(Duration::from_secs(10), conn).await??;
                assert!(
                    matches!(result, Err(TransportError::PeerVersionOutdated { .. })),
                    "got {:?}",
                    result.err()
                );

                let mut remote = ScriptedRemote::new(&channels);
                let (mut gateway, _, _) = idle_listener(&channels, true).await;
                let (remote_key, gw_key) = ([9u8; 16], [5u8; 16]);
                let mut intro = PROTOC_VERSION.to_vec();
                intro.extend_from_slice(&remote_key);
                let (handshake, to_handshake) =
                    gateway.gateway_connection(intro, remote.addr, gw_key);
                let handshake = tokio::spawn(handshake);
                assert_eq!(acked_key(&mut remote, remote_key).await, gw_key);
                to_handshake.try_send(PacketData::from_buf(refusal(gw_key)?.data()))?;
                let result = tokio::time::timeout(Duration::from_secs(10), handshake).await??;
                assert!(
                    matches!(
                        &result,
                        Err(TransportError::ConnectionEstablishmentFailure { cause })
                            if cause == "remote refused the connection"
                    ),
                    "got {:?}",
                    result.err()
                );
                Ok(())
            }

            /// Only an ack ends with the handshake. A keep-alive, or a packet
            /// that does not decode, is left to the session.
            #[test]
            fn only_acks_are_kept_from_the_session() -> anyhow::Result<()> {
                let key = [3u8; 16];
                let addr: SocketAddr = (Ipv4Addr::LOCALHOST, 1).into();
                let for_session = |packet: &[u8]| {
                    let packet = PacketData::<UnknownEncryption>::from_buf(packet);
                    let decrypted = packet.try_decrypt_sym(&cipher(key)).expect("decrypts");
                    packet_for_session(packet, &decrypted, addr)
                        .expect("not a refusal")
                        .map(|packet| packet.data().to_vec())
                };
                let keep_alive = SymmetricMessage::serialize_msg_to_packet_data(
                    1,
                    SymmetricMessagePayload::Ping { sequence: 1 },
                    &cipher(key),
                    vec![],
                )?;
                let undecodable = PacketData::<_, MAX_PACKET_SIZE>::from_buf_plain([0xff; 40])
                    .encrypt_symmetric(&cipher(key));
                let ack = SymmetricMessage::ack_ok(&cipher(key), key, addr)?;
                let ack_v2 =
                    SymmetricMessage::ack_ok_with_version(&cipher(key), key, addr, PROTOC_VERSION)?;

                assert_eq!(for_session(ack.data()), None);
                assert_eq!(for_session(ack_v2.data()), None);
                for packet in [keep_alive.data(), undecodable.data()] {
                    assert_eq!(for_session(packet), Some(packet.to_vec()));
                }
                Ok(())
            }

            /// The inbound key in the success ack `remote` receives under
            /// `remote_key`.
            async fn acked_key(remote: &mut ScriptedRemote, remote_key: [u8; 16]) -> [u8; 16] {
                loop {
                    let packet = PacketData::<_, MAX_PACKET_SIZE>::from_buf(remote.recv().await);
                    let Ok(plain) = packet.try_decrypt_sym(&cipher(remote_key)) else {
                        continue;
                    };
                    let msg = SymmetricMessage::deser(plain.data()).expect("decodes");
                    let (key, _, _) = ack_ok_parts(&msg.payload).expect("a success ack");
                    return key;
                }
            }

            /// A listener that is not running, so the test plays its part
            /// between the end of a handshake task and taking its result.
            async fn idle_listener(
                channels: &Channels,
                is_gateway: bool,
            ) -> (
                UdpPacketsListener<MockSocket, VirtualTime>,
                TransportPublicKey,
                SocketAddr,
            ) {
                let port = MOCK_PEER_PORT.fetch_add(1, Ordering::SeqCst);
                let addr: SocketAddr = (Ipv4Addr::LOCALHOST, port).into();
                let vt = VirtualTime::new();
                let socket = MockSocket::with_time_source(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    addr,
                    channels.clone(),
                    Some(vt.clone()),
                )
                .await;
                let keypair = TransportKeypair::new();
                let public = keypair.public().clone();
                let (listener, _outbound, _inbound) =
                    OutboundConnectionHandler::new_listener_with_virtual_time(
                        Arc::new(socket),
                        keypair,
                        is_gateway,
                        addr,
                        None,
                        None,
                        None,
                        vt,
                        None,
                    );
                (listener, public, addr)
            }

            type Handshake = tokio::task::JoinHandle<
                Result<
                    (
                        RemoteConnection<MockSocket, VirtualTime>,
                        InboundRemoteConnection,
                    ),
                    TransportError,
                >,
            >;

            /// Once `handshake` has ended, queues an intro and then
            /// [`MESSAGES`] on its channel, as the listener does until it
            /// takes the result. The new session must be handed the messages,
            /// and not the intro.
            async fn assert_late_packets_reach_the_session(
                handshake: Handshake,
                to_handshake: mpsc::Sender<PacketData<UnknownEncryption>>,
                own_public: &TransportPublicKey,
                inbound_key: [u8; 16],
            ) {
                let (mut conn, inbound) = tokio::time::timeout(Duration::from_secs(10), handshake)
                    .await
                    .expect("the handshake ends")
                    .expect("task")
                    .expect("the handshake completes");

                let queue = |packet: &[u8]| {
                    to_handshake
                        .try_send(PacketData::from_buf(packet))
                        .expect("the handshake's channel stays open until its result is taken");
                };
                queue(&intro_to(own_public, [7; 16]));
                let sent: Vec<_> = (1..)
                    .zip(MESSAGES)
                    .map(|(id, body)| data(inbound_key, id, body))
                    .collect();
                for packet in &sent {
                    queue(packet);
                }

                let _session = inbound.into_session_sender(&conn.time_source, conn.remote_addr);
                let mut handed_over = Vec::new();
                while let Ok(packet) = conn.inbound_packet_recv.try_recv() {
                    handed_over.push(packet.packet.data().to_vec());
                }
                assert_eq!(handed_over, sent);
            }

            /// A packet can also arrive after the handshake task has ended but
            /// before the listener takes its result. Emptying the handshake's
            /// channel inside the task would lose it. All three completions:
            /// both `traverse_nat` arms and `gateway_connection`.
            #[tokio::test]
            async fn packets_after_the_handshake_task_ends_reach_the_session() -> anyhow::Result<()>
            {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let remote_key = [9u8; 16];

                for answer_with_intro in [false, true] {
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut listener, public, addr) = idle_listener(&channels, false).await;
                    let (handshake, to_handshake, _observation) =
                        listener.traverse_nat(remote.addr, remote.keypair.public().clone());
                    let handshake = tokio::spawn(handshake);
                    let intro = PacketData::<_, MAX_PACKET_SIZE>::from_buf(remote.recv().await)
                        .try_decrypt_asym(remote.keypair.secret())
                        .expect("the first packet is the peer's intro");
                    let (_, key) =
                        split_asym_intro_payload(intro.data()).expect("well-formed intro");
                    if answer_with_intro {
                        to_handshake
                            .try_send(PacketData::from_buf(intro_to(&public, remote_key)))?;
                        assert_eq!(acked_key(&mut remote, remote_key).await, key);
                    }
                    let ack = SymmetricMessage::ack_ok(&cipher(key), remote_key, addr)?;
                    to_handshake.try_send(PacketData::from_buf(ack.data()))?;
                    assert_late_packets_reach_the_session(handshake, to_handshake, &public, key)
                        .await;
                    assert_eq!(
                        completed_in_remote_inbound(addr, remote.addr),
                        answer_with_intro
                    );
                }

                let mut remote = ScriptedRemote::new(&channels);
                let (mut gateway, public, addr) = idle_listener(&channels, true).await;
                let mut intro = PROTOC_VERSION.to_vec();
                intro.extend_from_slice(&remote_key);
                let gw_key = [5u8; 16];
                let (handshake, to_handshake) =
                    gateway.gateway_connection(intro, remote.addr, gw_key);
                let handshake = tokio::spawn(handshake);
                assert_eq!(acked_key(&mut remote, remote_key).await, gw_key);
                let ack = SymmetricMessage::ack_ok(&cipher(gw_key), remote_key, addr)?;
                to_handshake.try_send(PacketData::from_buf(ack.data()))?;
                assert_late_packets_reach_the_session(handshake, to_handshake, &public, gw_key)
                    .await;
                Ok(())
            }
        }

        /// A connection's first data packet must not share packet id 0 with
        /// the handshake's success acks. The remote answers every
        /// `AckConnection` it receives on an established connection with a
        /// receipt for id 0 (`receipt_policy`), including a resend of the
        /// handshake ack that crossed our completion on the wire. Taken as a
        /// receipt for the data packet, it gave a false RTT sample (50 ms on
        /// a 250 ms path in the WAN bench) and released the packet as
        /// delivered, so it was never retransmitted if lost.
        mod first_data_packet {
            use super::*;
            use crate::simulation::TimeSource;
            use bytes::Bytes;

            /// Bounds every wait on the remote, so a regression fails with a
            /// message instead of hanging the test.
            const WAIT: Duration = Duration::from_secs(10);

            fn open(packet: Vec<u8>, from_peer: [u8; 16]) -> Option<SymmetricMessage> {
                let packet = PacketData::<_, MAX_PACKET_SIZE>::from_buf(packet);
                let plain = packet.try_decrypt_sym(&cipher(from_peer)).ok()?;
                SymmetricMessage::deser(plain.data()).ok()
            }

            /// Sends one message on `conn` and returns its packet id, read off
            /// the wire at `remote`.
            async fn send_first_message<T: TimeSource>(
                conn: &mut PeerConnection<MockSocket, T>,
                remote: &mut ScriptedRemote,
                from_peer: [u8; 16],
            ) -> anyhow::Result<u32> {
                conn.send(b"first data".to_vec()).await?;
                let data_id = tokio::time::timeout(WAIT, async {
                    loop {
                        if let Some(msg) = open(remote.recv().await, from_peer) {
                            if matches!(msg.payload, SymmetricMessagePayload::ShortMessage { .. }) {
                                break msg.packet_id;
                            }
                        }
                    }
                })
                .await
                .expect("the message reaches the remote");
                assert_ne!(
                    data_id,
                    SymmetricMessage::FIRST_PACKET_ID,
                    "the first data packet must not share the handshake ack's id"
                );
                assert!(
                    conn.congestion_probe().flightsize > 0,
                    "premise: the message is in flight"
                );
                Ok(data_id)
            }

            /// `remote` sends `receipts` in a NoOp, then a marker message on
            /// the same in-order channel. Returns once `conn` delivers the
            /// marker, so the receipts have been processed.
            async fn deliver_receipts<T: TimeSource>(
                conn: &mut PeerConnection<MockSocket, T>,
                remote: &ScriptedRemote,
                peer_addr: SocketAddr,
                to_peer: [u8; 16],
                receipts: Vec<u32>,
                first_id: u32,
            ) -> anyhow::Result<()> {
                let noop = SymmetricMessage::serialize_msg_to_packet_data(
                    first_id,
                    SymmetricMessagePayload::NoOp,
                    &cipher(to_peer),
                    receipts,
                )?;
                remote.send(peer_addr, noop.data());
                let marker = SymmetricMessage::serialize_msg_to_packet_data(
                    first_id + 1,
                    SymmetricMessagePayload::ShortMessage {
                        payload: Bytes::from_static(b"marker"),
                    },
                    &cipher(to_peer),
                    vec![],
                )?;
                remote.send(peer_addr, marker.data());
                let got = tokio::time::timeout(WAIT, conn.recv()).await??;
                assert_eq!(got, b"marker");
                Ok(())
            }

            /// Sends one message on `conn` and has `remote` answer with a
            /// receipt for packet id 0, as for a handshake ack. The receipt
            /// must not be credited to the message: no RTT sample, and the
            /// message stays in flight. Returns the message's packet id.
            ///
            /// `to_peer` is the key `remote` encrypts to the peer under,
            /// `from_peer` the key the peer encrypts to `remote` under.
            async fn receipt_for_id_0_is_not_credited<T: TimeSource>(
                conn: &mut PeerConnection<MockSocket, T>,
                remote: &mut ScriptedRemote,
                peer_addr: SocketAddr,
                to_peer: [u8; 16],
                from_peer: [u8; 16],
            ) -> anyhow::Result<u32> {
                let data_id = send_first_message(conn, remote, from_peer).await?;
                deliver_receipts(
                    conn,
                    remote,
                    peer_addr,
                    to_peer,
                    vec![SymmetricMessage::FIRST_PACKET_ID],
                    1_000,
                )
                .await?;
                let probe = conn.congestion_probe();
                assert_eq!(
                    probe.min_rtt_sample, None,
                    "a receipt for id 0 gave an RTT sample to the message (packet id {data_id})"
                );
                assert!(
                    probe.flightsize > 0,
                    "a receipt for id 0 released the message (packet id {data_id}) as delivered"
                );
                Ok(data_id)
            }

            /// The positive control: the message's own receipt is credited,
            /// so the check above is not passing because receipts are ignored.
            /// `rtt_sample`: whether that receipt yields an RTT sample (not for
            /// a retransmitted message, by Karn's rule).
            async fn receipt_for_the_message_is_credited<T: TimeSource>(
                conn: &mut PeerConnection<MockSocket, T>,
                remote: &ScriptedRemote,
                peer_addr: SocketAddr,
                to_peer: [u8; 16],
                data_id: u32,
                rtt_sample: bool,
            ) -> anyhow::Result<()> {
                deliver_receipts(conn, remote, peer_addr, to_peer, vec![data_id], 2_000).await?;
                let probe = conn.congestion_probe();
                assert_eq!(
                    probe.flightsize, 0,
                    "the message's own receipt must release it"
                );
                assert_eq!(
                    probe.min_rtt_sample.is_some(),
                    rtt_sample,
                    "RTT sample from the message's own receipt: {:?}",
                    probe.min_rtt_sample
                );
                Ok(())
            }

            /// Advances `vt` by up to `span` in 100 ms steps, polling `conn` at
            /// each step so its timers run, and returns what `remote` received,
            /// stopping early at the first message `stop` accepts.
            async fn drive<T: TimeSource>(
                vt: &VirtualTime,
                conn: &mut PeerConnection<MockSocket, T>,
                remote: &mut ScriptedRemote,
                from_peer: [u8; 16],
                span: Duration,
                stop: impl Fn(&SymmetricMessage) -> bool,
            ) -> Vec<SymmetricMessage> {
                let step = Duration::from_millis(100);
                let mut seen = Vec::new();
                for _ in 0..(span.as_millis() / step.as_millis()) {
                    vt.advance(step);
                    if let Ok(r) =
                        tokio::time::timeout(Duration::from_millis(10), conn.recv()).await
                    {
                        panic!("nothing was sent to the connection, got {r:?}");
                    }
                    while let Ok(packet) = remote.inbound.try_recv() {
                        if let Some(msg) = open(packet.data, from_peer) {
                            let done = stop(&msg);
                            seen.push(msg);
                            if done {
                                return seen;
                            }
                        }
                    }
                }
                seen
            }

            /// A gateway on a clock the test drives, with a scripted joiner
            /// that has completed the handshake. Returns the gateway's side of
            /// the connection, its address and the two session keys
            /// (gateway's inbound, joiner's inbound).
            async fn gateway_connection(
                remote: &mut ScriptedRemote,
                channels: &Channels,
                vt: VirtualTime,
            ) -> anyhow::Result<(
                PeerConnection<MockSocket, VirtualTime>,
                SocketAddr,
                OutboundConnectionHandler<MockSocket, VirtualTime>,
                [u8; 16],
                [u8; 16],
            )> {
                let (gw_pub, (gw, mut gw_conns), gw_addr) = create_mock_peer_internal_vt(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    true,
                    channels.clone(),
                    None,
                    Some(vt),
                )
                .await?;
                let mut joiner_key = [0u8; 16];
                GlobalRng::fill_bytes(&mut joiner_key);
                let mut payload = PROTOC_VERSION.to_vec();
                payload.extend_from_slice(&joiner_key);
                let intro =
                    PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, &gw_pub);
                remote.send(gw_addr, intro.data());
                let gw_key = tokio::time::timeout(WAIT, async {
                    loop {
                        if let Some(msg) = open(remote.recv().await, joiner_key) {
                            let (key, _, _) = ack_ok_parts(&msg.payload)
                                .expect("the gateway answers with a success ack");
                            break key;
                        }
                    }
                })
                .await
                .expect("the gateway answers the intro");
                let ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                remote.send(gw_addr, ack.data());
                let conn = tokio::time::timeout(WAIT, gw_conns.recv())
                    .await?
                    .expect("the gateway hands over the connection");
                Ok((conn, gw_addr, gw, gw_key, joiner_key))
            }

            /// Two handshakes from the same IP:port (a joiner that restarted
            /// from the same address) each get their own gateway inbound key.
            #[tokio::test]
            async fn gateway_inbound_key_is_fresh_for_each_handshake() -> anyhow::Result<()> {
                let vt = VirtualTime::new();
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (gw_pub, (_gw, mut gw_conns), gw_addr) = create_mock_peer_internal_vt(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    true,
                    channels.clone(),
                    None,
                    Some(vt.clone()),
                )
                .await?;

                let mut keys = Vec::new();
                let mut conns = Vec::new();
                for _ in 0..2 {
                    // Space the two joins as real reconnects are, on the
                    // gateway's clock.
                    vt.advance(Duration::from_secs(2));
                    let mut joiner_key = [0u8; 16];
                    GlobalRng::fill_bytes(&mut joiner_key);
                    let mut payload = PROTOC_VERSION.to_vec();
                    payload.extend_from_slice(&joiner_key);
                    let intro =
                        PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, &gw_pub);
                    remote.send(gw_addr, intro.data());
                    let gw_key = tokio::time::timeout(WAIT, async {
                        loop {
                            if let Some(msg) = open(remote.recv().await, joiner_key) {
                                let (key, _, _) = ack_ok_parts(&msg.payload)
                                    .expect("the gateway answers with a success ack");
                                break key;
                            }
                        }
                    })
                    .await
                    .expect("the gateway answers the intro");
                    let ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                    remote.send(gw_addr, ack.data());
                    let conn = tokio::time::timeout(WAIT, gw_conns.recv())
                        .await?
                        .expect("the gateway hands over the connection");
                    keys.push(gw_key);
                    conns.push(conn);
                }
                assert_ne!(
                    keys[0], keys[1],
                    "each handshake must get its own inbound key"
                );
                Ok(())
            }

            /// Starts a gateway handshake from the scripted joiner and returns
            /// once the gateway has sent its ack, before the joiner's ack:
            /// the gateway is now waiting for it. Returns the gateway's
            /// connection receiver, its address and the two session keys
            /// (gateway's inbound, joiner's inbound).
            async fn gateway_waiting_for_ack(
                remote: &mut ScriptedRemote,
                channels: &Channels,
                vt: VirtualTime,
            ) -> anyhow::Result<(
                mpsc::Receiver<PeerConnection<MockSocket, VirtualTime>>,
                SocketAddr,
                OutboundConnectionHandler<MockSocket, VirtualTime>,
                TransportPublicKey,
                [u8; 16],
                [u8; 16],
            )> {
                let (gw_pub, (gw, gw_conns), gw_addr) = create_mock_peer_internal_vt(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    true,
                    channels.clone(),
                    None,
                    Some(vt),
                )
                .await?;
                let (gw_key, joiner_key) = send_intro(remote, &gw_pub, gw_addr).await;
                Ok((gw_conns, gw_addr, gw, gw_pub, gw_key, joiner_key))
            }

            /// Sends a join intro from the scripted joiner and returns once the
            /// gateway answers it with a success ack: (gateway's inbound key,
            /// joiner's inbound key).
            async fn send_intro(
                remote: &mut ScriptedRemote,
                gw_pub: &TransportPublicKey,
                gw_addr: SocketAddr,
            ) -> ([u8; 16], [u8; 16]) {
                let (intro, joiner_key) = join_intro(gw_pub);
                remote.send(gw_addr, &intro);
                let gw_key = await_ack(remote, joiner_key, WAIT)
                    .await
                    .expect("the gateway answers the intro");
                (gw_key, joiner_key)
            }

            /// A join intro to the gateway and the joiner key it carries.
            fn join_intro(gw_pub: &TransportPublicKey) -> (Vec<u8>, [u8; 16]) {
                let mut joiner_key = [0u8; 16];
                GlobalRng::fill_bytes(&mut joiner_key);
                let mut payload = PROTOC_VERSION.to_vec();
                payload.extend_from_slice(&joiner_key);
                let intro = PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, gw_pub);
                (intro.data().to_vec(), joiner_key)
            }

            /// The gateway's inbound key from its success ack to the intro
            /// carrying `joiner_key`, or `None` if none arrives within `within`
            /// (wall-clock).
            async fn await_ack(
                remote: &mut ScriptedRemote,
                joiner_key: [u8; 16],
                within: Duration,
            ) -> Option<[u8; 16]> {
                tokio::time::timeout(within, async {
                    loop {
                        if let Some(msg) = open(remote.recv().await, joiner_key) {
                            let (key, _, _) = ack_ok_parts(&msg.payload)
                                .expect("the gateway answers with a success ack");
                            break key;
                        }
                    }
                })
                .await
                .ok()
            }

            fn junk_packet() -> Vec<u8> {
                let mut junk = vec![0u8; 64];
                GlobalRng::fill_bytes(&mut junk);
                junk[0] = crate::transport::crypto::PACKET_TYPE_SYMMETRIC;
                junk
            }

            /// A packet from the joiner's address that does not decrypt under
            /// the gateway's inbound key, arriving before the real ack, is
            /// dropped; the gateway keeps waiting and the handshake completes.
            #[tokio::test]
            async fn gateway_ack_wait_skips_an_undecryptable_packet() -> anyhow::Result<()> {
                let vt = VirtualTime::new();
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (mut gw_conns, gw_addr, _gw, _gw_pub, gw_key, joiner_key) =
                    gateway_waiting_for_ack(&mut remote, &channels, vt.clone()).await?;

                remote.send(gw_addr, &junk_packet());
                let mut other_key = [0u8; 16];
                GlobalRng::fill_bytes(&mut other_key);
                let wrong_key_ack =
                    SymmetricMessage::ack_ok(&cipher(other_key), joiner_key, gw_addr)?;
                remote.send(gw_addr, wrong_key_ack.data());

                let ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                remote.send(gw_addr, ack.data());
                let conn = tokio::time::timeout(WAIT, gw_conns.recv())
                    .await
                    .expect("the handshake completes after the stray packets")
                    .expect("the gateway hands over the connection");
                assert_eq!(conn.remote_addr(), remote.addr);
                assert_eq!(
                    crate::transport::TRANSPORT_METRICS
                        .handshake_unauthenticated_dropped_from(remote.addr),
                    2,
                    "both stray packets are counted, the real ack is not"
                );
                Ok(())
            }

            /// Stray packets do not extend the wait: the handshake still ends
            /// at the original 5 s deadline. One stray packet per virtual
            /// second until the deadline, each counted before the clock moves,
            /// so nothing is queued when the deadline fires and the timeout is
            /// the only ready arm. The proof the handshake ended is that the
            /// gateway answers a fresh intro from the same address: while the
            /// first handshake waits, intros from it are ignored as duplicates.
            /// The first attempt's ack, sent after that, completes nothing.
            /// Catches a fail-fast on the first stray packet (no drops are
            /// counted), a deadline restarted per packet, and a deadline of
            /// more than 5.5 s: the first handshake still waits at 5.5 s, so
            /// the fresh intro is ignored.
            #[tokio::test]
            async fn gateway_ack_wait_deadline_is_not_extended_by_stray_packets()
            -> anyhow::Result<()> {
                let vt = VirtualTime::new();
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (mut gw_conns, gw_addr, _gw, gw_pub, gw_key, joiner_key) =
                    gateway_waiting_for_ack(&mut remote, &channels, vt.clone()).await?;

                for i in 0..5usize {
                    remote.send(gw_addr, &junk_packet());
                    wait_for_drops(remote.addr, i + 1).await;
                    vt.advance(Duration::from_secs(1));
                }
                // t = 5 s, the original deadline, reached with nothing queued.
                // Move just past it, then show the first handshake has ended:
                // a deadline of more than 5.5 s fails here.
                vt.advance(Duration::from_millis(500));
                // The gateway's handshake task sees its deadline only when it
                // is next polled, so an intro can still find it pending and be
                // ignored as a duplicate. Resend it until it is answered; a
                // handshake still waiting (a deadline that strays had
                // extended) answers none of them.
                // The same intro each time, so an ack that arrives after its
                // try still carries the key the next try waits for.
                let (intro, new_joiner_key) = join_intro(&gw_pub);
                let mut answered = false;
                for _ in 0..50 {
                    remote.send(gw_addr, &intro);
                    if await_ack(&mut remote, new_joiner_key, Duration::from_millis(100))
                        .await
                        .is_some()
                    {
                        answered = true;
                        break;
                    }
                }
                assert!(
                    answered,
                    "the first handshake must end at its 5 s deadline, freeing the address"
                );

                let late_ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                remote.send(gw_addr, late_ack.data());
                // The new handshake drops it: it is not under the new key.
                wait_for_drops(remote.addr, 6).await;
                assert!(
                    gw_conns.try_recv().is_err(),
                    "the first attempt's ack must complete nothing after its deadline"
                );
                assert_eq!(
                    crate::transport::TRANSPORT_METRICS
                        .handshake_unauthenticated_dropped_from(remote.addr),
                    6,
                    "five strays while waiting, then the late ack in the new handshake"
                );
                Ok(())
            }

            /// Stray packets, then a valid ack at 4 s of virtual time: the
            /// handshake completes. Catches a deadline shortened to 4 s or less:
            /// one more stray at 4 s must be counted, and after counting it the
            /// wait loops straight back to its deadline in the same poll, so a
            /// deadline already passed ends the handshake before the ack.
            #[tokio::test]
            async fn gateway_ack_wait_completes_before_the_deadline() -> anyhow::Result<()> {
                let vt = VirtualTime::new();
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (mut gw_conns, gw_addr, _gw, _gw_pub, gw_key, joiner_key) =
                    gateway_waiting_for_ack(&mut remote, &channels, vt.clone()).await?;

                for i in 0..3usize {
                    remote.send(gw_addr, &junk_packet());
                    wait_for_drops(remote.addr, i + 1).await;
                }
                vt.advance(Duration::from_secs(4));
                remote.send(gw_addr, &junk_packet());
                wait_for_drops(remote.addr, 4).await;
                let ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                remote.send(gw_addr, ack.data());
                let conn = tokio::time::timeout(WAIT, gw_conns.recv())
                    .await
                    .expect("the handshake completes before the deadline")
                    .expect("the gateway hands over the connection");
                assert_eq!(conn.remote_addr(), remote.addr);
                Ok(())
            }

            /// Stray packets filling the handshake channel to capacity minus
            /// one (99, then the valid ack) do not fail the handshake, and
            /// every stray packet is counted. A stray past the capacity is
            /// dropped by the listener before this wait sees it, as is any
            /// other packet that finds the channel full.
            #[tokio::test]
            async fn gateway_ack_wait_tolerates_many_stray_packets() -> anyhow::Result<()> {
                // The strays and the ack are all queued before the gateway reads
                // any, so STRAYS + 1 must fit the handshake channel.
                const STRAYS: usize = GATEWAY_HANDSHAKE_CHANNEL_CAPACITY - 1;
                let vt = VirtualTime::new();
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (mut gw_conns, gw_addr, _gw, _gw_pub, gw_key, joiner_key) =
                    gateway_waiting_for_ack(&mut remote, &channels, vt.clone()).await?;
                for _ in 0..STRAYS {
                    remote.send(gw_addr, &junk_packet());
                }
                let ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                remote.send(gw_addr, ack.data());
                let conn = tokio::time::timeout(WAIT, gw_conns.recv())
                    .await
                    .expect("the handshake completes after the stray packets")
                    .expect("the gateway hands over the connection");
                assert_eq!(conn.remote_addr(), remote.addr);
                assert_eq!(
                    crate::transport::TRANSPORT_METRICS
                        .handshake_unauthenticated_dropped_from(remote.addr),
                    STRAYS
                );
                Ok(())
            }

            /// A peer that restarts from the same IP:port and reconnects
            /// through `accept_restarted_peer` gets a new inbound key for each
            /// restart, different from the first session's key and from the
            /// previous restart's.
            #[tokio::test]
            async fn restart_accepted_by_a_peer_gets_a_fresh_inbound_key() -> anyhow::Result<()> {
                let vt = VirtualTime::new();
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                // The inbound receiver is kept and drained: the listener stops
                // when it cannot deliver an accepted restart.
                let (peer_pub, (mut peer, mut inbound_conns), peer_addr) =
                    create_mock_peer_internal_vt(
                        PacketDropPolicy::ReceiveAll,
                        PacketDelayPolicy::NoDelay,
                        false,
                        channels.clone(),
                        None,
                        Some(vt.clone()),
                    )
                    .await?;

                // First session: the peer dials the remote and answers its
                // intro, so it holds an established connection to the remote.
                let conn = peer
                    .connect(remote.keypair.public().clone(), remote.addr)
                    .await;
                let conn = tokio::spawn(conn);
                let intro = remote.recv().await;
                let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&intro)
                    .try_decrypt_asym(remote.keypair.secret())
                    .expect("the first packet is the peer's intro");
                let (_, first_key) =
                    split_asym_intro_payload(decrypted.data()).expect("well-formed intro");
                let mut remote_key = [0u8; 16];
                GlobalRng::fill_bytes(&mut remote_key);
                let mut payload = PROTOC_VERSION.to_vec();
                payload.extend_from_slice(&remote_key);
                let our_intro =
                    PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(&payload, &peer_pub);
                remote.send(peer_addr, our_intro.data());
                let ack = SymmetricMessage::ack_ok(&cipher(first_key), remote_key, peer_addr)?;
                remote.send(peer_addr, ack.data());
                let _first_conn = established(conn).await;

                // Real-time bound only as a hang guard: the sockets are in-memory
                // and the peer's clock is virtual, so a healthy run answers at
                // once. It is generous so a heavily loaded host cannot trip it.
                const WAIT_REAL: Duration = Duration::from_secs(30);

                // Each restart: the same address sends a new intro. A retry
                // covers the window in which the previous restart's handshake
                // has not yet been recorded as an established connection.
                let mut keys = vec![first_key];
                let mut restarted = Vec::new();
                for _ in 0..2 {
                    let mut joiner_key = [0u8; 16];
                    GlobalRng::fill_bytes(&mut joiner_key);
                    let mut payload = PROTOC_VERSION.to_vec();
                    payload.extend_from_slice(&joiner_key);
                    let mut accepted = None;
                    for _ in 0..20 {
                        // The restart-intro rate limit (one per second per
                        // IP:port) runs on the peer's clock.
                        vt.advance(Duration::from_secs(2));
                        let intro = PacketData::<_, MAX_PACKET_SIZE>::encrypt_with_pubkey(
                            &payload, &peer_pub,
                        );
                        remote.send(peer_addr, intro.data());
                        let answer = tokio::time::timeout(WAIT_REAL, async {
                            loop {
                                let packet = remote.inbound.recv().await.expect("channel open");
                                if let Some(msg) = open(packet.data, joiner_key) {
                                    if let Some((key, _, _)) = ack_ok_parts(&msg.payload) {
                                        break key;
                                    }
                                }
                            }
                        })
                        .await;
                        if let Ok(key) = answer {
                            accepted = Some(key);
                            break;
                        }
                    }
                    let key = accepted.expect("the peer accepts the restarted remote");
                    let ack = SymmetricMessage::ack_ok(&cipher(key), joiner_key, peer_addr)?;
                    remote.send(peer_addr, ack.data());
                    // The restarted session is delivered once its handshake
                    // completes; until then the address has no recorded state.
                    restarted.push(
                        tokio::time::timeout(WAIT_REAL, inbound_conns.recv())
                            .await
                            .expect("the restarted session is delivered")
                            .expect("channel open"),
                    );
                    keys.push(key);
                }
                assert_ne!(keys[1], keys[0], "a restart must not reuse the first key");
                assert_ne!(keys[2], keys[1], "each restart must get its own key");
                assert_ne!(keys[2], keys[0], "a restart must not reuse the first key");
                Ok(())
            }

            /// Hole punch, the side that answered the remote's intro
            /// (`RemoteInbound` arm): the WAN bench case.
            #[tokio::test]
            async fn hole_punch_remote_inbound() -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (conn, peer_addr, _peer, peer_key, remote_key) =
                    peer_waiting_for_completion(&mut remote, &channels).await?;
                let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
                remote.send(peer_addr, ack.data());
                let mut conn = established(conn).await;
                assert!(completed_in_remote_inbound(peer_addr, remote.addr));
                let data_id = receipt_for_id_0_is_not_credited(
                    &mut conn,
                    &mut remote,
                    peer_addr,
                    peer_key,
                    remote_key,
                )
                .await?;
                receipt_for_the_message_is_credited(
                    &mut conn, &remote, peer_addr, peer_key, data_id, true,
                )
                .await
            }

            /// Hole punch, the side that completed on the remote's ack (the
            /// ack path), which then sends its own one-shot ack at id 0.
            #[tokio::test]
            async fn hole_punch_ack_path() -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let (_peer_pub, mut peer, peer_addr) = create_mock_peer_with_virtual_time(
                    PacketDropPolicy::ReceiveAll,
                    PacketDelayPolicy::NoDelay,
                    channels.clone(),
                    VirtualTime::new(),
                )
                .await?;
                let conn = peer
                    .connect(remote.keypair.public().clone(), remote.addr)
                    .await;
                let conn = tokio::spawn(conn);
                let intro = remote.recv().await;
                let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&intro)
                    .try_decrypt_asym(remote.keypair.secret())
                    .expect("the first packet is the peer's intro");
                let (_, peer_key) =
                    split_asym_intro_payload(decrypted.data()).expect("well-formed intro");
                let mut remote_key = [0u8; 16];
                GlobalRng::fill_bytes(&mut remote_key);
                // Answer the intro with an ack instead of an intro of our
                // own, so the peer completes on the ack path.
                let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
                remote.send(peer_addr, ack.data());
                let mut conn = established(conn).await;
                assert!(!completed_in_remote_inbound(peer_addr, remote.addr));
                let data_id = receipt_for_id_0_is_not_credited(
                    &mut conn,
                    &mut remote,
                    peer_addr,
                    peer_key,
                    remote_key,
                )
                .await?;
                receipt_for_the_message_is_credited(
                    &mut conn, &remote, peer_addr, peer_key, data_id, true,
                )
                .await
            }

            /// Gateway side: its success ack goes out at id 0. The message
            /// must also still be retransmitted when its own receipt never
            /// comes.
            #[tokio::test]
            async fn gateway() -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let vt = VirtualTime::new();
                let (mut conn, gw_addr, _gw, gw_key, joiner_key) =
                    gateway_connection(&mut remote, &channels, vt.clone()).await?;
                let data_id = receipt_for_id_0_is_not_credited(
                    &mut conn,
                    &mut remote,
                    gw_addr,
                    gw_key,
                    joiner_key,
                )
                .await?;
                let is_message = |m: &SymmetricMessage| {
                    m.packet_id == data_id
                        && matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. })
                };
                let seen = drive(
                    &vt,
                    &mut conn,
                    &mut remote,
                    joiner_key,
                    Duration::from_secs(10),
                    is_message,
                )
                .await;
                assert!(
                    seen.iter().any(is_message),
                    "the message was never retransmitted (packet id {data_id})"
                );
                receipt_for_the_message_is_credited(
                    &mut conn, &remote, gw_addr, gw_key, data_id, false,
                )
                .await
            }

            /// The gateway knows its success ack was delivered when the
            /// handshake completes, so it does not keep it pending on the
            /// connection or resend it.
            #[tokio::test]
            async fn gateway_does_not_resend_its_handshake_ack() -> anyhow::Result<()> {
                let channels: Channels = Arc::new(crate::util::compact_dashmap());
                let mut remote = ScriptedRemote::new(&channels);
                let vt = VirtualTime::new();
                let (mut conn, _gw_addr, _gw, _gw_key, joiner_key) =
                    gateway_connection(&mut remote, &channels, vt.clone()).await?;
                assert_eq!(conn.congestion_probe().flightsize, 0);
                // Several RTOs, with no receipt for anything.
                let seen = drive(
                    &vt,
                    &mut conn,
                    &mut remote,
                    joiner_key,
                    Duration::from_secs(10),
                    |_| false,
                )
                .await;
                let acks = seen
                    .iter()
                    .filter(|m| ack_ok_parts(&m.payload).is_some())
                    .count();
                assert_eq!(acks, 0, "the gateway resent its handshake ack: {seen:?}");

                // Premise: driving the clock this way does make the
                // connection resend an unacknowledged packet.
                let data_id = send_first_message(&mut conn, &mut remote, joiner_key).await?;
                let seen = drive(
                    &vt,
                    &mut conn,
                    &mut remote,
                    joiner_key,
                    Duration::from_secs(10),
                    |m| m.packet_id == data_id,
                )
                .await;
                assert!(
                    seen.iter().any(|m| m.packet_id == data_id),
                    "premise: an unacknowledged message is resent within the same span"
                );
                Ok(())
            }

            /// Intros on an established address: the listener decides each one,
            /// and a handshake one starts replaces the session only once it
            /// completes.
            mod established_intro {
                use super::*;

                type Conn = PeerConnection<MockSocket, VirtualTime>;

                /// A data packet the scripted remote sends under `key`.
                fn data(key: [u8; 16], id: u32, body: &'static [u8]) -> Vec<u8> {
                    SymmetricMessage::serialize_msg_to_packet_data(
                        id,
                        SymmetricMessagePayload::ShortMessage {
                            payload: bytes::Bytes::from_static(body),
                        },
                        &cipher(key),
                        vec![],
                    )
                    .expect("encrypt")
                    .data()
                    .to_vec()
                }

                /// Whether `conn` delivers `body` as its next message.
                async fn delivers(conn: &mut Conn, body: &[u8]) -> bool {
                    matches!(
                        tokio::time::timeout(WAIT, conn.recv()).await,
                        Ok(Ok(m)) if m == body
                    )
                }

                /// Whether `conn` has ended (its `recv()` fails).
                async fn ended(conn: &mut Conn) -> bool {
                    matches!(tokio::time::timeout(WAIT, conn.recv()).await, Ok(Err(_)))
                }

                /// Whether any datagram queued for `remote` is a success ack
                /// under `key`.
                fn acked_under(remote: &mut ScriptedRemote, key: [u8; 16]) -> bool {
                    let mut found = false;
                    while let Ok(packet) = remote.inbound.try_recv() {
                        if let Some(msg) = open(packet.data, key) {
                            found |= ack_ok_parts(&msg.payload).is_some();
                        }
                    }
                    found
                }

                /// Sends one new intro to `to` from the scripted remote, after
                /// moving the clock past the 1/s limit, and waits for its
                /// answer. Returns (inbound key in the answer, key the intro
                /// carried). The intro is sent once, so there is exactly one
                /// answer to wait for.
                async fn restart_answered(
                    remote: &mut ScriptedRemote,
                    vt: &VirtualTime,
                    to_pub: &TransportPublicKey,
                    to: SocketAddr,
                ) -> Option<([u8; 16], [u8; 16])> {
                    let (intro, key) = join_intro(to_pub);
                    vt.advance(Duration::from_secs(2));
                    remote.send(to, &intro);
                    await_ack(remote, key, WAIT)
                        .await
                        .map(|answer| (answer, key))
                }

                /// A gateway holding an established session with the scripted
                /// joiner.
                async fn gateway_session(
                    remote: &mut ScriptedRemote,
                    channels: &Channels,
                    vt: VirtualTime,
                ) -> anyhow::Result<(
                    mpsc::Receiver<Conn>,
                    Conn,
                    SocketAddr,
                    OutboundConnectionHandler<MockSocket, VirtualTime>,
                    TransportPublicKey,
                    [u8; 16],
                    [u8; 16],
                )> {
                    let (mut gw_conns, gw_addr, gw, gw_pub, gw_key, joiner_key) =
                        gateway_waiting_for_ack(remote, channels, vt).await?;
                    let ack = SymmetricMessage::ack_ok(&cipher(gw_key), joiner_key, gw_addr)?;
                    remote.send(gw_addr, ack.data());
                    let conn = tokio::time::timeout(WAIT, gw_conns.recv())
                        .await?
                        .expect("the gateway hands over the connection");
                    Ok((gw_conns, conn, gw_addr, gw, gw_pub, gw_key, joiner_key))
                }

                /// A non-gateway peer holding an established session with the
                /// scripted remote, which it dialled. Returns the peer's
                /// inbound-connection receiver (restarts are delivered there),
                /// the session, the peer's key and address, and the session's
                /// keys (the peer's inbound key, the remote's).
                async fn peer_session(
                    remote: &mut ScriptedRemote,
                    channels: &Channels,
                    vt: VirtualTime,
                ) -> anyhow::Result<(
                    mpsc::Receiver<Conn>,
                    Conn,
                    OutboundConnectionHandler<MockSocket, VirtualTime>,
                    TransportPublicKey,
                    SocketAddr,
                    [u8; 16],
                    [u8; 16],
                )> {
                    let (peer_pub, (mut peer, inbound_conns), peer_addr) =
                        create_mock_peer_internal_vt(
                            PacketDropPolicy::ReceiveAll,
                            PacketDelayPolicy::NoDelay,
                            false,
                            channels.clone(),
                            None,
                            Some(vt),
                        )
                        .await?;
                    let conn = peer
                        .connect(remote.keypair.public().clone(), remote.addr)
                        .await;
                    let conn = tokio::spawn(conn);
                    let intro = remote.recv().await;
                    let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&intro)
                        .try_decrypt_asym(remote.keypair.secret())
                        .expect("the first packet is the peer's intro");
                    let (_, peer_key) =
                        split_asym_intro_payload(decrypted.data()).expect("well-formed intro");
                    let (our_intro, remote_key) = join_intro(&peer_pub);
                    remote.send(peer_addr, &our_intro);
                    let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
                    remote.send(peer_addr, ack.data());
                    let conn = established(conn).await;
                    Ok((
                        inbound_conns,
                        conn,
                        peer,
                        peer_pub,
                        peer_addr,
                        peer_key,
                        remote_key,
                    ))
                }

                /// An intro on an established gateway session that the listener
                /// declines (here: within a second of the last one) is dropped
                /// at the listener: the session never sees it, so nothing
                /// answers it. One within the limit is still answered.
                #[tokio::test]
                async fn a_declined_intro_never_reaches_the_gateway_session() -> anyhow::Result<()>
                {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (_gw_conns, mut conn, gw_addr, _gw, gw_pub, gw_key, joiner_key) =
                        gateway_session(&mut remote, &channels, vt.clone()).await?;

                    acked_under(&mut remote, joiner_key);
                    // The join recorded the address's 1/s slot, so these are
                    // declined. The data packet after them shows the session
                    // has processed everything sent before it.
                    for _ in 0..5 {
                        let (intro, _) = join_intro(&gw_pub);
                        remote.send(gw_addr, &intro);
                    }
                    remote.send(gw_addr, &data(gw_key, 1, b"marker"));
                    assert!(delivers(&mut conn, b"marker").await);
                    assert!(
                        !acked_under(&mut remote, joiner_key),
                        "a declined intro must not be answered by the session"
                    );
                    assert_eq!(
                        conn.undecryptable_dropped(),
                        0,
                        "a declined intro must be dropped at the listener"
                    );

                    // Within the limit: the listener answers it.
                    assert!(
                        restart_answered(&mut remote, &vt, &gw_pub, gw_addr)
                            .await
                            .is_some(),
                        "an intro within the limit is answered"
                    );
                    Ok(())
                }

                /// The same on a non-gateway peer.
                #[tokio::test]
                async fn a_declined_intro_never_reaches_the_peer_session() -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (_inbound, mut conn, _peer, peer_pub, peer_addr, peer_key, remote_key) =
                        peer_session(&mut remote, &channels, vt.clone()).await?;
                    // The handshake's own acks.
                    acked_under(&mut remote, remote_key);
                    // The remote's own intro recorded the 1/s slot.
                    let (intro, _) = join_intro(&peer_pub);
                    remote.send(peer_addr, &intro);
                    remote.send(peer_addr, &data(peer_key, 1, b"marker"));
                    assert!(delivers(&mut conn, b"marker").await);
                    assert!(
                        !acked_under(&mut remote, remote_key),
                        "a declined intro must not be answered by the session"
                    );
                    assert_eq!(
                        conn.undecryptable_dropped(),
                        0,
                        "a declined intro must be dropped at the listener"
                    );
                    Ok(())
                }

                /// A valid intro on an established gateway session from a
                /// sender that never completes the handshake: the session keeps
                /// working while the handshake is pending and after it times
                /// out, and a late answer to it completes nothing.
                #[tokio::test]
                async fn an_unfinished_restart_leaves_the_gateway_session_working()
                -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut gw_conns, mut conn, gw_addr, _gw, gw_pub, gw_key, _) =
                        gateway_session(&mut remote, &channels, vt.clone()).await?;

                    let (pending_key, pending_intro_key) =
                        restart_answered(&mut remote, &vt, &gw_pub, gw_addr)
                            .await
                            .expect("the gateway answers the intro");
                    remote.send(gw_addr, &data(gw_key, 1, b"during"));
                    assert!(
                        delivers(&mut conn, b"during").await,
                        "the session must keep working while the handshake is pending"
                    );

                    // Past the handshake's deadline.
                    vt.advance(GATEWAY_HANDSHAKE_DEADLINE + Duration::from_secs(1));
                    remote.send(gw_addr, &data(gw_key, 2, b"after"));
                    assert!(
                        delivers(&mut conn, b"after").await,
                        "the session must outlive the unfinished handshake"
                    );
                    let late =
                        SymmetricMessage::ack_ok(&cipher(pending_key), pending_intro_key, gw_addr)?;
                    remote.send(gw_addr, late.data());
                    remote.send(gw_addr, &data(gw_key, 3, b"still"));
                    assert!(delivers(&mut conn, b"still").await);
                    assert!(
                        gw_conns.try_recv().is_err(),
                        "the ended handshake's answer must complete nothing"
                    );
                    Ok(())
                }

                /// A restart that completes the handshake replaces the gateway
                /// session at once: the new session is delivered and the old
                /// one ends.
                #[tokio::test]
                async fn a_completed_restart_replaces_the_gateway_session() -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut gw_conns, mut conn, gw_addr, _gw, gw_pub, _, _) =
                        gateway_session(&mut remote, &channels, vt.clone()).await?;

                    let (new_key, intro_key) = restart_answered(&mut remote, &vt, &gw_pub, gw_addr)
                        .await
                        .expect("the gateway answers the intro");
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), intro_key, gw_addr)?;
                    remote.send(gw_addr, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, gw_conns.recv())
                        .await?
                        .expect("the restarted session is delivered");
                    assert!(ended(&mut conn).await, "the old session ends");
                    remote.send(gw_addr, &data(new_key, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    Ok(())
                }

                /// If the session ends while a restart handshake is pending, the
                /// handshake goes on and completes as an ordinary one.
                #[tokio::test]
                async fn a_restart_outlives_a_session_that_ends_first() -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut gw_conns, conn, gw_addr, _gw, gw_pub, gw_key, _) =
                        gateway_session(&mut remote, &channels, vt.clone()).await?;

                    let (new_key, intro_key) = restart_answered(&mut remote, &vt, &gw_pub, gw_addr)
                        .await
                        .expect("the gateway answers the intro");
                    // The session ends; the listener notices on its next packet,
                    // which it handles before the ack sent after it (one
                    // ordered inbound queue).
                    let handed_on = restart_handoff_test_counts::get(remote.addr);
                    drop(conn);
                    remote.send(gw_addr, &data(gw_key, 1, b"late"));
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), intro_key, gw_addr)?;
                    remote.send(gw_addr, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, gw_conns.recv())
                        .await?
                        .expect("the restarted session is delivered");
                    assert_eq!(
                        restart_handoff_test_counts::get(remote.addr),
                        handed_on + 1,
                        "the handshake went on as an ordinary one after the session ended"
                    );
                    remote.send(gw_addr, &data(new_key, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    Ok(())
                }

                /// Once a pending restart has gone on as an ordinary handshake
                /// (its session ended), a repeat of its intro is dropped as for
                /// any gateway handshake: it is not answered again and takes
                /// no key, and the handshake still completes.
                #[tokio::test]
                async fn a_repeated_intro_is_dropped_once_the_restart_is_ordinary()
                -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut gw_conns, conn, gw_addr, _gw, gw_pub, gw_key, _) =
                        gateway_session(&mut remote, &channels, vt.clone()).await?;

                    let (intro, intro_key) = join_intro(&gw_pub);
                    vt.advance(Duration::from_secs(2));
                    remote.send(gw_addr, &intro);
                    let new_key = await_ack(&mut remote, intro_key, WAIT)
                        .await
                        .expect("the intro is answered");
                    let handed_on = restart_handoff_test_counts::get(remote.addr);
                    drop(conn);
                    remote.send(gw_addr, &data(gw_key, 1, b"late"));
                    // Past the 1/s limit, within the handshake's deadline.
                    vt.advance(Duration::from_millis(1500));
                    let resent = restart_ack_resend_test_counts::get(remote.addr);
                    let taken = intro_cost_test_counts::get(remote.addr);
                    remote.send(gw_addr, &intro);
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), intro_key, gw_addr)?;
                    remote.send(gw_addr, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, gw_conns.recv())
                        .await?
                        .expect("the handshake completes");
                    assert_eq!(
                        restart_handoff_test_counts::get(remote.addr),
                        handed_on + 1,
                        "the restart went on as an ordinary handshake"
                    );
                    assert_eq!(
                        restart_ack_resend_test_counts::get(remote.addr),
                        resent,
                        "the repeat is not answered from the restart"
                    );
                    assert_eq!(
                        intro_cost_test_counts::get(remote.addr),
                        taken,
                        "the repeat takes no key or ramp slot"
                    );
                    remote.send(gw_addr, &data(new_key, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    Ok(())
                }

                /// A newer valid intro carrying a different key replaces a
                /// restart handshake that has not completed, so the remote's
                /// next intro is answered without waiting for the first
                /// handshake's deadline, and its handshake replaces the
                /// session well within that deadline.
                #[tokio::test]
                async fn a_newer_intro_replaces_an_unfinished_gateway_restart() -> anyhow::Result<()>
                {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut gw_conns, mut conn, gw_addr, _gw, gw_pub, _, _) =
                        gateway_session(&mut remote, &channels, vt.clone()).await?;

                    let (stale_key, stale_intro_key) =
                        restart_answered(&mut remote, &vt, &gw_pub, gw_addr)
                            .await
                            .expect("the gateway answers the first intro");
                    let first_answered = vt.now_nanos();
                    let (new_key, intro_key) = restart_answered(&mut remote, &vt, &gw_pub, gw_addr)
                        .await
                        .expect("a newer intro is answered while the first is pending");
                    assert!(
                        Duration::from_nanos(vt.now_nanos() - first_answered)
                            < GATEWAY_HANDSHAKE_DEADLINE,
                        "answered before the first handshake's deadline"
                    );
                    // The replaced handshake's answer (to a different intro)
                    // completes nothing.
                    let late =
                        SymmetricMessage::ack_ok(&cipher(stale_key), stale_intro_key, gw_addr)?;
                    remote.send(gw_addr, late.data());
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), intro_key, gw_addr)?;
                    remote.send(gw_addr, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, gw_conns.recv())
                        .await?
                        .expect("the newer restart is delivered");
                    assert!(ended(&mut conn).await, "the old session ends");
                    remote.send(gw_addr, &data(new_key, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    assert!(
                        gw_conns.try_recv().is_err(),
                        "only one session is delivered"
                    );
                    Ok(())
                }

                /// A joiner resends one intro, unchanged, until it hears an
                /// answer. A resend arriving after the 1/s limit, with the
                /// first answer still on its way, is answered with the same
                /// handshake's key instead of replacing it, so an ack under
                /// the FIRST answer's key completes the restart.
                async fn a_repeated_intro_keeps_the_pending_restart_on(
                    gateway: bool,
                ) -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    // The handler is kept alive for the test's length.
                    let (mut sessions, mut conn, to, _handler, to_pub) = if gateway {
                        let (gw_conns, conn, gw_addr, gw, gw_pub, _, _) =
                            gateway_session(&mut remote, &channels, vt.clone()).await?;
                        (gw_conns, conn, gw_addr, gw, gw_pub)
                    } else {
                        let (inbound, conn, peer, peer_pub, peer_addr, _, _) =
                            peer_session(&mut remote, &channels, vt.clone()).await?;
                        (inbound, conn, peer_addr, peer, peer_pub)
                    };
                    let (intro, intro_key) = join_intro(&to_pub);
                    vt.advance(Duration::from_secs(2));
                    remote.send(to, &intro);
                    let first = await_ack(&mut remote, intro_key, WAIT)
                        .await
                        .expect("the intro is answered");
                    let resent = restart_ack_resend_test_counts::get(remote.addr);
                    vt.advance(Duration::from_millis(1500));
                    remote.send(to, &intro);
                    let second = await_ack(&mut remote, intro_key, WAIT)
                        .await
                        .expect("the repeat is answered");
                    assert_eq!(second, first, "the repeat is answered with the same key");
                    assert_eq!(
                        restart_ack_resend_test_counts::get(remote.addr),
                        resent + 1,
                        "answered from the pending handshake"
                    );
                    let ack = SymmetricMessage::ack_ok(&cipher(first), intro_key, to)?;
                    remote.send(to, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, sessions.recv())
                        .await?
                        .expect("the restart completes on the first answer's key");
                    assert!(ended(&mut conn).await, "the old session ends");
                    remote.send(to, &data(first, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    Ok(())
                }

                #[tokio::test]
                async fn a_repeated_intro_keeps_the_pending_gateway_restart() -> anyhow::Result<()>
                {
                    a_repeated_intro_keeps_the_pending_restart_on(true).await
                }

                #[tokio::test]
                async fn a_repeated_intro_keeps_the_pending_peer_restart() -> anyhow::Result<()> {
                    a_repeated_intro_keeps_the_pending_restart_on(false).await
                }

                /// Once a pending restart has been answered (a packet under its
                /// key has reached it), an intro carrying a different key is
                /// dropped before it takes a ramp slot or a session key: it is
                /// not answered, and the answered handshake completes.
                async fn an_answered_restart_drops_a_different_intro_on(
                    gateway: bool,
                ) -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    // The handler is kept alive for the test's length.
                    let (mut sessions, mut conn, to, _handler, to_pub) = if gateway {
                        let (gw_conns, conn, gw_addr, gw, gw_pub, _, _) =
                            gateway_session(&mut remote, &channels, vt.clone()).await?;
                        (gw_conns, conn, gw_addr, gw, gw_pub)
                    } else {
                        let (inbound, conn, peer, peer_pub, peer_addr, _, _) =
                            peer_session(&mut remote, &channels, vt.clone()).await?;
                        (inbound, conn, peer_addr, peer, peer_pub)
                    };
                    let (new_key, intro_key) = restart_answered(&mut remote, &vt, &to_pub, to)
                        .await
                        .expect("the intro is answered");
                    // Past the 1/s limit, within the handshake's deadline.
                    vt.advance(Duration::from_millis(1500));
                    let (other_intro, other_key) = join_intro(&to_pub);
                    let taken = intro_cost_test_counts::get(remote.addr);
                    // Both are queued before the listener runs, so it reads
                    // the intro while the handshake is answered and not yet
                    // complete.
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), intro_key, to)?;
                    remote.send(to, ack.data());
                    remote.send(to, &other_intro);
                    let mut new_conn = tokio::time::timeout(WAIT, sessions.recv())
                        .await?
                        .expect("the answered restart completes");
                    assert_eq!(
                        intro_cost_test_counts::get(remote.addr),
                        taken,
                        "the different intro takes no session key or ramp slot"
                    );
                    assert!(ended(&mut conn).await, "the old session ends");
                    remote.send(to, &data(new_key, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    assert!(
                        await_ack(&mut remote, other_key, Duration::from_millis(500))
                            .await
                            .is_none(),
                        "the different intro is not answered"
                    );
                    Ok(())
                }

                #[tokio::test]
                async fn an_answered_gateway_restart_drops_a_different_intro() -> anyhow::Result<()>
                {
                    an_answered_restart_drops_a_different_intro_on(true).await
                }

                #[tokio::test]
                async fn an_answered_peer_restart_drops_a_different_intro() -> anyhow::Result<()> {
                    an_answered_restart_drops_a_different_intro_on(false).await
                }

                /// [`a_newer_intro_replaces_an_unfinished_gateway_restart`] on
                /// a non-gateway peer.
                #[tokio::test]
                async fn a_newer_intro_replaces_an_unfinished_peer_restart() -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut inbound, mut conn, _peer, peer_pub, peer_addr, _, _) =
                        peer_session(&mut remote, &channels, vt.clone()).await?;

                    restart_answered(&mut remote, &vt, &peer_pub, peer_addr)
                        .await
                        .expect("the peer answers the first intro");
                    let first_answered = vt.now_nanos();
                    let (new_key, intro_key) =
                        restart_answered(&mut remote, &vt, &peer_pub, peer_addr)
                            .await
                            .expect("a newer intro is answered while the first is pending");
                    assert!(
                        Duration::from_nanos(vt.now_nanos() - first_answered)
                            < GATEWAY_HANDSHAKE_DEADLINE
                    );
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), intro_key, peer_addr)?;
                    remote.send(peer_addr, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, inbound.recv())
                        .await?
                        .expect("the newer restart is delivered");
                    assert!(ended(&mut conn).await, "the old session ends");
                    remote.send(peer_addr, &data(new_key, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    Ok(())
                }

                /// A non-gateway accepts a restart intro on an address whose
                /// session has ended, and keeps that intro's 1/s slot, so a
                /// copy of the same intro arriving once the new session is up
                /// is dropped instead of starting a restart beside it.
                #[tokio::test]
                async fn a_late_copy_of_a_reconnect_intro_starts_no_restart() -> anyhow::Result<()>
                {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut inbound, conn, _peer, peer_pub, peer_addr, peer_key, _) =
                        peer_session(&mut remote, &channels, vt.clone()).await?;
                    // The session ends and the listener notices on the next
                    // packet, leaving the address recently closed.
                    drop(conn);
                    remote.send(peer_addr, &data(peer_key, 1, b"late"));

                    let (intro, key) = join_intro(&peer_pub);
                    vt.advance(Duration::from_secs(2));
                    remote.send(peer_addr, &intro);
                    let new_key = await_ack(&mut remote, key, WAIT)
                        .await
                        .expect("the peer accepts the reconnect");
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), key, peer_addr)?;
                    remote.send(peer_addr, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, inbound.recv())
                        .await?
                        .expect("the reconnected session is delivered");
                    acked_under(&mut remote, key);

                    remote.send(peer_addr, &intro);
                    remote.send(peer_addr, &data(new_key, 1, b"marker"));
                    assert!(delivers(&mut new_conn, b"marker").await);
                    assert!(
                        !acked_under(&mut remote, key),
                        "the late copy must not start a restart"
                    );
                    Ok(())
                }

                /// A hole punch whose first ack to the dialling peer is lost
                /// still forms: the remote sends one intro, the peer's retry
                /// timer sends its ack again under the remote's key, and the
                /// peer completes on the remote's answer to that later ack.
                /// Nothing here relies on an established session answering an
                /// intro. This pins existing behaviour of an outbound
                /// handshake in progress; it is not a regression test for the
                /// established-address intro handling.
                #[tokio::test]
                async fn a_hole_punch_forms_when_the_first_ack_is_lost() -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    // The helper reads (and so discards) the peer's first ack.
                    let (conn, peer_addr, _peer, peer_key, remote_key) =
                        peer_waiting_for_completion_at(&mut remote, &channels, vt.clone()).await?;
                    let mut acked = None;
                    for _ in 0..10 {
                        vt.advance(Duration::from_millis(250));
                        if let Some(key) =
                            await_ack(&mut remote, remote_key, Duration::from_millis(200)).await
                        {
                            acked = Some(key);
                            break;
                        }
                    }
                    assert_eq!(acked, Some(peer_key), "the peer acks again");
                    let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
                    remote.send(peer_addr, ack.data());
                    let mut conn = established(conn).await;
                    remote.send(peer_addr, &data(peer_key, 1, b"formed"));
                    assert!(delivers(&mut conn, b"formed").await);
                    Ok(())
                }

                /// The other side of a lost final ack: the peer has completed
                /// on the remote's ack, its one answer is lost, and the remote
                /// sends its ack again. The established session answers it
                /// under the remote's key, so the remote completes too.
                #[tokio::test]
                async fn a_lost_final_ack_is_answered_by_the_session() -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (_peer_pub, mut peer, peer_addr) = create_mock_peer_with_virtual_time(
                        PacketDropPolicy::ReceiveAll,
                        PacketDelayPolicy::NoDelay,
                        channels.clone(),
                        vt.clone(),
                    )
                    .await?;
                    let conn = peer
                        .connect(remote.keypair.public().clone(), remote.addr)
                        .await;
                    let conn = tokio::spawn(conn);
                    let intro = remote.recv().await;
                    let decrypted = PacketData::<_, MAX_PACKET_SIZE>::from_buf(&intro)
                        .try_decrypt_asym(remote.keypair.secret())
                        .expect("the first packet is the peer's intro");
                    let (_, peer_key) =
                        split_asym_intro_payload(decrypted.data()).expect("well-formed intro");
                    let mut remote_key = [0u8; 16];
                    GlobalRng::fill_bytes(&mut remote_key);
                    let ack = SymmetricMessage::ack_ok(&cipher(peer_key), remote_key, peer_addr)?;
                    remote.send(peer_addr, ack.data());
                    let mut conn = established(conn).await;
                    // The peer's answer, which the remote never sees.
                    assert!(
                        acked_under(&mut remote, remote_key),
                        "premise: the peer answers the first ack"
                    );
                    remote.send(peer_addr, ack.data());
                    remote.send(peer_addr, &data(peer_key, 1, b"marker"));
                    assert!(delivers(&mut conn, b"marker").await);
                    assert!(
                        acked_under(&mut remote, remote_key),
                        "the session answers the repeated ack"
                    );
                    Ok(())
                }

                /// [`an_unfinished_restart_leaves_the_gateway_session_working`]
                /// and [`a_completed_restart_replaces_the_gateway_session`] on a
                /// non-gateway peer, one after the other.
                #[tokio::test]
                async fn a_peer_session_is_replaced_only_by_a_completed_restart()
                -> anyhow::Result<()> {
                    let vt = VirtualTime::new();
                    let channels: Channels = Arc::new(crate::util::compact_dashmap());
                    let mut remote = ScriptedRemote::new(&channels);
                    let (mut inbound, mut conn, _peer, peer_pub, peer_addr, peer_key, _) =
                        peer_session(&mut remote, &channels, vt.clone()).await?;

                    restart_answered(&mut remote, &vt, &peer_pub, peer_addr)
                        .await
                        .expect("the peer answers the intro");
                    remote.send(peer_addr, &data(peer_key, 1, b"during"));
                    assert!(
                        delivers(&mut conn, b"during").await,
                        "the session must keep working while the handshake is pending"
                    );
                    vt.advance(GATEWAY_HANDSHAKE_DEADLINE + Duration::from_secs(1));

                    // The unfinished handshake has ended; this one completes.
                    let (new_key, intro_key) =
                        restart_answered(&mut remote, &vt, &peer_pub, peer_addr)
                            .await
                            .expect("a fresh intro is answered");
                    remote.send(peer_addr, &data(peer_key, 2, b"after"));
                    assert!(
                        delivers(&mut conn, b"after").await,
                        "the session must outlive the unfinished handshake"
                    );
                    assert!(
                        inbound.try_recv().is_err(),
                        "nothing replaced the session yet"
                    );
                    let ack = SymmetricMessage::ack_ok(&cipher(new_key), intro_key, peer_addr)?;
                    remote.send(peer_addr, ack.data());
                    let mut new_conn = tokio::time::timeout(WAIT, inbound.recv())
                        .await?
                        .expect("the restarted session is delivered");
                    assert!(ended(&mut conn).await, "the old session ends");
                    remote.send(peer_addr, &data(new_key, 1, b"new"));
                    assert!(delivers(&mut new_conn, b"new").await);
                    Ok(())
                }
            }
        }
    }
}

/// A native dial on a transport with no QUIC upgrades is refused as
/// `Unavailable`. A peer-to-peer dial counts as a native setup; a gateway join
/// does not (its caller counts it), so the A+ pair comparison never sees it.
#[cfg(test)]
mod native_dial_unavailable_tests {
    use super::*;
    use crate::transport::OutboundConnector as _;

    async fn unavailable_dial(addr: SocketAddr, join: bool) -> Vec<String> {
        let (send_queue, _rx) = mpsc::channel(1);
        let handler: OutboundConnectionHandler = OutboundConnectionHandler {
            send_queue,
            time_source: RealTime::new(),
            quic_availability: super::super::quic::QuicAvailabilityWatch::disabled(),
            upgrade_site: Default::default(),
            egress_cap: None,
            quic_endpoint: None,
            quic_stack: std::sync::Weak::new(),
        };
        let dial = super::super::NativeDial {
            addr,
            key: super::super::TransportKeypair::new().public().clone(),
            is_gateway: join,
            within: std::time::Duration::from_secs(8),
            join,
        };
        let result = handler.connect_native(dial).await;
        assert!(matches!(
            result,
            Err(super::super::NativeSetupOutcome::Unavailable)
        ));
        super::super::TRANSPORT_METRICS
            .quic_events_of(addr)
            .into_iter()
            .filter(|event| event.starts_with("(\"setup\""))
            .collect()
    }

    #[tokio::test]
    async fn a_gateway_join_is_not_counted_as_a_native_setup() {
        let peer_to_peer = unavailable_dial("203.0.113.71:4401".parse().unwrap(), false).await;
        assert_eq!(
            peer_to_peer,
            ["(\"setup\", Unavailable)"],
            "premise: a peer-to-peer dial is counted"
        );
        let join = unavailable_dial("203.0.113.72:4401".parse().unwrap(), true).await;
        assert!(join.is_empty(), "a gateway join is not counted: {join:?}");
    }

    #[tokio::test]
    async fn nat_task_join_error_cleans_up_state_and_cleanup_expired_preserves_normal_completion() {
        let mut mgr: ConnectionStateManager<crate::transport::UdpSocket, RealTime> =
            ConnectionStateManager::new(RealTime::new());
        let panicked_addr: SocketAddr = "203.0.113.81:4401".parse().unwrap();
        let completed_addr: SocketAddr = "203.0.113.82:4401".parse().unwrap();

        let (panicked_tx, panicked_rx) = mpsc::channel(1);
        let (panicked_res_tx, panicked_res_rx) = oneshot::channel();
        assert!(mgr.start_nat_traversal(panicked_addr, panicked_tx, panicked_res_tx));

        let (completed_tx, completed_rx) = mpsc::channel(1);
        let (completed_res_tx, _completed_res_rx) = oneshot::channel();
        assert!(mgr.start_nat_traversal(completed_addr, completed_tx, completed_res_tx));

        // A traversal whose receiver is gone before connection_tasks.next() is
        // polled. cleanup_expired MUST NOT reap completed_addr on that basis: the
        // task's result is still to come.
        drop(completed_rx);
        mgr.cleanup_expired();
        assert!(
            mgr.states.contains_key(&completed_addr),
            "cleanup_expired must preserve NatTraversal until connection_tasks.next() drains it"
        );

        // Simulate a traverse_nat JoinError (panic) tagged via tag_nat_task:
        // handle_nat_task_join_error removes state and notifies the caller.
        drop(panicked_rx);
        let panicked_task: tokio::task::JoinHandle<
            NatTaskOutput<crate::transport::UdpSocket, RealTime>,
        > = tokio::spawn(async { panic!("simulated traverse_nat panic") });
        let (tagged_addr, join_res) = tag_nat_task(panicked_task, panicked_addr).await;
        assert_eq!(tagged_addr, panicked_addr);
        let join_err = match join_res {
            Err(err) => err,
            Ok(_) => panic!("panicked task must yield JoinError"),
        };
        mgr.handle_nat_task_join_error(&tagged_addr, join_err.is_cancelled());

        assert!(
            !mgr.states.contains_key(&panicked_addr),
            "JoinError handler must remove NatTraversal state immediately"
        );
        let caller_err = panicked_res_rx
            .await
            .expect("caller must receive explicit TransportError, not RecvError");
        assert!(
            matches!(
                caller_err,
                Err(TransportError::ConnectionEstablishmentFailure { .. })
            ),
            "expected ConnectionEstablishmentFailure"
        );
        // After JoinError cleanup, a new NAT traversal to the same address is allowed.
        let (retry_tx, _retry_rx) = mpsc::channel(1);
        let (retry_res_tx, _retry_res_rx) = oneshot::channel();
        assert!(mgr.start_nat_traversal(panicked_addr, retry_tx, retry_res_tx));
    }
}
