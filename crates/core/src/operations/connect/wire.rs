//! The wire form of [`ConnectMsg`] (#5940).
//!
//! `ConnectMsg` is encoded through [`ConnectMsgWire`]. Its first five variants
//! are today's, with today's payload types, so their bytes are unchanged; the
//! QUIC-native offer and decision are `#[serde(skip)]` fields of the payloads
//! and do not appear in them. Two appended variants, `RequestNative` (index 5)
//! and `ResponseNative` (index 6), carry the payload together with the offer or
//! the decision. Decoding maps both forms to one internal value.
//!
//! An appended variant is emitted only through [`encode_for_peer`], for a peer
//! whose negotiated version is known and at or above the floor, and only when
//! the internal field is `Some`. Every other encode of a message (event logs,
//! broadcast metadata, simulation bridges) emits the five old variants: a path
//! that misses the gate loses the offer, so the pair stays on UDP, and never
//! sends a peer an index it cannot decode.

use std::cell::Cell;
use std::fmt;
use std::net::SocketAddr;
use std::thread::LocalKey;

use serde::{Deserialize, Serialize};

use super::native::{NativeDecision, NativeOffer};
use super::{ConnectMsg, ConnectRequest, ConnectResponse};
use crate::dev_tool::Location;
use crate::message::Transaction;

/// The encoding of [`ConnectMsg`]. Variant order is wire format: never
/// reorder, only append.
#[derive(Serialize, Deserialize)]
pub(crate) enum ConnectMsgWire {
    Request {
        id: Transaction,
        payload: ConnectRequest,
    },
    Response {
        id: Transaction,
        payload: ConnectResponse,
    },
    ObservedAddress {
        id: Transaction,
        address: SocketAddr,
    },
    Rejected {
        id: Transaction,
        desired_location: Location,
    },
    ConnectFailed {
        id: Transaction,
        failed_acceptor_addr: SocketAddr,
    },
    /// Index 5: a request with the joiner's offer.
    RequestNative {
        id: Transaction,
        payload: ConnectRequest,
        offer: NativeOffer,
    },
    /// Index 6: a response with the acceptor's decision.
    ResponseNative {
        id: Transaction,
        payload: ConnectResponse,
        decision: NativeDecision,
    },
}

/// The number of variants a release without the native fields knows.
const LEGACY_VARIANTS: u32 = 5;

thread_local! {
    /// Set only by [`encode_for_peer`], around one serialize: the receiving
    /// peer decodes the appended variants.
    static EMIT_NATIVE: Cell<bool> = const { Cell::new(false) };
    /// Set only in a simulation's pre-floor decoder mode, around one decode:
    /// the appended variants fail to decode as they do on an older release.
    static REJECT_NATIVE: Cell<bool> = const { Cell::new(false) };
}

/// Sets a flag for its lifetime and restores the previous value on drop,
/// unwinding included, so a panic inside a serialize cannot leave the flag set
/// for the next message encoded on this thread.
struct FlagGuard {
    flag: &'static LocalKey<Cell<bool>>,
    previous: bool,
}

impl FlagGuard {
    fn set(flag: &'static LocalKey<Cell<bool>>, value: bool) -> Self {
        let previous = flag.with(|f| f.replace(value));
        Self { flag, previous }
    }
}

impl Drop for FlagGuard {
    fn drop(&mut self) {
        let previous = self.previous;
        self.flag.with(|f| f.set(previous));
    }
}

impl From<ConnectMsg> for ConnectMsgWire {
    fn from(msg: ConnectMsg) -> Self {
        let native = EMIT_NATIVE.with(Cell::get);
        match msg {
            ConnectMsg::Request { id, payload } => match payload.native_offer {
                Some(offer) if native => Self::RequestNative { id, payload, offer },
                _ => Self::Request { id, payload },
            },
            ConnectMsg::Response { id, payload } => match payload.native_decision {
                Some(decision) if native => Self::ResponseNative {
                    id,
                    payload,
                    decision,
                },
                _ => Self::Response { id, payload },
            },
            ConnectMsg::ObservedAddress { id, address } => Self::ObservedAddress { id, address },
            ConnectMsg::Rejected {
                id,
                desired_location,
            } => Self::Rejected {
                id,
                desired_location,
            },
            ConnectMsg::ConnectFailed {
                id,
                failed_acceptor_addr,
            } => Self::ConnectFailed {
                id,
                failed_acceptor_addr,
            },
        }
    }
}

/// An appended variant refused in pre-floor decoder mode. Its message is the
/// one an older release's decoder produces for the same bytes.
#[derive(Debug)]
pub(crate) struct NativeVariantRejected(u32);

impl fmt::Display for NativeVariantRejected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid value: integer `{}`, expected variant index 0 <= i < {LEGACY_VARIANTS}",
            self.0
        )
    }
}

impl TryFrom<ConnectMsgWire> for ConnectMsg {
    type Error = NativeVariantRejected;

    fn try_from(wire: ConnectMsgWire) -> Result<Self, Self::Error> {
        Ok(match wire {
            ConnectMsgWire::Request { id, payload } => Self::Request { id, payload },
            ConnectMsgWire::Response { id, payload } => Self::Response { id, payload },
            ConnectMsgWire::ObservedAddress { id, address } => {
                Self::ObservedAddress { id, address }
            }
            ConnectMsgWire::Rejected {
                id,
                desired_location,
            } => Self::Rejected {
                id,
                desired_location,
            },
            ConnectMsgWire::ConnectFailed {
                id,
                failed_acceptor_addr,
            } => Self::ConnectFailed {
                id,
                failed_acceptor_addr,
            },
            ConnectMsgWire::RequestNative {
                id,
                mut payload,
                offer,
            } => {
                if REJECT_NATIVE.with(Cell::get) {
                    return Err(NativeVariantRejected(LEGACY_VARIANTS));
                }
                payload.native_offer = Some(offer);
                Self::Request { id, payload }
            }
            ConnectMsgWire::ResponseNative {
                id,
                mut payload,
                decision,
            } => {
                if REJECT_NATIVE.with(Cell::get) {
                    return Err(NativeVariantRejected(LEGACY_VARIANTS + 1));
                }
                payload.native_decision = Some(decision);
                Self::Response { id, payload }
            }
        })
    }
}

/// Whether a peer that negotiated `remote` decodes the appended variants:
/// its version is known and at least `floor`. Fails closed on an unknown
/// version.
pub(crate) fn native_wire_allowed(remote: Option<(u8, u8, u16)>, floor: (u8, u8, u16)) -> bool {
    remote.is_some_and(|v| v >= floor)
}

/// Serialize a message bound for the peer that negotiated `remote_version`.
///
/// The one encode that may emit the appended `ConnectMsg` variants, and only
/// when [`native_wire_allowed`]. `floor` is
/// [`crate::node::QUIC_NATIVE_MIN_VERSION`] in production; a test passes a
/// different one to put the variants on the wire (or keep them off) regardless
/// of the version the test binary reports.
pub(crate) fn encode_for_peer<T: Serialize>(
    msg: &T,
    remote_version: Option<(u8, u8, u16)>,
    floor: (u8, u8, u16),
) -> bincode::Result<Vec<u8>> {
    let _guard = FlagGuard::set(&EMIT_NATIVE, native_wire_allowed(remote_version, floor));
    bincode::serialize(msg)
}

/// Run `decode` as a release below the floor would: an appended variant fails
/// to decode, exactly as an unknown variant index does there. Used only by a
/// simulation node in pre-floor decoder mode
/// (`NodeConfig::native_wire_pre_floor`).
pub(crate) fn decode_as_pre_floor<R>(decode: impl FnOnce() -> R) -> R {
    let _guard = FlagGuard::set(&REJECT_NATIVE, true);
    decode()
}

/// The `ConnectMsg` variant index of a serialized `NetMessage`, if it is a
/// connect message: `NetMessage::V1` (index 0), `NetMessageV1::Connect`
/// (index 0), then the variant, each a little-endian `u32` in bincode's
/// default encoding.
#[cfg_attr(not(any(test, feature = "testing")), allow(dead_code))]
pub(crate) fn connect_wire_index(bytes: &[u8]) -> Option<u32> {
    let word = |at: usize| -> Option<u32> {
        let slice = bytes.get(at..at + 4)?;
        Some(u32::from_le_bytes(slice.try_into().ok()?))
    };
    (word(0)? == 0 && word(4)? == 0).then_some(())?;
    word(8)
}

/// Whether `msg` is a connect request or response carrying a native offer or
/// decision, i.e. one the V2 encoding would carry and V1 drops.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn carries_native_fields(msg: &crate::message::NetMessage) -> bool {
    use crate::message::{NetMessage, NetMessageV1};
    match msg {
        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { payload, .. })) => {
            payload.native_offer.is_some()
        }
        NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { payload, .. })) => {
            payload.native_decision.is_some()
        }
        _ => false,
    }
}

/// Per-network record of the QUIC-native wire fields in a simulation, so a
/// test can assert that the appended variants actually went out and what the
/// connect op did with them (`SimNetwork::native_wire_trace`).
#[cfg(any(test, feature = "testing"))]
pub mod sim_trace {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::LazyLock;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Counts for one simulated network. Cloning shares the counts.
    #[derive(Clone, Debug, Default)]
    pub struct NativeWireTrace(Arc<Counts>);

    #[derive(Debug, Default)]
    struct Counts {
        sent: [AtomicU64; 7],
        native_fields_dropped: AtomicU64,
        undecodable_closes: AtomicU64,
        accepts_with_offer: AtomicU64,
        accepts_without_offer: AtomicU64,
        retry_accepts_with_offer: AtomicU64,
        joiner_decisions: AtomicU64,
        joiner_responses_without_decision: AtomicU64,
        native_established: AtomicU64,
        native_failed: AtomicU64,
        decisions_refused: AtomicU64,
        /// Decisions on an offered request, as (acceptor, `seq` when it
        /// decided, native, in the slice).
        decisions: parking_lot::Mutex<Vec<(SocketAddr, u64, bool, bool)>>,
        decision_causes: parking_lot::Mutex<std::collections::BTreeMap<&'static str, u64>>,
        /// `setup_refused` decisions by refusal kind.
        setup_refusals: parking_lot::Mutex<std::collections::BTreeMap<&'static str, u64>>,
        /// Joiners declined as acceptor for an unadmitted native setup, by
        /// refusal kind (#6615).
        setup_declines: parking_lot::Mutex<std::collections::BTreeMap<&'static str, u64>>,
        /// Each decline whose joiner address the request carried, as
        /// (declining node, joiner, outcome, `seq`), in the order made
        /// (#6615).
        declined: parking_lot::Mutex<Vec<(SocketAddr, SocketAddr, &'static str, u64)>>,
        /// Each `Native` decision whose joiner address the request carried,
        /// as (acceptor, joiner, `seq`), in the order made.
        native_decisions_directed: parking_lot::Mutex<Vec<(SocketAddr, SocketAddr, u64)>>,
        /// Pairs `(lower, higher address)` of an acceptor and a joiner whose
        /// request the acceptor decided `Native`.
        native_decided_pairs:
            parking_lot::Mutex<std::collections::BTreeSet<(SocketAddr, SocketAddr)>>,
        /// Rescues (a UDP dial that connected after a native path failure) as
        /// (node, `seq`), on the same order as `decisions`.
        rescues: parking_lot::Mutex<Vec<(SocketAddr, u64)>>,
        /// Native failures, as (transaction, node, peer), whose node has not
        /// yet asked for a UDP dial to that peer in that transaction.
        fallbacks_pending: parking_lot::Mutex<
            std::collections::HashSet<(
                crate::message::Transaction,
                Option<SocketAddr>,
                SocketAddr,
            )>,
        >,
        fallbacks_dialled: AtomicU64,
        native_superseded: AtomicU64,
        /// Pairs `(lower, higher address)` where a node's native setup failed.
        native_failed_pairs:
            parking_lot::Mutex<std::collections::BTreeSet<(SocketAddr, SocketAddr)>>,
        /// UDP dials that followed a failed native setup and ended, as
        /// (node, peer, connected).
        fallbacks_ended: parking_lot::Mutex<Vec<(Option<SocketAddr>, SocketAddr, bool)>>,
        /// Of those, the ones that connected after a native failure on the
        /// path (what the rescue counter counts), for either side.
        fallbacks_rescued: AtomicU64,
        /// Nodes standing in for a release below the floor
        /// ([`mark_pre_floor`]).
        pre_floor: parking_lot::Mutex<std::collections::HashSet<SocketAddr>>,
        /// The transport each node holds for each peer, as (node, peer) ->
        /// native, kept up to date as entries are added, swapped and
        /// removed.
        transports: parking_lot::Mutex<std::collections::BTreeMap<(SocketAddr, SocketAddr), bool>>,
        /// Set when the run ends ([`freeze_transports`]): `transports` no
        /// longer changes, so the teardown's closes do not reach it.
        transports_frozen: std::sync::atomic::AtomicBool,
        /// How each end's native setup in a CONNECT ended, by (transaction,
        /// lower address, higher address): (node, established) per end.
        native_setup_ends: parking_lot::Mutex<SetupEnds>,
        /// Orders transport changes and native setup ends within a network.
        seq: AtomicU64,
        /// When (by `seq`) each (node, peer) entry in `transports` was set.
        transport_seqs:
            parking_lot::Mutex<std::collections::BTreeMap<(SocketAddr, SocketAddr), u64>>,
        /// (node, peer) entries where a UDP connection replaced a live native
        /// one, which the survivor rule never does
        /// ([`NativeWireEvent::NativeReplacedByUdp`]).
        native_replaced_by_udp: parking_lot::Mutex<Vec<(SocketAddr, SocketAddr)>>,
        /// (node, peer) entries where a native connection replaced a UDP one
        /// in place, so the native connection came first at that end
        /// ([`NativeWireEvent::UdpReplacedByNative`]).
        udp_replaced_by_native: parking_lot::Mutex<Vec<(SocketAddr, SocketAddr)>>,
        survivor_swapped: AtomicU64,
        survivor_udp_dropped: AtomicU64,
        survivor_inbound_dropped: AtomicU64,
        /// Each survivor-rule decision, as (node, peer, swapped, inbound).
        survivors: parking_lot::Mutex<Vec<(SocketAddr, SocketAddr, bool, bool)>>,
        /// (node, peer) of each native connection held, and of each held one
        /// that expired.
        held: parking_lot::Mutex<Vec<(SocketAddr, SocketAddr)>>,
        held_expired: parking_lot::Mutex<Vec<(SocketAddr, SocketAddr)>>,
        /// Native connections kept beside a UDP entry until they carry a
        /// frame ([`NativeWireEvent::NativeHeld`]), and the ones dropped
        /// without one ([`NativeWireEvent::NativeHoldExpired`]).
        native_held: AtomicU64,
        native_hold_expired: AtomicU64,
        gateway_join_native_established: AtomicU64,
        gateway_join_native_failed: AtomicU64,
        gateway_join_fallback_connected: AtomicU64,
        gateway_join_fallback_failed: AtomicU64,
        gateway_join_skipped_cooldown: AtomicU64,
        gateway_link_dead_before_frame: AtomicU64,
        native_joiners_promoted: AtomicU64,
        /// (node, peer) pairs where the node gave a native connection's
        /// transport the key the ring holds the peer under
        /// ([`NativeWireEvent::NativeKeySent`]).
        native_keys_sent: parking_lot::Mutex<std::collections::BTreeSet<(SocketAddr, SocketAddr)>>,
        /// (node, peer) pairs in each node's ring when the run ended
        /// ([`NativeWireEvent::Ring`], frozen with `transports`).
        rings: parking_lot::Mutex<std::collections::BTreeSet<(SocketAddr, SocketAddr)>>,
    }

    /// How each end's native setup in a CONNECT ended: by (transaction, lower
    /// address, higher address), (node, established, `seq`) per end.
    type SetupEnds = std::collections::BTreeMap<
        (crate::message::Transaction, SocketAddr, SocketAddr),
        Vec<(SocketAddr, bool, u64)>,
    >;

    /// What the connect op saw, for [`record_at`].
    #[derive(Clone, Copy, Debug)]
    pub(crate) enum NativeWireEvent {
        /// A `ConnectMsg` of this wire index was handed to the transport.
        Sent(u32),
        /// A node not in pre-floor mode sent a request or response carrying a
        /// native field in today's encoding (index 0 or 1) to a peer whose
        /// version it knows, so the field was dropped because that peer is
        /// below the floor.
        NativeFieldsDropped,
        /// A connection was closed on a message that did not decode.
        UndecodableClose,
        /// An acceptor answered a request; `retry` for a re-routed one.
        ///
        /// `joiner` is the joiner's address. An answer without an offer to a
        /// joiner marked pre-floor ([`mark_pre_floor`]) is not counted: such a
        /// joiner sends no offer by design.
        Accepted {
            with_offer: bool,
            retry: bool,
            joiner: Option<SocketAddr>,
        },
        /// A joiner received a response.
        JoinerResponse { with_decision: bool },
        /// A node's QUIC-native dial ended, as joiner or acceptor.
        NativeDial { established: bool },
        /// The node `own`, as acceptor, decided an offered request: `Native`
        /// or not, and `in_slice`: the pair's bucket was below the offered
        /// percent and the acceptor held no transport to the joiner, so a
        /// ready acceptor at a release percent at or above the
        /// offer would decide `Native`. Recorded where it decides, not when
        /// the answer goes out.
        Decided {
            own: SocketAddr,
            native: bool,
            in_slice: bool,
            /// Why the decision was what it was (`native`, or the cause of a
            /// UDP decision: `held`, `not_ready`, `setup_refused`,
            /// `offered_zero`, `outside_slice`), as `native::ArmCause` labels them.
            cause: &'static str,
            /// For a `setup_refused` decision, the refusal's kind
            /// (`native::SetupAdmissionRefusal::label`).
            refusal: Option<&'static str>,
            /// The joiner's address, when the acceptor knows it.
            joiner: Option<SocketAddr>,
        },
        /// The node `own` failed a native setup with `peer` in `tx`; the
        /// connect op must dial UDP to that peer next.
        NativeFailedFor {
            tx: crate::message::Transaction,
            own: Option<SocketAddr>,
            peer: SocketAddr,
        },
        /// A native setup failed after its pair had connected another way, so
        /// it needs no fallback. Also counted as a failed native dial.
        NativeSuperseded,
        /// A joiner refused an acceptor's `Native` decision it could not use
        /// (`JoinerDecisionFailure::NativeUnsupported`).
        DecisionRefused,
        /// The node `own` was asked for a UDP dial to `peer` in `tx`.
        UdpDialFor {
            tx: crate::message::Transaction,
            own: Option<SocketAddr>,
            peer: SocketAddr,
        },
        /// The node `own`'s UDP dial to `peer` after a failed native setup
        /// ended, connected or not.
        UdpFallbackEnded {
            own: Option<SocketAddr>,
            peer: SocketAddr,
            connected: bool,
            /// The native failure was on the path (`native_path_failed`).
            path_failed: bool,
        },
        /// The node `own` now holds a native (`Some(true)`), UDP
        /// (`Some(false)`) or no (`None`) connection to the peer at the
        /// recorded address.
        Transport {
            own: SocketAddr,
            native: Option<bool>,
        },
        /// The node `own` replaced its live native entry for the peer at the
        /// recorded address with a UDP connection.
        NativeReplacedByUdp { own: SocketAddr },
        /// The node `own` replaced its UDP entry for the peer at the recorded
        /// address with a native connection in place, rather than holding the
        /// native connection beside it: at that end the native connection is
        /// the first one, and it carries the node's ordinary traffic.
        UdpReplacedByNative { own: SocketAddr },
        /// The node `own`'s survivor rule kept a native connection over a
        /// UDP one: swapped it in for a UDP entry, or dropped the UDP
        /// connection, which arrived `inbound` or was this node's dial.
        Survivor {
            own: SocketAddr,
            swapped: bool,
            inbound: bool,
        },
        /// The node `own`'s native setup with the peer at the recorded
        /// address in `tx` ended, with a connection or not.
        NativeSetupEnded {
            tx: crate::message::Transaction,
            own: SocketAddr,
            established: bool,
        },
        /// The node `own` keeps a native connection beside the UDP entry for
        /// the peer at the recorded address, waiting for a frame from the
        /// peer.
        NativeHeld { own: SocketAddr },
        /// The node `own` dropped a held native connection that had carried
        /// no frame (window passed, or its UDP entry went), and the UDP entry
        /// stayed.
        NativeHoldExpired { own: SocketAddr },
        /// A joiner's native join to the gateway at the recorded address
        /// ended, with a connection or not (phase B).
        GatewayNativeJoin { established: bool },
        /// The UDP join that followed a failed native gateway join ended,
        /// connected or not.
        GatewayJoinFallback { connected: bool },
        /// A join to the marked gateway at the recorded address went
        /// straight to UDP, because a recent native failure with it is
        /// cooling down.
        GatewayJoinSkippedCooldown,
        /// A native link to the marked gateway at the recorded address was
        /// removed before it carried a frame from the gateway, which counts
        /// as a failed native join.
        GatewayLinkDeadBeforeFrame,
        /// A gateway's native joiner at the recorded address was promoted
        /// under its proven key: its joiner charge became a path's.
        NativeJoinerPromoted,
        /// The node `own` gave the native connection to the recorded
        /// address the key the ring holds that peer under.
        NativeKeySent { own: SocketAddr },
        /// The node `own` added the peer at the recorded address to its ring
        /// (`member`), or removed it.
        Ring { own: SocketAddr, member: bool },
        /// The node `own` declined a joiner as acceptor because it could not
        /// admit the native setup, so the CONNECT went on to another acceptor
        /// or was rejected (#6615). `refusal` is the refusal's kind
        /// (`native::SetupAdmissionRefusal::label`); `joiner` is the joiner's
        /// address, when the request carries it; `outcome` is what the
        /// CONNECT did next at this node: `forwarded` (a near-terminus relay,
        /// whose forward was already chosen), `uphill` or `rejected`.
        SetupDeclined {
            own: SocketAddr,
            refusal: &'static str,
            joiner: Option<SocketAddr>,
            outcome: &'static str,
        },
    }

    static TRACES: LazyLock<dashmap::DashMap<String, NativeWireTrace>> =
        LazyLock::new(crate::util::compact_dashmap);

    /// The trace of `network`, created at the first call.
    pub(crate) fn trace(network: &str) -> NativeWireTrace {
        TRACES.entry(network.to_string()).or_default().clone()
    }

    /// Records `event` in the trace of the network `addr` belongs to, if a
    /// test asked for one.
    pub(crate) fn record_at(addr: SocketAddr, event: NativeWireEvent) {
        let Some(network) = crate::transport::in_memory_socket::network_of(&addr) else {
            return;
        };
        let Some(trace) = TRACES.get(&network).map(|t| t.clone()) else {
            return;
        };
        let c = &trace.0;
        let counter = match event {
            NativeWireEvent::NativeFailedFor { tx, own, peer } => {
                if let Some(own) = own {
                    c.native_failed_pairs
                        .lock()
                        .insert((own.min(peer), own.max(peer)));
                }
                c.fallbacks_pending.lock().insert((tx, own, peer));
                return;
            }
            NativeWireEvent::UdpFallbackEnded {
                own,
                peer,
                connected,
                path_failed,
            } => {
                if connected && path_failed {
                    c.fallbacks_rescued.fetch_add(1, Ordering::Relaxed);
                    if let Some(own) = own {
                        let seq = c.seq.fetch_add(1, Ordering::Relaxed);
                        c.rescues.lock().push((own, seq));
                    }
                }
                c.fallbacks_ended.lock().push((own, peer, connected));
                return;
            }
            NativeWireEvent::Transport { own, native } => {
                if c.transports_frozen.load(Ordering::Relaxed) {
                    return;
                }
                let seq = c.seq.fetch_add(1, Ordering::Relaxed);
                let mut transports = c.transports.lock();
                match native {
                    Some(native) => {
                        transports.insert((own, addr), native);
                        c.transport_seqs.lock().insert((own, addr), seq);
                    }
                    None => {
                        transports.remove(&(own, addr));
                        c.transport_seqs.lock().remove(&(own, addr));
                    }
                }
                return;
            }
            NativeWireEvent::Decided {
                own,
                native,
                in_slice,
                cause,
                refusal,
                joiner,
            } => {
                *c.decision_causes.lock().entry(cause).or_insert(0) += 1;
                let seq = c.seq.fetch_add(1, Ordering::Relaxed);
                if let (true, Some(joiner)) = (native, joiner) {
                    c.native_decided_pairs
                        .lock()
                        .insert((own.min(joiner), own.max(joiner)));
                    c.native_decisions_directed.lock().push((own, joiner, seq));
                }
                if let Some(kind) = refusal {
                    *c.setup_refusals.lock().entry(kind).or_insert(0) += 1;
                }
                c.decisions.lock().push((own, seq, native, in_slice));
                return;
            }
            NativeWireEvent::NativeReplacedByUdp { own } => {
                if !c.transports_frozen.load(Ordering::Relaxed) {
                    c.native_replaced_by_udp.lock().push((own, addr));
                }
                return;
            }
            NativeWireEvent::UdpReplacedByNative { own } => {
                if !c.transports_frozen.load(Ordering::Relaxed) {
                    c.udp_replaced_by_native.lock().push((own, addr));
                }
                return;
            }
            NativeWireEvent::NativeSetupEnded {
                tx,
                own,
                established,
            } => {
                let seq = c.seq.fetch_add(1, Ordering::Relaxed);
                c.native_setup_ends
                    .lock()
                    .entry((tx, own.min(addr), own.max(addr)))
                    .or_default()
                    .push((own, established, seq));
                return;
            }
            NativeWireEvent::NativeHeld { own } => {
                c.held.lock().push((own, addr));
                &c.native_held
            }
            NativeWireEvent::NativeHoldExpired { own } => {
                c.held_expired.lock().push((own, addr));
                &c.native_hold_expired
            }
            NativeWireEvent::GatewayNativeJoin { established: true } => {
                &c.gateway_join_native_established
            }
            NativeWireEvent::GatewayNativeJoin { established: false } => {
                &c.gateway_join_native_failed
            }
            NativeWireEvent::GatewayJoinFallback { connected: true } => {
                &c.gateway_join_fallback_connected
            }
            NativeWireEvent::GatewayJoinFallback { connected: false } => {
                &c.gateway_join_fallback_failed
            }
            NativeWireEvent::GatewayJoinSkippedCooldown => &c.gateway_join_skipped_cooldown,
            NativeWireEvent::GatewayLinkDeadBeforeFrame => &c.gateway_link_dead_before_frame,
            NativeWireEvent::NativeJoinerPromoted => &c.native_joiners_promoted,
            NativeWireEvent::NativeKeySent { own } => {
                c.native_keys_sent.lock().insert((own, addr));
                return;
            }
            NativeWireEvent::Ring { own, member } => {
                if !c.transports_frozen.load(Ordering::Relaxed) {
                    let mut rings = c.rings.lock();
                    if member {
                        rings.insert((own, addr));
                    } else {
                        rings.remove(&(own, addr));
                    }
                }
                return;
            }
            NativeWireEvent::Survivor {
                own,
                swapped,
                inbound,
            } => {
                c.survivors.lock().push((own, addr, swapped, inbound));
                if swapped {
                    &c.survivor_swapped
                } else {
                    if inbound {
                        c.survivor_inbound_dropped.fetch_add(1, Ordering::Relaxed);
                    }
                    &c.survivor_udp_dropped
                }
            }
            NativeWireEvent::UdpDialFor { tx, own, peer } => {
                if c.fallbacks_pending.lock().remove(&(tx, own, peer)) {
                    c.fallbacks_dialled.fetch_add(1, Ordering::Relaxed);
                }
                return;
            }
            NativeWireEvent::Sent(index) => match c.sent.get(index as usize) {
                Some(counter) => counter,
                None => return,
            },
            NativeWireEvent::NativeFieldsDropped => &c.native_fields_dropped,
            NativeWireEvent::UndecodableClose => &c.undecodable_closes,
            NativeWireEvent::Accepted {
                with_offer: true,
                retry,
                ..
            } => {
                if retry {
                    c.retry_accepts_with_offer.fetch_add(1, Ordering::Relaxed);
                }
                &c.accepts_with_offer
            }
            NativeWireEvent::Accepted {
                with_offer: false,
                joiner,
                ..
            } => {
                if joiner.is_some_and(|joiner| c.pre_floor.lock().contains(&joiner)) {
                    return;
                }
                &c.accepts_without_offer
            }
            NativeWireEvent::JoinerResponse {
                with_decision: true,
            } => &c.joiner_decisions,
            NativeWireEvent::JoinerResponse {
                with_decision: false,
            } => &c.joiner_responses_without_decision,
            NativeWireEvent::NativeDial { established: true } => &c.native_established,
            NativeWireEvent::NativeDial { established: false } => &c.native_failed,
            NativeWireEvent::DecisionRefused => &c.decisions_refused,
            NativeWireEvent::NativeSuperseded => {
                c.native_failed.fetch_add(1, Ordering::Relaxed);
                &c.native_superseded
            }
            NativeWireEvent::SetupDeclined {
                own,
                refusal,
                joiner,
                outcome,
            } => {
                *c.setup_declines.lock().entry(refusal).or_insert(0) += 1;
                if let Some(joiner) = joiner {
                    let seq = c.seq.fetch_add(1, Ordering::Relaxed);
                    c.declined.lock().push((own, joiner, outcome, seq));
                }
                return;
            }
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Marks the node at `addr` in `network` as standing in for a release
    /// below the floor, so answers to its offerless requests are not counted
    /// as offers dropped on the way.
    pub(crate) fn mark_pre_floor(network: &str, addr: SocketAddr) {
        trace(network).0.pre_floor.lock().insert(addr);
    }

    /// Stops recording which transport each node holds in `network`'s trace,
    /// if it has one: the run is over and its teardown follows.
    pub(crate) fn freeze_transports(network: &str) {
        if let Some(trace) = TRACES.get(network) {
            trace.0.transports_frozen.store(true, Ordering::Relaxed);
        }
    }

    /// Networks whose nodes start a UDP dial beside every native dial
    /// ([`force_udp_beside_native`]): `true` as joiner only, `false` as
    /// joiner and acceptor.
    static UDP_BESIDE_FORCED: LazyLock<dashmap::DashMap<String, bool>> =
        LazyLock::new(crate::util::compact_dashmap);

    /// Networks whose native connections send no first-frame probe
    /// ([`suppress_native_probe`]).
    static NATIVE_PROBE_SUPPRESSED: LazyLock<crate::util::CompactDashSet<String>> =
        LazyLock::new(crate::util::CompactDashSet::new);

    /// Makes the nodes of `network` send no first-frame probe on their native
    /// connections, so a native connection kept beside a UDP entry carries
    /// nothing and has to expire (option (b)'s timeout path). Test-only.
    pub(crate) fn suppress_native_probe(network: &str) {
        NATIVE_PROBE_SUPPRESSED.insert(network.to_string());
    }

    /// Whether the network the peer at `addr` belongs to suppresses the
    /// first-frame probe.
    pub(crate) fn native_probe_suppressed(addr: SocketAddr) -> bool {
        crate::transport::in_memory_socket::network_of(&addr)
            .is_some_and(|network| NATIVE_PROBE_SUPPRESSED.contains(&network))
    }

    /// Makes every node of `network` start a UDP dial to the peer at once
    /// beside each native dial, as joiner, and also as acceptor unless
    /// `joiner_only`, so a pair is handed both connections and the survivor
    /// rule has to choose. As joiner only, the acceptor sees the joiner's UDP
    /// dial arrive inbound. Test-only.
    pub(crate) fn force_udp_beside_native(network: &str, joiner_only: bool) {
        UDP_BESIDE_FORCED.insert(network.to_string(), joiner_only);
    }

    /// Whether the network the peer at `addr` belongs to forces a UDP dial
    /// beside each native dial made `as_acceptor` or as joiner.
    pub(crate) fn udp_beside_forced(addr: SocketAddr, as_acceptor: bool) -> bool {
        crate::transport::in_memory_socket::network_of(&addr).is_some_and(|network| {
            UDP_BESIDE_FORCED
                .get(&network)
                .is_some_and(|joiner_only| !(as_acceptor && *joiner_only))
        })
    }

    /// Removes the trace of `network` (on `SimNetwork` drop).
    pub(crate) fn remove(network: &str) {
        UDP_BESIDE_FORCED.remove(network);
        NATIVE_PROBE_SUPPRESSED.remove(network);
        TRACES.remove(network);
    }

    impl NativeWireTrace {
        fn get(counter: &AtomicU64) -> u64 {
            counter.load(Ordering::Relaxed)
        }
        /// `ConnectMsg`s handed to the transport with wire `index` (0-6).
        pub fn sent(&self, index: usize) -> u64 {
            self.0.sent.get(index).map_or(0, Self::get)
        }
        /// Requests sent as `RequestNative` (index 5).
        pub fn requests_native(&self) -> u64 {
            self.sent(5)
        }
        /// Responses sent as `ResponseNative` (index 6).
        pub fn responses_native(&self) -> u64 {
            self.sent(6)
        }
        /// Requests and responses an at-floor node sent with their native
        /// field dropped, to a peer it knew to be below the floor.
        pub fn native_fields_dropped(&self) -> u64 {
            Self::get(&self.0.native_fields_dropped)
        }
        /// Connections closed on an undecodable message.
        pub fn undecodable_closes(&self) -> u64 {
            Self::get(&self.0.undecodable_closes)
        }
        /// Accepts of a request that carried an offer.
        pub fn accepts_with_offer(&self) -> u64 {
            Self::get(&self.0.accepts_with_offer)
        }
        /// Accepts of a request that carried no offer.
        pub fn accepts_without_offer(&self) -> u64 {
            Self::get(&self.0.accepts_without_offer)
        }
        /// Accepts after a `Rejected` or `ConnectFailed` re-route, of a request
        /// that carried an offer.
        pub fn retry_accepts_with_offer(&self) -> u64 {
            Self::get(&self.0.retry_accepts_with_offer)
        }
        /// Responses a joiner received with a decision.
        pub fn joiner_decisions(&self) -> u64 {
            Self::get(&self.0.joiner_decisions)
        }
        /// Responses a joiner received without one.
        pub fn joiner_responses_without_decision(&self) -> u64 {
            Self::get(&self.0.joiner_responses_without_decision)
        }
        /// QUIC-native dials that gave a connection (each side of a pair
        /// counts its own).
        pub fn native_established(&self) -> u64 {
            Self::get(&self.0.native_established)
        }
        /// QUIC-native dials that failed, each followed by a UDP dial.
        pub fn native_failed(&self) -> u64 {
            Self::get(&self.0.native_failed)
        }
        /// `Native` decisions joiners refused as unsupported.
        pub fn decisions_refused(&self) -> u64 {
            Self::get(&self.0.decisions_refused)
        }
        /// Acceptors' decisions on offered requests, as (acceptor, order,
        /// native, in the slice), in the order made.
        pub fn decisions(&self) -> Vec<(SocketAddr, u64, bool, bool)> {
            self.0.decisions.lock().clone()
        }
        /// The order numbers of the rescues the node `own` made, oldest first,
        /// on the same order as [`Self::decisions`].
        pub fn rescues_of(&self, own: SocketAddr) -> Vec<u64> {
            self.0
                .rescues
                .lock()
                .iter()
                .filter(|(node, _)| *node == own)
                .map(|(_, seq)| *seq)
                .collect()
        }
        /// Acceptors' decisions counted by cause: `native`, or why a decision
        /// was UDP (see [`NativeWireEvent::Decided`]). The labels come from `native::acceptor_verdict`.
        pub fn decision_causes(&self) -> std::collections::BTreeMap<&'static str, u64> {
            self.0.decision_causes.lock().clone()
        }
        /// The `setup_refused` decisions counted by the acceptor's refusal
        /// kind (`full`, `source_full`, `no_address`).
        pub fn setup_refusal_kinds(&self) -> std::collections::BTreeMap<&'static str, u64> {
            self.0.setup_refusals.lock().clone()
        }
        /// Joiners an acceptor declined for a native setup it could not
        /// admit, sending the CONNECT on to another acceptor, counted by the
        /// refusal kind (`full`, `source_full`) (#6615).
        pub fn setup_decline_kinds(&self) -> std::collections::BTreeMap<&'static str, u64> {
            self.0.setup_declines.lock().clone()
        }
        /// Each decline that carried the joiner's address, as (declining
        /// node, joiner, outcome, order), on the same order as
        /// [`Self::native_decisions_directed`] (#6615).
        pub fn setup_declines(&self) -> Vec<(SocketAddr, SocketAddr, &'static str, u64)> {
            self.0.declined.lock().clone()
        }
        /// Each `Native` decision that carried the joiner's address, as
        /// (acceptor, joiner, order).
        pub fn native_decisions_directed(&self) -> Vec<(SocketAddr, SocketAddr, u64)> {
            self.0.native_decisions_directed.lock().clone()
        }
        /// Native failures followed by a UDP dial from the same node to the
        /// same peer in the same transaction.
        pub fn native_fallbacks_dialled(&self) -> u64 {
            Self::get(&self.0.fallbacks_dialled)
        }
        /// The pairs `(lower, higher address)` where a native setup failed.
        pub fn native_failed_pairs(&self) -> Vec<(SocketAddr, SocketAddr)> {
            self.0.native_failed_pairs.lock().iter().copied().collect()
        }
        /// UDP dials after a failed native setup that ended, as (node, peer,
        /// connected), in the order they ended.
        pub fn udp_fallbacks_ended(&self) -> Vec<(Option<SocketAddr>, SocketAddr, bool)> {
            self.0.fallbacks_ended.lock().clone()
        }
        /// UDP dials that connected after a native failure on the path, on
        /// either side: this run's own count of what the rescue counter
        /// counts (the process-wide counter is shared with other sims).
        pub fn udp_fallbacks_rescued(&self) -> u64 {
            Self::get(&self.0.fallbacks_rescued)
        }
        /// Native failures after the pair had connected another way.
        pub fn native_superseded(&self) -> u64 {
            Self::get(&self.0.native_superseded)
        }
        /// Native connections swapped in for a UDP entry by the survivor rule.
        pub fn survivor_swapped(&self) -> u64 {
            Self::get(&self.0.survivor_swapped)
        }
        /// UDP connections dropped by the survivor rule because a native
        /// connection held the peer.
        pub fn survivor_udp_dropped(&self) -> u64 {
            Self::get(&self.0.survivor_udp_dropped)
        }
        /// Native gateway joins that gave a connection.
        pub fn gateway_join_native_established(&self) -> u64 {
            Self::get(&self.0.gateway_join_native_established)
        }
        /// Native gateway joins that gave no connection (each is followed
        /// by the UDP join).
        pub fn gateway_join_native_failed(&self) -> u64 {
            Self::get(&self.0.gateway_join_native_failed)
        }
        /// UDP joins after a failed native gateway join that connected: each
        /// is a join the native attempt alone would have lost.
        pub fn gateway_join_fallback_connected(&self) -> u64 {
            Self::get(&self.0.gateway_join_fallback_connected)
        }
        /// UDP joins after a failed native gateway join that failed too.
        pub fn gateway_join_fallback_failed(&self) -> u64 {
            Self::get(&self.0.gateway_join_fallback_failed)
        }
        /// Joins to a marked gateway that went straight to UDP during the
        /// cooldown after a native failure with it.
        pub fn gateway_join_skipped_cooldown(&self) -> u64 {
            Self::get(&self.0.gateway_join_skipped_cooldown)
        }
        /// Native links to a marked gateway removed before carrying a frame
        /// from it.
        pub fn gateway_link_dead_before_frame(&self) -> u64 {
            Self::get(&self.0.gateway_link_dead_before_frame)
        }
        /// Gateway native joiners whose joiner charge was promoted to a
        /// path's.
        pub fn native_joiners_promoted(&self) -> u64 {
            Self::get(&self.0.native_joiners_promoted)
        }
        /// (node, peer) pairs in each node's ring when the run ended.
        pub fn rings(&self) -> std::collections::BTreeSet<(SocketAddr, SocketAddr)> {
            self.0.rings.lock().clone()
        }
        /// (node, peer) pairs where the node gave its native connection to
        /// the peer the key the ring holds the peer under.
        pub fn native_keys_sent(&self) -> std::collections::BTreeSet<(SocketAddr, SocketAddr)> {
            self.0.native_keys_sent.lock().clone()
        }
        /// Native connections kept beside a UDP entry to wait for a frame.
        pub fn native_held(&self) -> u64 {
            Self::get(&self.0.native_held)
        }
        /// Held native connections dropped without a frame from the peer.
        pub fn native_hold_expired(&self) -> u64 {
            Self::get(&self.0.native_hold_expired)
        }
        /// Of [`Self::survivor_udp_dropped`], the UDP connections that
        /// arrived inbound.
        pub fn survivor_inbound_dropped(&self) -> u64 {
            Self::get(&self.0.survivor_inbound_dropped)
        }
        /// Each survivor-rule decision, as (node, peer, swapped, inbound):
        /// the counters above, by pair.
        pub fn survivors(&self) -> Vec<(SocketAddr, SocketAddr, bool, bool)> {
            self.0.survivors.lock().clone()
        }
        /// (node, peer) of each native connection held beside a UDP entry
        /// ([`Self::native_held`], by pair).
        pub fn held(&self) -> Vec<(SocketAddr, SocketAddr)> {
            self.0.held.lock().clone()
        }
        /// (node, peer) of each held native connection that expired
        /// ([`Self::native_hold_expired`], by pair).
        pub fn held_expired(&self) -> Vec<(SocketAddr, SocketAddr)> {
            self.0.held_expired.lock().clone()
        }
        /// Native setups in one CONNECT whose two ends both ended, as (both
        /// ends, ends where exactly one side got a connection): the
        /// one-sided successes of 10.2 item 7.
        pub fn native_setup_pairs(&self) -> (usize, usize) {
            self.native_setup_pairs_where(|_, _| true)
        }
        /// [`Self::native_setup_pairs`], counting only the pairs (lower
        /// address, higher address) that `keep` accepts.
        pub fn native_setup_pairs_where(
            &self,
            keep: impl Fn(SocketAddr, SocketAddr) -> bool,
        ) -> (usize, usize) {
            let ends = self.0.native_setup_ends.lock();
            let mut both = 0;
            let mut one_sided = 0;
            for sides in ends
                .iter()
                .filter(|((_, lo, hi), _)| keep(*lo, *hi))
                .map(|(_, sides)| sides)
            {
                let distinct: std::collections::BTreeMap<SocketAddr, bool> = sides
                    .iter()
                    .map(|(own, established, _)| (*own, *established))
                    .collect();
                if distinct.len() == 2 {
                    both += 1;
                    if distinct.values().filter(|ok| **ok).count() == 1 {
                        one_sided += 1;
                    }
                }
            }
            (both, one_sided)
        }
        /// Native setups (one per CONNECT and pair, whichever ends recorded
        /// an end) between an acceptor and a joiner whose request that
        /// acceptor decided `Native`. A native gateway join is a setup too,
        /// but follows no decision, so it is not counted unless the same
        /// pair also had a native decision.
        ///
        /// Matched by address pair, not by transaction: a second setup in
        /// another CONNECT for a pair decided `Native` once counts too. The
        /// decision records the joiner's address as the request carries it
        /// and the setup records the peer's address as the node sees it, so
        /// the two match only when no NAT rewrites addresses on that path;
        /// behind a NAT this undercounts.
        pub fn native_setups_after_native_decision(&self) -> usize {
            let decided = self.0.native_decided_pairs.lock();
            self.0
                .native_setup_ends
                .lock()
                .keys()
                .filter(|(_, lo, hi)| decided.contains(&(*lo, *hi)))
                .count()
        }
        /// Native setups in one CONNECT whose two ends both got a
        /// connection, as (lower address, higher address, when the later end
        /// got it, by the trace's order).
        pub fn native_established_at_both_ends(&self) -> Vec<(SocketAddr, SocketAddr, u64)> {
            let ends = self.0.native_setup_ends.lock();
            let mut pairs: Vec<_> = ends
                .iter()
                .filter_map(|((_, lo, hi), sides)| {
                    let ok: std::collections::BTreeMap<SocketAddr, u64> = sides
                        .iter()
                        .filter(|(_, established, _)| *established)
                        .map(|(own, _, seq)| (*own, *seq))
                        .collect();
                    (ok.len() == 2).then(|| (*lo, *hi, ok.values().copied().max().unwrap_or(0)))
                })
                .collect();
            pairs.sort();
            pairs
        }
        /// When (by the trace's order) each (node, peer) entry of
        /// [`Self::transports`] was set.
        pub fn transport_seqs(&self) -> std::collections::BTreeMap<(SocketAddr, SocketAddr), u64> {
            self.0.transport_seqs.lock().clone()
        }
        /// (node, peer) entries where a UDP connection replaced a native one
        /// in place.
        pub fn native_replaced_by_udp(&self) -> Vec<(SocketAddr, SocketAddr)> {
            self.0.native_replaced_by_udp.lock().clone()
        }
        /// (node, peer) entries where a native connection replaced a UDP one
        /// in place: the native connection came first at that end.
        pub fn udp_replaced_by_native(&self) -> Vec<(SocketAddr, SocketAddr)> {
            self.0.udp_replaced_by_native.lock().clone()
        }
        /// The transport each node held for each peer when the run ended
        /// (before its teardown), as (node, peer) -> native.
        pub fn transports(&self) -> std::collections::BTreeMap<(SocketAddr, SocketAddr), bool> {
            self.0.transports.lock().clone()
        }
        /// Native failures with no UDP dial after them (yet), as
        /// `transaction node -> peer`.
        pub fn native_failures_without_fallback(&self) -> Vec<String> {
            let mut out: Vec<String> = self
                .0
                .fallbacks_pending
                .lock()
                .iter()
                .map(|(tx, own, peer)| format!("{tx} {own:?} -> {peer}"))
                .collect();
            out.sort();
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{NetMessage, NetMessageV1};
    use crate::operations::VisitedPeers;
    use crate::ring::PeerKeyLocation;
    use crate::transport::TransportKeypair;

    /// Today's `ConnectMsg` and payloads, frozen: the shapes and derives of
    /// origin/main before the native fields. The reference for the golden
    /// bytes and for what an older release decodes.
    mod frozen {
        use super::*;

        #[derive(Serialize, Deserialize, Debug)]
        pub(super) struct ConnectRequest {
            pub desired_location: Location,
            pub joiner: PeerKeyLocation,
            pub ttl: u8,
            pub visited: VisitedPeers,
            #[serde(default = "default_uphill")]
            pub uphill_budget: u8,
        }

        fn default_uphill() -> u8 {
            8
        }

        #[derive(Serialize, Deserialize, Debug)]
        pub(super) struct ConnectResponse {
            pub acceptor: PeerKeyLocation,
        }

        #[derive(Serialize, Deserialize, Debug)]
        pub(super) enum ConnectMsg {
            Request {
                id: Transaction,
                payload: ConnectRequest,
            },
            Response {
                id: Transaction,
                payload: ConnectResponse,
            },
            ObservedAddress {
                id: Transaction,
                address: SocketAddr,
            },
            Rejected {
                id: Transaction,
                desired_location: Location,
            },
            ConnectFailed {
                id: Transaction,
                failed_acceptor_addr: SocketAddr,
            },
        }
    }

    struct Fixture {
        id: Transaction,
        joiner: PeerKeyLocation,
        acceptor: PeerKeyLocation,
        visited: VisitedPeers,
        addr: SocketAddr,
        location: Location,
    }

    fn fixture() -> Fixture {
        let id = Transaction::new::<ConnectMsg>();
        let mut visited = VisitedPeers::new(&id);
        visited.mark_visited("10.0.0.1:1000".parse().unwrap());
        Fixture {
            id,
            joiner: PeerKeyLocation::new(
                TransportKeypair::new().public().clone(),
                "10.0.0.2:2000".parse().unwrap(),
            ),
            acceptor: PeerKeyLocation::with_unknown_addr(TransportKeypair::new().public().clone()),
            visited,
            addr: "192.0.2.7:3000".parse().unwrap(),
            location: Location::new(0.25),
        }
    }

    fn request(f: &Fixture, offer: Option<NativeOffer>) -> ConnectMsg {
        ConnectMsg::Request {
            id: f.id,
            payload: ConnectRequest {
                desired_location: f.location,
                joiner: f.joiner.clone(),
                ttl: 7,
                visited: f.visited.clone(),
                uphill_budget: 3,
                native_offer: offer,
            },
        }
    }

    fn response(f: &Fixture, decision: Option<NativeDecision>) -> ConnectMsg {
        ConnectMsg::Response {
            id: f.id,
            payload: ConnectResponse {
                acceptor: f.acceptor.clone(),
                native_decision: decision,
            },
        }
    }

    /// Each of today's variants, in the new type with every native field
    /// set, paired with the same message in the frozen type.
    fn pairs(f: &Fixture) -> Vec<(ConnectMsg, frozen::ConnectMsg)> {
        vec![
            (
                request(f, Some(NativeOffer::capable(40))),
                frozen::ConnectMsg::Request {
                    id: f.id,
                    payload: frozen::ConnectRequest {
                        desired_location: f.location,
                        joiner: f.joiner.clone(),
                        ttl: 7,
                        visited: f.visited.clone(),
                        uphill_budget: 3,
                    },
                },
            ),
            (
                response(f, Some(NativeDecision::Native)),
                frozen::ConnectMsg::Response {
                    id: f.id,
                    payload: frozen::ConnectResponse {
                        acceptor: f.acceptor.clone(),
                    },
                },
            ),
            (
                ConnectMsg::ObservedAddress {
                    id: f.id,
                    address: f.addr,
                },
                frozen::ConnectMsg::ObservedAddress {
                    id: f.id,
                    address: f.addr,
                },
            ),
            (
                ConnectMsg::Rejected {
                    id: f.id,
                    desired_location: f.location,
                },
                frozen::ConnectMsg::Rejected {
                    id: f.id,
                    desired_location: f.location,
                },
            ),
            (
                ConnectMsg::ConnectFailed {
                    id: f.id,
                    failed_acceptor_addr: f.addr,
                },
                frozen::ConnectMsg::ConnectFailed {
                    id: f.id,
                    failed_acceptor_addr: f.addr,
                },
            ),
        ]
    }

    fn net(msg: ConnectMsg) -> NetMessage {
        NetMessage::V1(NetMessageV1::Connect(msg))
    }

    fn index_of(msg: &ConnectMsg) -> u32 {
        connect_wire_index(&bincode::serialize(&net(msg.clone())).unwrap()).unwrap()
    }

    const BELOW: Option<(u8, u8, u16)> = Some((0, 2, 9));
    const FLOOR: (u8, u8, u16) = (0, 2, 10);

    /// Today's five variants encode byte for byte as before, with every
    /// native field set, through the default encode AND through
    /// `encode_for_peer` to a peer below the floor; and today's decoder reads
    /// them.
    #[test]
    fn today_variants_encode_byte_identically() {
        let f = fixture();
        for (index, (new, old)) in pairs(&f).into_iter().enumerate() {
            let expected = bincode::serialize(&old).unwrap();
            assert_eq!(
                bincode::serialize(&new).unwrap(),
                expected,
                "variant {index}"
            );
            assert_eq!(
                encode_for_peer(&new, BELOW, FLOOR).unwrap(),
                expected,
                "variant {index} below the floor"
            );
            assert_eq!(
                encode_for_peer(&new, None, FLOOR).unwrap(),
                expected,
                "variant {index} to an unknown version"
            );
            assert_eq!(&expected[..4], &(index as u32).to_le_bytes());
            let decoded: frozen::ConnectMsg = bincode::deserialize(&expected).unwrap();
            assert_eq!(
                bincode::serialize(&decoded).unwrap(),
                expected,
                "variant {index} decodes on a release without the fields"
            );
        }
        // A decision value this release does not know is dropped from V1 like
        // any other: the response encodes as today's.
        let unknown = response(&f, Some(NativeDecision::Unknown(9)));
        let today = bincode::serialize(&frozen::ConnectMsg::Response {
            id: f.id,
            payload: frozen::ConnectResponse {
                acceptor: f.acceptor.clone(),
            },
        })
        .unwrap();
        assert_eq!(bincode::serialize(&unknown).unwrap(), today);
        assert_eq!(encode_for_peer(&unknown, BELOW, FLOOR).unwrap(), today);
    }

    /// A V1 message decodes to the same internal value with the native fields
    /// `None`; bytes from an older release decode too.
    #[test]
    fn v1_round_trips_with_fields_none() {
        let f = fixture();
        for (new, old) in pairs(&f) {
            for bytes in [
                bincode::serialize(&new).unwrap(),
                bincode::serialize(&old).unwrap(),
            ] {
                let back: ConnectMsg = bincode::deserialize(&bytes).unwrap();
                match (&back, &new) {
                    (ConnectMsg::Request { payload: b, .. }, ConnectMsg::Request { .. }) => {
                        assert_eq!(b.native_offer, None);
                    }
                    (ConnectMsg::Response { payload: b, .. }, ConnectMsg::Response { .. }) => {
                        assert_eq!(b.native_decision, None);
                    }
                    _ => {}
                }
                assert_eq!(bincode::serialize(&back).unwrap(), bytes);
            }
        }
    }

    /// V2 needs both the flag and the field: no flag, or a `None` field,
    /// emits V1; both emit index 5 or 6, which decodes to the same internal
    /// value with the field set.
    #[test]
    fn v2_needs_the_flag_and_the_field() {
        let f = fixture();
        let offer = Some(NativeOffer::capable(40));
        let decision = Some(NativeDecision::Udp);
        let at = Some(FLOOR);

        assert_eq!(index_of(&request(&f, offer)), 0, "field set, no flag");
        assert_eq!(index_of(&response(&f, decision)), 1, "field set, no flag");
        for (msg, v1) in [(request(&f, None), 0), (response(&f, None), 1)] {
            let bytes = encode_for_peer(&net(msg), at, FLOOR).unwrap();
            assert_eq!(connect_wire_index(&bytes), Some(v1), "flag set, field None");
        }

        let bytes = encode_for_peer(&net(request(&f, offer)), at, FLOOR).unwrap();
        assert_eq!(connect_wire_index(&bytes), Some(5));
        let NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Request { payload, .. })) =
            bincode::deserialize(&bytes).unwrap()
        else {
            panic!("a request")
        };
        assert_eq!(payload.native_offer, offer);
        assert_eq!(payload.uphill_budget, 3);
        assert_eq!(payload.joiner, f.joiner);

        let bytes = encode_for_peer(&net(response(&f, decision)), at, FLOOR).unwrap();
        assert_eq!(connect_wire_index(&bytes), Some(6));
        let NetMessage::V1(NetMessageV1::Connect(ConnectMsg::Response { payload, .. })) =
            bincode::deserialize(&bytes).unwrap()
        else {
            panic!("a response")
        };
        assert_eq!(payload.native_decision, decision);
        assert_eq!(payload.acceptor, f.acceptor);
    }

    /// `encode_for_peer` emits V2 at and above the floor and V1 below it, and
    /// leaves the flag clear afterwards.
    #[test]
    fn encode_for_peer_gates_on_the_floor() {
        let f = fixture();
        let msg = net(request(&f, Some(NativeOffer::capable(0))));
        let index = |remote| connect_wire_index(&encode_for_peer(&msg, remote, FLOOR).unwrap());
        assert_eq!(index(None), Some(0));
        assert_eq!(index(Some((0, 2, 9))), Some(0));
        assert_eq!(index(Some((0, 1, u16::MAX))), Some(0));
        assert_eq!(index(Some(FLOOR)), Some(5));
        assert_eq!(index(Some((0, 2, 11))), Some(5));
        assert_eq!(index(Some((0, 3, 0))), Some(5));
        assert!(!EMIT_NATIVE.with(Cell::get));
        assert_eq!(
            bincode::serialize(&msg)
                .map(|b| connect_wire_index(&b))
                .unwrap(),
            Some(0)
        );
    }

    /// A value whose serialize panics, to unwind out of `encode_for_peer`.
    struct Panics;

    impl Serialize for Panics {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            assert!(
                EMIT_NATIVE.with(Cell::get),
                "the flag is set during the encode"
            );
            panic!("serialize failed");
        }
    }

    #[test]
    fn the_flag_is_cleared_when_serialize_panics() {
        let caught = std::panic::catch_unwind(|| encode_for_peer(&Panics, Some(FLOOR), FLOOR));
        assert!(caught.is_err());
        assert!(
            !EMIT_NATIVE.with(Cell::get),
            "the flag leaked past the panic"
        );
        let f = fixture();
        assert_eq!(
            index_of(&request(&f, Some(NativeOffer::capable(0)))),
            0,
            "a later default encode emits V1"
        );
    }

    /// In pre-floor decoder mode the appended variants fail exactly as they
    /// do on a release without them, and the old variants still decode.
    #[test]
    fn pre_floor_mode_rejects_like_an_older_release() {
        let f = fixture();
        for msg in [
            request(&f, Some(NativeOffer::capable(0))),
            response(&f, Some(NativeDecision::Udp)),
        ] {
            let bytes = encode_for_peer(&msg, Some(FLOOR), FLOOR).unwrap();
            let old = bincode::deserialize::<frozen::ConnectMsg>(&bytes)
                .expect_err("an older release cannot decode it");
            let mode = decode_as_pre_floor(|| bincode::deserialize::<ConnectMsg>(&bytes))
                .expect_err("pre-floor mode refuses it");
            assert_eq!(mode.to_string(), old.to_string());
            assert!(!REJECT_NATIVE.with(Cell::get));
            assert!(bincode::deserialize::<ConnectMsg>(&bytes).is_ok());
        }
        for (new, _) in pairs(&f) {
            let bytes = bincode::serialize(&new).unwrap();
            assert!(decode_as_pre_floor(|| bincode::deserialize::<ConnectMsg>(&bytes)).is_ok());
        }
    }

    /// A node in the test-only pre-floor mode encodes as an older release
    /// does: today's bytes to every peer, at or above the floor too.
    #[test]
    fn pre_floor_mode_never_encodes_the_native_variants() {
        let f = fixture();
        let old = super::super::native::NativeWire {
            floor: FLOOR,
            pre_floor: true,
        };
        let new = super::super::native::NativeWire {
            floor: FLOOR,
            pre_floor: false,
        };
        let msg = net(request(&f, Some(NativeOffer::capable(40))));
        for remote in [None, Some(FLOOR), Some((0, 3, 0))] {
            let bytes = old.encode(&msg, remote).unwrap();
            assert_eq!(connect_wire_index(&bytes), Some(0), "{remote:?}");
            assert_eq!(bytes, bincode::serialize(&msg).unwrap());
        }
        assert_eq!(
            connect_wire_index(&new.encode(&msg, Some(FLOOR)).unwrap()),
            Some(5),
            "the same message goes out as V2 from an at-floor node"
        );
    }

    /// A relay on this release passes on an offer level and a decision value
    /// a later release sends, byte for byte: what it decodes and encodes again
    /// for the next at-floor hop is what it received.
    #[test]
    fn a_relay_passes_on_values_a_later_release_sends() {
        let f = fixture();
        let offer = NativeOffer {
            level: super::super::native::LEVEL_NATIVE_ONLY,
            percent: 250,
        };
        let decision = NativeDecision::Unknown(7);
        for msg in [request(&f, Some(offer)), response(&f, Some(decision))] {
            let received = encode_for_peer(&net(msg), Some(FLOOR), FLOOR).unwrap();
            let decoded: NetMessage = bincode::deserialize(&received).unwrap();
            let forwarded = encode_for_peer(&decoded, Some(FLOOR), FLOOR).unwrap();
            assert_eq!(forwarded, received);
        }
    }

    #[test]
    fn connect_wire_index_reads_only_connect_messages() {
        assert_eq!(connect_wire_index(&[0; 8]), None);
        assert_eq!(
            connect_wire_index(&[0, 0, 0, 0, 1, 0, 0, 0, 5, 0, 0, 0]),
            None
        );
        assert_eq!(
            connect_wire_index(&[0, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0]),
            Some(6)
        );
    }
}
