//! Tests for the receipt policy, ack timing, keepalive guarantees and the
//! cancellation-safe `recv()` timers (#5795).
//!
//! All tests run on a paused tokio clock with `RealTime`, so the keepalive
//! task is live (as in production) and timing is deterministic. The
//! `quic_send` and `quic_data` rigs pause it too ([`frozen_single`]), but
//! there nothing advances it: a tokio timer or timeout in those tests never
//! fires, so they bound waits in turns or on the path's `VirtualTime`.

use aes_gcm::KeyInit;
use bytes::Bytes;

mod quic_data;
mod quic_send;

use super::*;
use crate::transport::crypto::TransportKeypair;
use crate::transport::packet_data::{PacketData, UnknownEncryption};
use crate::transport::symmetric_message::UpgradeControl;

type WireRx = mpsc::Receiver<(SocketAddr, Arc<[u8]>)>;

/// Socket that hands every sent datagram to a channel.
struct ChanSocket {
    tx: mpsc::Sender<(SocketAddr, Arc<[u8]>)>,
    /// While set, every send fails (as on a network switch).
    fail: Arc<std::sync::atomic::AtomicBool>,
    /// Optional node-wide egress cap attached to this socket.
    cap: Option<Arc<crate::transport::egress_cap::EgressCap>>,
}

impl crate::transport::Socket for ChanSocket {
    async fn bind(_addr: SocketAddr) -> std::io::Result<Self> {
        unimplemented!()
    }

    async fn recv_from(&self, _buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
        unimplemented!()
    }

    async fn send_to(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(std::io::ErrorKind::NetworkUnreachable.into());
        }
        self.tx
            .send((target, buf.into()))
            .await
            .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
        Ok(buf.len())
    }

    fn send_to_blocking(&self, buf: &[u8], target: SocketAddr) -> std::io::Result<usize> {
        self.tx
            .blocking_send((target, buf.into()))
            .map_err(|_| std::io::ErrorKind::ConnectionAborted)?;
        Ok(buf.len())
    }

    fn egress_cap(&self) -> Option<&crate::transport::egress_cap::EgressCap> {
        self.cap.as_deref()
    }

    fn egress_cap_handle(&self) -> Option<Arc<crate::transport::egress_cap::EgressCap>> {
        self.cap.clone()
    }
}

fn random_key() -> ([u8; 16], Aes128Gcm) {
    let mut key = [0u8; 16];
    crate::config::GlobalRng::fill_bytes(&mut key);
    (key, Aes128Gcm::new(&key.into()))
}

/// One end of a connection, with its wire exposed.
struct End {
    conn: PeerConnection<ChanSocket, RealTime>,
    /// Feed packets INTO this end (as if from the remote).
    inbound: mpsc::Sender<InboundPacket>,
    /// The connection's clock, to stamp fed packets as the listener does.
    clock: RealTime,
    /// Datagrams this end SENT.
    wire: WireRx,
    /// Key this end encrypts with; decrypts what it sent.
    outbound_key: Aes128Gcm,
    /// Key the remote encrypts with; used to forge inbound packets.
    inbound_key: Aes128Gcm,
    /// Make this end's socket fail every send while set.
    fail_sends: Arc<std::sync::atomic::AtomicBool>,
}

fn end(
    addr: SocketAddr,
    remote_addr: SocketAddr,
    outbound: ([u8; 16], Aes128Gcm),
    inbound: ([u8; 16], Aes128Gcm),
    remote_version: Option<(u8, u8, u16)>,
) -> End {
    end_with_wire_capacity(addr, remote_addr, outbound, inbound, remote_version, 4096)
}

fn end_with_wire_capacity(
    addr: SocketAddr,
    remote_addr: SocketAddr,
    outbound: ([u8; 16], Aes128Gcm),
    inbound: ([u8; 16], Aes128Gcm),
    remote_version: Option<(u8, u8, u16)>,
    wire_capacity: usize,
) -> End {
    end_with_options(
        addr,
        remote_addr,
        outbound,
        inbound,
        remote_version,
        wire_capacity,
        None,
        crate::transport::congestion_control::CongestionControlConfig::default(),
        |_| {},
    )
}

#[allow(clippy::too_many_arguments)]
fn end_with_options(
    addr: SocketAddr,
    remote_addr: SocketAddr,
    outbound: ([u8; 16], Aes128Gcm),
    inbound: ([u8; 16], Aes128Gcm),
    remote_version: Option<(u8, u8, u16)>,
    wire_capacity: usize,
    cap_builder: Option<Box<dyn FnOnce(RealTime) -> Arc<crate::transport::egress_cap::EgressCap>>>,
    cc_config: crate::transport::congestion_control::CongestionControlConfig,
    pre_construct: impl FnOnce(&mut SentPacketTracker<RealTime>),
) -> End {
    let _ = addr;
    let time_source = RealTime::new();
    let clock = time_source.clone();
    let (inbound_tx, inbound_rx) = mpsc::channel(4096);
    let (wire_tx, wire_rx) = mpsc::channel(wire_capacity);
    let fail_sends = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut tracker = SentPacketTracker::new_with_time_source(time_source.clone());
    pre_construct(&mut tracker);
    let cap = cap_builder.map(|f| f(time_source.clone()));
    let remote_conn = RemoteConnection {
        outbound_symmetric_key: outbound.1.clone(),
        remote_addr,
        sent_tracker: Arc::new(parking_lot::Mutex::new(tracker)),
        last_packet_id: crate::transport::connection_handler::data_packet_ids(),
        inbound_packet_recv: inbound_rx,
        inbound_symmetric_key: inbound.1.clone(),
        inbound_symmetric_key_bytes: inbound.0,
        my_address: None,
        remote_protoc_version: remote_version,
        congestion_controller: cc_config.build_arc_with_time_source(time_source.clone()),
        token_bucket: Arc::new(TokenBucket::new_with_time_source(
            1_000_000,
            10_000_000,
            time_source.clone(),
        )),
        socket: Arc::new(ChanSocket {
            tx: wire_tx,
            fail: fail_sends.clone(),
            cap,
        }),
        global_bandwidth: None,
        bandwidth_limit: None,
        rolling_rtt_stats: crate::transport::rolling_rtt_stats::RollingRttStatsHandle::new(
            remote_addr,
            time_source.clone(),
        ),
        _peer_stats: crate::transport::TRANSPORT_METRICS.track_peer(remote_addr),
        time_source,
    };
    End {
        conn: PeerConnection::new(remote_conn),
        inbound: inbound_tx,
        clock,
        wire: wire_rx,
        outbound_key: outbound.1,
        inbound_key: inbound.1,
        fail_sends,
    }
}

/// One address per port, on one subnet for the whole module: the ends here
/// are fed by hand, on no simulated network.
fn addr(port: u16) -> SocketAddr {
    static NET: std::sync::LazyLock<crate::transport::test_net::Subnet> =
        std::sync::LazyLock::new(crate::transport::test_net::subnet);
    NET.addr_port(1, port)
}

/// A single connection end facing a remote of the given version.
fn single(remote_version: Option<(u8, u8, u16)>) -> End {
    end(addr(1), addr(2), random_key(), random_key(), remote_version)
}

/// A capable connection end for a test that drives a QUIC path on
/// `VirtualTime` (`quic_send`, `quic_data`), with tokio's clock paused first.
///
/// The end runs on `RealTime`, which reads tokio's clock. Those tests run on
/// a real-clock runtime (`run_bounded`) and count on `RealTime` not moving,
/// so that only the path's virtual deadlines come due. On the real clock a
/// stall of the test thread longer than the UDP retransmission timeout (a
/// loaded machine) let the end resend unacknowledged fragments, and a test
/// counting the bytes UDP carried saw them twice (#6804). Paused, the clock
/// only moves when the runtime has nothing to run, which `drive`'s loop never
/// allows. Call it inside the runtime, once per test.
///
/// The flip side: no tokio timer or timeout fires in such a test (a
/// `tokio::time::timeout`, `claim_or_wait`'s limit, a `RealTime` sleep).
/// Bound a wait in turns or on the path's `VirtualTime` instead, or a
/// regression hangs until `bounded`'s real-time watchdog.
fn frozen_single() -> End {
    tokio::time::pause();
    single(CAPABLE)
}

const CAPABLE: Option<(u8, u8, u16)> = Some(UNTRACKED_ACK_NOOP_MIN_VERSION);
const OLD: Option<(u8, u8, u16)> = Some((0, 2, 141));

impl End {
    /// Queue `packet` for this end, stamped with its clock as the listener
    /// stamps it.
    fn queued(&self, packet: PacketData<UnknownEncryption>) -> InboundPacket {
        InboundPacket {
            packet,
            queued_nanos: self.clock.now_nanos(),
        }
    }

    /// Forge a packet from the remote and deliver it to this end.
    async fn deliver(&self, packet_id: u32, payload: SymmetricMessagePayload, receipts: Vec<u32>) {
        let packet = SymmetricMessage::serialize_msg_to_packet_data(
            packet_id,
            payload,
            &self.inbound_key,
            receipts,
        )
        .expect("encrypt");
        self.inbound
            .send(InboundPacket {
                packet: PacketData::<UnknownEncryption>::from_buf(packet.data()),
                queued_nanos: self.clock.now_nanos(),
            })
            .await
            .expect("deliver");
    }

    /// Everything this end has sent so far, decrypted.
    fn drain_sent(&mut self) -> Vec<SymmetricMessage> {
        let mut out = Vec::new();
        while let Ok((_, bytes)) = self.wire.try_recv() {
            let decrypted = PacketData::<UnknownEncryption>::from_buf(&*bytes)
                .try_decrypt_sym(&self.outbound_key)
                .expect("decrypt own packet");
            out.push(SymmetricMessage::deser(decrypted.data()).expect("deser"));
        }
        out
    }

    /// Run `recv()` for `dur` of (paused) time; return any message it yields.
    async fn pump(&mut self, dur: Duration) -> Option<Vec<u8>> {
        match tokio::time::timeout(dur, self.conn.recv()).await {
            Ok(msg) => Some(msg.expect("recv must not error")),
            Err(_) => None,
        }
    }
}

fn short(bytes: &'static [u8]) -> SymmetricMessagePayload {
    SymmetricMessagePayload::ShortMessage {
        payload: Bytes::from_static(bytes),
    }
}

fn upgrade(control: UpgradeControl) -> SymmetricMessagePayload {
    SymmetricMessagePayload::Upgrade(control)
}

fn receipts_for(sent: &[SymmetricMessage], id: u32) -> usize {
    sent.iter()
        .filter(|m| m.confirm_receipt.contains(&id))
        .count()
}

fn noops(sent: &[SymmetricMessage]) -> Vec<&SymmetricMessage> {
    sent.iter()
        .filter(|m| matches!(m.payload, SymmetricMessagePayload::NoOp))
        .collect()
}

// ---------------------------------------------------------------------------
// Receipt policy (pure)
// ---------------------------------------------------------------------------

#[test]
fn receipt_policy_table() {
    use ReceiptPolicy::*;
    let ping = SymmetricMessagePayload::Ping { sequence: 1 };
    let pong = SymmetricMessagePayload::Pong { sequence: 1 };
    let noop = SymmetricMessagePayload::NoOp;
    for ack_noops in [true, false] {
        assert_eq!(
            receipt_policy(&ping, ack_noops),
            Skip,
            "Ping is never tracked"
        );
        assert_eq!(
            receipt_policy(&pong, ack_noops),
            Skip,
            "Pong is never tracked"
        );
        assert_eq!(
            receipt_policy(&short(b"x"), ack_noops),
            Ack {
                reack_duplicate: true
            }
        );
    }
    assert_eq!(
        receipt_policy(&noop, true),
        Ack {
            reack_duplicate: true
        },
        "an old peer tracks its NoOps, so they must be acked (and re-acked)"
    );
    assert_eq!(
        receipt_policy(&noop, false),
        Skip,
        "a capable peer's NoOps are fire-and-forget"
    );
    let ack = SymmetricMessagePayload::AckConnection {
        result: Ok(symmetric_message::OutboundConnection {
            key: [0u8; 16],
            remote_addr: addr(2),
        }),
    };
    let ack_v2 = SymmetricMessagePayload::AckConnectionV2 {
        connection: symmetric_message::OutboundConnectionV2 {
            key: [0u8; 16],
            remote_addr: addr(2),
            protoc_version: [0u8; 8],
        },
    };
    for ack_noops in [true, false] {
        assert_eq!(
            receipt_policy(&ack, ack_noops),
            AckWithoutDedup,
            "an earlier-release gateway tracks its handshake ack at id 0: ack it, never dedup id 0"
        );
        assert_eq!(receipt_policy(&ack_v2, ack_noops), AckWithoutDedup);
        assert_eq!(
            receipt_policy(&upgrade(UpgradeControl::Accept { attempt: 1 }), ack_noops),
            Ack {
                reack_duplicate: true
            },
            "an upgrade message is tracked by its sender: ack it, dedup it, re-ack duplicates"
        );
    }
}

/// The gate fails closed on an unknown version and is inclusive at the floor.
#[test]
fn remote_tracks_ack_noops_is_fail_closed_and_inclusive_at_floor() {
    let floor = UNTRACKED_ACK_NOOP_MIN_VERSION;
    assert!(remote_tracks_ack_noops(None, floor), "unknown = old");
    assert!(remote_tracks_ack_noops(Some((0, 2, 141)), floor));
    assert!(remote_tracks_ack_noops(Some((0, 1, 65535)), floor));
    assert!(!remote_tracks_ack_noops(Some(floor), floor));
    assert!(!remote_tracks_ack_noops(Some((0, 2, 143)), floor));
    assert!(!remote_tracks_ack_noops(Some((0, 3, 0)), floor));
    assert!(!remote_tracks_ack_noops(Some((1, 0, 0)), floor));
}

/// Mirrors `ack_version_floor_tracks_the_shipping_release`: the moment a
/// release bump lifts the crate to the floor, this fails until someone
/// consciously records that the release carries the change (or raises the
/// floor).
#[test]
fn untracked_noop_floor_tracks_the_shipping_release() {
    let mut parts = env!("CARGO_PKG_VERSION")
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u16>().expect("numeric version component"));
    let crate_version = (
        parts.next().expect("major") as u8,
        parts.next().expect("minor") as u8,
        parts.next().expect("patch"),
    );
    match UNTRACKED_ACK_NOOP_SHIPPED_IN {
        Some(shipped) => {
            assert_eq!(
                shipped, UNTRACKED_ACK_NOOP_MIN_VERSION,
                "the release that ships untracked ack-only NoOps must EQUAL the floor"
            );
            // Plausibility: the marker may name at most the NEXT patch release
            // (set just before the bump PR), never a release further out.
            let next = (crate_version.0, crate_version.1, crate_version.2 + 1);
            assert!(
                shipped <= next,
                "UNTRACKED_ACK_NOOP_SHIPPED_IN {shipped:?} is beyond the next release \
                 {next:?} — the marker records the release that carries the code"
            );
        }
        None => assert!(
            crate_version < UNTRACKED_ACK_NOOP_MIN_VERSION,
            "floor {UNTRACKED_ACK_NOOP_MIN_VERSION:?} is a PREDICTION about the next release, \
             but the crate is already at {crate_version:?}: either set \
             UNTRACKED_ACK_NOOP_SHIPPED_IN = Some(floor) (this release carries #5795) or \
             raise the floor"
        ),
    }
}

/// Companion: the floor must never drop to a release that tracks its NoOps.
#[test]
fn untracked_noop_floor_stays_above_every_release_that_tracks_noops() {
    const LAST_RELEASE_TRACKING_NOOPS: (u8, u8, u16) = (0, 2, 141);
    assert!(
        UNTRACKED_ACK_NOOP_MIN_VERSION > LAST_RELEASE_TRACKING_NOOPS,
        "dropping the floor to a release that tracks its ack-only NoOps makes us ignore \
         NoOps that peer will retransmit up to MAX_PACKET_RETRANSMITS times"
    );
}

// ---------------------------------------------------------------------------
// Receiver behaviour
// ---------------------------------------------------------------------------

/// A receipt-only NoOp from a capable peer is not acked at all — this is the
/// change that ends the ack-of-ack ping-pong.
#[tokio::test(start_paused = true)]
async fn noop_from_capable_peer_is_never_acked() {
    let mut e = single(CAPABLE);
    e.deliver(7, SymmetricMessagePayload::NoOp, vec![]).await;
    assert!(e.pump(Duration::from_secs(2)).await.is_none());
    let sent = e.drain_sent();
    assert_eq!(
        receipts_for(&sent, 7),
        0,
        "capable peer's NoOp must not be acked: {sent:?}"
    );
    assert!(noops(&sent).is_empty(), "no NoOp should be sent at all");
}

/// From an old (or unknown-version) peer, which tracks its NoOps, the NoOp is
/// acked exactly as before: within the 100 ms ack interval, far inside the
/// sender's MIN_RTO (500 ms), so it never retransmits.
#[tokio::test(start_paused = true)]
async fn noop_from_old_peer_is_acked_within_ack_interval() {
    for version in [OLD, None] {
        let mut e = single(version);
        e.deliver(7, SymmetricMessagePayload::NoOp, vec![]).await;
        assert!(
            e.pump(ACK_CHECK_INTERVAL + Duration::from_millis(10))
                .await
                .is_none()
        );
        assert_eq!(
            receipts_for(&e.drain_sent(), 7),
            1,
            "{version:?}: old peer's NoOp must be acked within the ack interval"
        );
    }
}

/// Ping and Pong are sent untracked by every release, so they never earn a
/// receipt — for any peer version. The Pong reply is still sent.
#[tokio::test(start_paused = true)]
async fn ping_and_pong_are_never_acked() {
    for version in [CAPABLE, OLD, None] {
        let mut e = single(version);
        e.deliver(3, SymmetricMessagePayload::Ping { sequence: 9 }, vec![])
            .await;
        e.deliver(4, SymmetricMessagePayload::Pong { sequence: 0 }, vec![])
            .await;
        assert!(e.pump(Duration::from_secs(2)).await.is_none());
        let sent = e.drain_sent();
        assert!(
            sent.iter()
                .any(|m| matches!(m.payload, SymmetricMessagePayload::Pong { sequence: 9 })),
            "{version:?}: Ping must still be answered with a Pong"
        );
        assert_eq!(receipts_for(&sent, 3), 0, "{version:?}: Ping acked");
        assert_eq!(receipts_for(&sent, 4), 0, "{version:?}: Pong acked");
    }
}

/// Data acks stay exactly as prompt as before: within the 100 ms ack timer.
/// The ack itself is fire-and-forget: not registered for retransmission.
#[tokio::test(start_paused = true)]
async fn data_packet_is_acked_within_ack_interval_by_untracked_noop() {
    for version in [CAPABLE, OLD] {
        let mut e = single(version);
        e.deliver(5, short(b"hello"), vec![]).await;
        let got = e.pump(Duration::from_secs(1)).await;
        assert_eq!(got.as_deref(), Some(&b"hello"[..]));
        assert!(
            e.pump(ACK_CHECK_INTERVAL + Duration::from_millis(10))
                .await
                .is_none()
        );
        let ack = e
            .drain_sent()
            .into_iter()
            .find(|m| m.confirm_receipt.contains(&5))
            .unwrap_or_else(|| panic!("{version:?}: data packet not acked within ack interval"));
        assert!(matches!(ack.payload, SymmetricMessagePayload::NoOp));
        assert!(
            !e.conn
                .remote_conn
                .sent_tracker
                .lock()
                .contains_packet(ack.packet_id),
            "{version:?}: ack-only NoOp must not be tracked for retransmission"
        );
    }
}

/// A retransmitted data packet (our receipt was lost) is re-acked and NOT
/// delivered to the application a second time. Covers the case where the
/// duplicate arrives after the 600 ms receipt deadline lapsed, which before
/// #5795 fell through to `process_inbound` and was delivered twice.
#[tokio::test(start_paused = true)]
async fn duplicate_data_packet_is_reacked_and_not_redelivered() {
    let mut e = single(CAPABLE);
    e.deliver(5, short(b"once"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_secs(1)).await.as_deref(),
        Some(&b"once"[..])
    );
    assert!(e.pump(Duration::from_millis(300)).await.is_none());
    assert_eq!(receipts_for(&e.drain_sent(), 5), 1, "first ack");

    // The sender's RTO fires (>= 500 ms) and it retransmits; by now more than
    // MESSAGE_CONFIRMATION_TIMEOUT has passed since the last report.
    tokio::time::advance(Duration::from_millis(700)).await;
    e.deliver(5, short(b"once"), vec![]).await;
    e.deliver(6, short(b"next"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_secs(1)).await.as_deref(),
        Some(&b"next"[..]),
        "the duplicate must not be delivered again"
    );
    assert!(e.pump(Duration::from_millis(300)).await.is_none());
    assert_eq!(
        receipts_for(&e.drain_sent(), 5),
        1,
        "the duplicate must be re-acked so the sender stops retransmitting"
    );
}

/// The receipt queue still forces an immediate flush at MAX_PENDING_RECEIPTS,
/// and a NoOp too large for one packet is split rather than dropped.
#[tokio::test(start_paused = true)]
async fn noop_splits_receipts_that_do_not_fit_one_packet() {
    let mut e = single(CAPABLE);
    let max = SymmetricMessage::max_num_of_confirm_receipts_of_noop_message();
    let receipts: Vec<u32> = (0..(max as u32 + 5)).collect();
    e.conn.noop(receipts.clone()).await.expect("noop");
    let sent = e.drain_sent();
    assert_eq!(sent.len(), 2, "one full packet plus the remainder");
    let mut carried: Vec<u32> = sent
        .iter()
        .flat_map(|m| m.confirm_receipt.clone())
        .collect();
    carried.sort_unstable();
    assert_eq!(carried, receipts, "every receipt carried exactly once");
    assert_ne!(sent[0].packet_id, sent[1].packet_id);
}

// ---------------------------------------------------------------------------
// Two real ends wired together
// ---------------------------------------------------------------------------

struct Link {
    a_to_b: Vec<(tokio::time::Instant, SymmetricMessage)>,
    b_to_a: Vec<(tokio::time::Instant, SymmetricMessage)>,
}

/// Returns `true` for a datagram the simulated path should DROP.
type DropFilter = Box<dyn FnMut(&SymmetricMessage) -> bool + Send>;

fn keep_all() -> DropFilter {
    Box::new(|_| false)
}

/// Build two ends that talk to each other. Nothing runs until `start`.
fn pair(
    a_version_seen_by_b: Option<(u8, u8, u16)>,
    b_version_seen_by_a: Option<(u8, u8, u16)>,
) -> (End, End) {
    let ka = random_key();
    let kb = random_key();
    let a = end(
        addr(1),
        addr(2),
        ka.clone(),
        kb.clone(),
        b_version_seen_by_a,
    );
    let b = end(addr(2), addr(1), kb, ka, a_version_seen_by_b);
    (a, b)
}

struct Running {
    log_a: Arc<parking_lot::Mutex<Vec<(tokio::time::Instant, SymmetricMessage)>>>,
    log_b: Arc<parking_lot::Mutex<Vec<(tokio::time::Instant, SymmetricMessage)>>>,
    /// Application messages each end's `recv` returned.
    got_a: Arc<parking_lot::Mutex<Vec<Vec<u8>>>>,
    got_b: Arc<parking_lot::Mutex<Vec<Vec<u8>>>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Running {
    fn stop(self) -> Link {
        for t in &self.tasks {
            t.abort();
        }
        Link {
            a_to_b: std::mem::take(&mut *self.log_a.lock()),
            b_to_a: std::mem::take(&mut *self.log_b.lock()),
        }
    }
}

/// Forward each end's datagrams to the other through a lossy path, logging
/// every datagram SENT (whether or not the path then drops it), and drive both
/// `recv` loops.
fn start(
    mut a: End,
    mut b: End,
    mut drop_a_to_b: DropFilter,
    mut drop_b_to_a: DropFilter,
) -> Running {
    let a_inbound = a.inbound.clone();
    let b_inbound = b.inbound.clone();
    let (a_clock, b_clock) = (a.clock.clone(), b.clock.clone());
    let mut a_wire = std::mem::replace(&mut a.wire, mpsc::channel(1).1);
    let mut b_wire = std::mem::replace(&mut b.wire, mpsc::channel(1).1);
    let a_key = a.outbound_key.clone();
    let b_key = b.outbound_key.clone();
    let log_a = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let log_b = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let got_b = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (la, lb) = (log_a.clone(), log_b.clone());
    let mut tasks = Vec::new();
    tasks.push(tokio::spawn(async move {
        while let Some((_, bytes)) = a_wire.recv().await {
            let p = PacketData::<UnknownEncryption>::from_buf(&*bytes);
            let m = SymmetricMessage::deser(p.try_decrypt_sym(&a_key).unwrap().data()).unwrap();
            let dropped = drop_a_to_b(&m);
            la.lock().push((tokio::time::Instant::now(), m));
            let p = InboundPacket {
                packet: p,
                queued_nanos: b_clock.now_nanos(),
            };
            if !dropped && b_inbound.send(p).await.is_err() {
                return;
            }
        }
    }));
    tasks.push(tokio::spawn(async move {
        while let Some((_, bytes)) = b_wire.recv().await {
            let p = PacketData::<UnknownEncryption>::from_buf(&*bytes);
            let m = SymmetricMessage::deser(p.try_decrypt_sym(&b_key).unwrap().data()).unwrap();
            let dropped = drop_b_to_a(&m);
            lb.lock().push((tokio::time::Instant::now(), m));
            let p = InboundPacket {
                packet: p,
                queued_nanos: a_clock.now_nanos(),
            };
            if !dropped && a_inbound.send(p).await.is_err() {
                return;
            }
        }
    }));
    let mut a_conn = a.conn;
    let mut b_conn = b.conn;
    let got_a = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let (ga, gb) = (got_a.clone(), got_b.clone());
    tasks.push(tokio::spawn(async move {
        while let Ok(msg) = a_conn.recv().await {
            ga.lock().push(msg);
        }
    }));
    tasks.push(tokio::spawn(async move {
        while let Ok(msg) = b_conn.recv().await {
            gb.lock().push(msg);
        }
    }));
    Running {
        log_a,
        log_b,
        got_a,
        got_b,
        tasks,
    }
}

/// Wire two ends together, run both `recv` loops for `dur`, and record every
/// datagram each sent (decrypted, timestamped). `prime` data packets are sent
/// in each direction first, so the test covers a connection that has carried
/// traffic, not just a fresh one.
async fn run_link(
    a_version_seen_by_b: Option<(u8, u8, u16)>,
    b_version_seen_by_a: Option<(u8, u8, u16)>,
    prime: usize,
    dur: Duration,
) -> Link {
    run_lossy_link(
        a_version_seen_by_b,
        b_version_seen_by_a,
        prime,
        dur,
        keep_all(),
        keep_all(),
    )
    .await
}

async fn run_lossy_link(
    a_version_seen_by_b: Option<(u8, u8, u16)>,
    b_version_seen_by_a: Option<(u8, u8, u16)>,
    prime: usize,
    dur: Duration,
    drop_a_to_b: DropFilter,
    drop_b_to_a: DropFilter,
) -> Link {
    let (mut a, mut b) = pair(a_version_seen_by_b, b_version_seen_by_a);
    for i in 0..prime {
        a.conn.send(format!("a-{i}")).await.expect("prime send");
        b.conn.send(format!("b-{i}")).await.expect("prime send");
    }
    let running = start(a, b, drop_a_to_b, drop_b_to_a);
    tokio::time::sleep(dur).await;
    running.stop()
}

fn max_gap(
    log: &[(tokio::time::Instant, SymmetricMessage)],
    from: tokio::time::Instant,
    to: tokio::time::Instant,
) -> Duration {
    let mut last = from;
    let mut gap = Duration::ZERO;
    for (t, _) in log {
        gap = gap.max(t.saturating_duration_since(last));
        last = *t;
    }
    gap.max(to.saturating_duration_since(last))
}

/// NAT safety plus the headline saving, between two capable peers after the
/// connection has carried data: each direction still sends a packet at least
/// every KEEP_ALIVE_INTERVAL (the keepalive Ping and the Pong to the remote's
/// Ping), and nothing else — no ack-of-ack chatter.
#[tokio::test(start_paused = true)]
async fn idle_capable_link_keeps_nat_mapping_with_only_ping_pong() {
    let start = tokio::time::Instant::now();
    let dur = Duration::from_secs(60);
    let link = run_link(CAPABLE, CAPABLE, 3, dur).await;
    let end_t = start + dur;

    for (name, log) in [("A->B", &link.a_to_b), ("B->A", &link.b_to_a)] {
        // Ignore the first second, which carries the priming data and its acks.
        let idle: Vec<_> = log
            .iter()
            .filter(|(t, _)| *t >= start + Duration::from_secs(1))
            .collect();
        let chatter: Vec<_> = idle
            .iter()
            .filter(|(_, m)| {
                !matches!(
                    m.payload,
                    SymmetricMessagePayload::Ping { .. } | SymmetricMessagePayload::Pong { .. }
                )
            })
            .collect();
        assert!(
            chatter.is_empty(),
            "{name}: idle link carried non-keepalive packets: {:?}",
            chatter.iter().map(|(_, m)| &m.payload).collect::<Vec<_>>()
        );
        // 60 s / 5 s = 12 pings + 12 pongs per direction (allow +-1 each for phase).
        assert!(
            (22..=26).contains(&idle.len()),
            "{name}: expected ~24 keepalive packets in 60 s, got {}",
            idle.len()
        );
        let gap = max_gap(log, start, end_t);
        assert!(
            gap <= KEEP_ALIVE_INTERVAL + Duration::from_millis(50),
            "{name}: NAT mapping at risk, {gap:?} without an outbound packet"
        );
    }
}

/// Mixed-version interop, from the new side's point of view: facing a peer it
/// must treat as old (unknown version), it keeps acking that peer's NoOps
/// within the ack interval, so the old peer never retransmits. Both ends here
/// are new code, so the other end does not ack NoOps — this checks the
/// direction a real old peer depends on: every NoOp sent by the end that sees
/// its remote as capable is acked by the end that sees its remote as old.
#[tokio::test(start_paused = true)]
async fn new_peer_acks_noops_of_a_peer_it_treats_as_old() {
    let start = tokio::time::Instant::now();
    // B sees A as unknown (old) -> B acks A's NoOps. A sees B as capable.
    let link = run_link(None, CAPABLE, 3, Duration::from_secs(20)).await;
    let a_noops: Vec<_> = link
        .a_to_b
        .iter()
        .filter(|(_, m)| matches!(m.payload, SymmetricMessagePayload::NoOp))
        .collect();
    assert!(!a_noops.is_empty(), "A must have acked B's priming acks");
    for (sent_at, m) in a_noops {
        let acked_at = link
            .b_to_a
            .iter()
            .find(|(_, r)| r.confirm_receipt.contains(&m.packet_id))
            .map(|(t, _)| *t)
            .unwrap_or_else(|| panic!("A's NoOp {} never acked by B", m.packet_id));
        assert!(
            acked_at.duration_since(*sent_at) <= ACK_CHECK_INTERVAL + Duration::from_millis(10),
            "B acked A's NoOp after {:?} (start {start:?})",
            acked_at.duration_since(*sent_at)
        );
    }
}

// ---------------------------------------------------------------------------
// recv() timers survive cancellation (#5795)
//
// `peer_connection_listener` cancels `recv()` whenever an outbound message
// wins its select, so `recv()` is re-entered constantly under traffic. These
// pump `recv()` in slices shorter than each timer's period to reproduce that.
// ---------------------------------------------------------------------------

/// The 100 ms ack timer must fire even when `recv()` is re-entered every
/// 10 ms. Before #5795 each call restarted it, so it never fired and receipts
/// waited for the 20-receipt or 600 ms-on-next-packet fallbacks.
#[tokio::test(start_paused = true)]
async fn ack_timer_survives_recv_cancellation() {
    let mut e = single(CAPABLE);
    e.deliver(5, short(b"hello"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_secs(1)).await.as_deref(),
        Some(&b"hello"[..])
    );
    let start = tokio::time::Instant::now();
    let mut acked_at = None;
    while start.elapsed() < Duration::from_millis(500) && acked_at.is_none() {
        assert!(e.pump(Duration::from_millis(10)).await.is_none());
        if receipts_for(&e.drain_sent(), 5) > 0 {
            acked_at = Some(start.elapsed());
        }
    }
    let acked_at = acked_at.expect("ack timer never fired under recv() re-entry");
    assert!(
        acked_at <= ACK_CHECK_INTERVAL + Duration::from_millis(10),
        "ack took {acked_at:?} under recv() re-entry"
    );
}

/// The resend check must fire even when `recv()` is re-entered faster than
/// its initial 10 ms delay. Before #5795 every call re-armed it 10 ms out, so
/// under steady traffic an unacked packet was never retransmitted.
#[tokio::test(start_paused = true)]
async fn resend_check_survives_recv_cancellation() {
    let mut e = single(CAPABLE);
    e.conn.send("needs-ack".to_string()).await.expect("send");
    let first = e.drain_sent();
    let data_id = first
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("data packet sent")
        .packet_id;
    let start = tokio::time::Instant::now();
    let mut resent_at = None;
    while start.elapsed() < Duration::from_secs(3) && resent_at.is_none() {
        assert!(e.pump(Duration::from_millis(5)).await.is_none());
        if e.drain_sent().iter().any(|m| m.packet_id == data_id) {
            resent_at = Some(start.elapsed());
        }
    }
    let resent_at = resent_at.expect("unacked packet never retransmitted under recv() re-entry");
    // No RTT sample yet, so no TLP: the first retransmission is the initial
    // RTO (1 s, RFC 6298), checked within one resend poll.
    assert!(
        resent_at <= Duration::from_millis(1_050),
        "retransmission after {resent_at:?}"
    );
}

/// The 5 s timeout check (idle-timeout test, `pending_pings` write lock,
/// streaming-handle sweep) runs once per 5 s, not on every `recv()` call.
/// Before #5795 its first tick was immediate and the interval was rebuilt per
/// call, so it ran on every call.
#[tokio::test(start_paused = true)]
async fn timeout_check_runs_per_period_not_per_recv_call() {
    let mut e = single(CAPABLE);
    for _ in 0..200 {
        assert!(e.pump(Duration::from_millis(1)).await.is_none());
    }
    assert_eq!(
        e.conn.timeout_checks_run, 0,
        "200 recv() calls within the first 200 ms must not run the 5 s check"
    );
    // Then keep re-entering until just past one period: exactly one check.
    let start = tokio::time::Instant::now();
    while start.elapsed() < RecvTimers::<RealTime>::TIMEOUT_CHECK_INTERVAL {
        assert!(e.pump(Duration::from_millis(50)).await.is_none());
    }
    assert_eq!(e.conn.timeout_checks_run, 1, "one check per 5 s period");
}

/// Time source that counts the sleeps it creates.
#[derive(Clone)]
struct CountingTime {
    inner: RealTime,
    sleeps: Arc<std::sync::atomic::AtomicUsize>,
}

impl TimeSource for CountingTime {
    fn now_nanos(&self) -> u64 {
        self.inner.now_nanos()
    }
    fn sleep(
        &self,
        d: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        self.sleeps
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.sleep(d)
    }
    fn sleep_until(
        &self,
        deadline: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        self.sleeps
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.inner.sleep_until(deadline)
    }
    fn timeout<F, R>(
        &self,
        d: Duration,
        f: F,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<R>> + Send>>
    where
        F: std::future::Future<Output = R> + Send + 'static,
        R: Send + 'static,
    {
        self.inner.timeout(d, f)
    }
}

/// A `TimeSourceInterval` polled many times within one period (each `tick()`
/// future cancelled, as a select loop does) creates ONE sleep for that
/// period, not one per poll — and still ticks on schedule.
#[tokio::test(start_paused = true)]
async fn interval_reuses_its_sleep_across_cancelled_ticks() {
    let ts = CountingTime {
        inner: RealTime::new(),
        sleeps: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let period = Duration::from_millis(100);
    let mut interval = TimeSourceInterval::new_at(
        ts.clone(),
        ts.now_nanos() + period.as_nanos() as u64,
        period,
    );
    for _ in 0..50 {
        assert!(
            tokio::time::timeout(Duration::from_millis(1), interval.tick())
                .await
                .is_err(),
            "must not tick before the period elapses"
        );
    }
    assert_eq!(
        ts.sleeps.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "50 cancelled polls within one period must share one sleep"
    );
    let before = tokio::time::Instant::now();
    interval.tick().await;
    assert!(before.elapsed() <= period, "tick fired late");
    interval.tick().await;
    assert_eq!(
        ts.sleeps.load(std::sync::atomic::Ordering::Relaxed),
        2,
        "one sleep per period"
    );
}

// ---------------------------------------------------------------------------
// Review fixes (#5803)
// ---------------------------------------------------------------------------

/// A near-max short message whose piggybacked receipts do not fit is split:
/// the message goes alone, the receipts in separate NoOps. If the receiver's
/// ack for the message is lost, the sender must retransmit the MESSAGE (so the
/// receiver re-acks the duplicate), not a receipt NoOp that reused its id —
/// which a capable receiver never acks, so the message was retried until
/// abandoned although it had been delivered.
#[tokio::test(start_paused = true)]
async fn split_message_lost_ack_is_recovered_by_retransmitting_the_message() {
    let (mut a, b) = pair(CAPABLE, CAPABLE);
    // Pending receipts on A, so they cannot ride along with a near-max message.
    for id in 10_000..10_030 {
        assert_ne!(
            a.conn.received_tracker.report_received_packet(id),
            ReportResult::AlreadyReceived
        );
    }
    // bincode(Vec<u8>) = 8-byte length + bytes; leave a little slack so the
    // message alone still fits one packet.
    let len = MAX_DATA_SIZE - SymmetricMessage::short_message_overhead() - 8 - 2;
    let payload = vec![7u8; len];
    let tracker = a.conn.remote_conn.sent_tracker.clone();
    a.conn.send(payload.clone()).await.expect("send");

    // The message is the first packet A sends, so it has the connection's
    // first data id. Drop B's first ack for it.
    const FIRST: u32 = crate::transport::connection_handler::FIRST_DATA_PACKET_ID;
    let mut dropped = false;
    let drop_first_ack: DropFilter = Box::new(move |m| {
        if !dropped && m.confirm_receipt.contains(&FIRST) {
            dropped = true;
            return true;
        }
        false
    });
    let running = start(a, b, keep_all(), drop_first_ack);
    tokio::time::sleep(Duration::from_secs(3)).await;
    let got_b = running.got_b.lock().clone();
    let link = running.stop();

    let first = &link.a_to_b[0].1;
    assert!(
        first.packet_id == FIRST
            && matches!(first.payload, SymmetricMessagePayload::ShortMessage { .. }),
        "premise: the message is A's first packet, id {FIRST}: {first:?}"
    );
    assert!(
        link.a_to_b
            .iter()
            .filter(|(_, m)| m.packet_id != FIRST)
            .any(|(_, m)| m.confirm_receipt.contains(&10_000)),
        "premise: the receipts went in a separate packet with a fresh id"
    );
    for (_, m) in link.a_to_b.iter().filter(|(_, m)| m.packet_id == FIRST) {
        assert!(
            matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }),
            "every packet sent under the message's id must be the message: {m:?}"
        );
    }
    assert!(
        link.a_to_b
            .iter()
            .filter(|(_, m)| m.packet_id == FIRST)
            .count()
            >= 2,
        "premise: the lost ack must have caused a retransmission"
    );
    assert!(
        !tracker.lock().contains_packet(FIRST),
        "the retransmitted message must be re-acked, clearing it from the tracker"
    );
    let expected = bincode::serialize(&payload).unwrap();
    assert_eq!(
        got_b.iter().filter(|m| **m == expected).count(),
        1,
        "delivered exactly once"
    );
}

/// When a packet enters an EMPTY flight from outside `recv()` (the spawned
/// `send_stream` task does exactly this), its first loss probe must not wait
/// for the idle resend check, which is parked a full RTO (>= 500 ms) out.
#[tokio::test(start_paused = true)]
async fn first_probe_of_a_new_burst_is_not_held_to_the_idle_rto() {
    let e = single(CAPABLE);
    let tracker = e.conn.remote_conn.sent_tracker.clone();
    // One 20 ms RTT sample so TLP is enabled: PTO = 2 * SRTT = 40 ms.
    tracker
        .lock()
        .report_sent_packet(9_000, vec![0u8; 8].into_boxed_slice());
    tokio::time::advance(Duration::from_millis(20)).await;
    let _ = tracker.lock().report_received_receipts(&[9_000]);

    let End {
        mut conn, mut wire, ..
    } = e;
    let recv_task = tokio::spawn(async move { while conn.recv().await.is_ok() {} });
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Several insertion phases relative to the idle timer; without the wake,
    // most of them wait hundreds of ms for the probe.
    for (round, offset_ms) in [7u64, 113, 251, 389, 467].into_iter().enumerate() {
        tokio::time::sleep(Duration::from_millis(offset_ms)).await;
        while wire.try_recv().is_ok() {}
        let id = 9_100 + round as u32;
        let marker: Box<[u8]> = format!("burst-{round}").into_bytes().into_boxed_slice();
        let t0 = tokio::time::Instant::now();
        tracker.lock().report_sent_packet(id, marker.clone());
        let probe_after = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let (_, bytes) = wire.recv().await.expect("wire open");
                if *bytes == *marker {
                    return t0.elapsed();
                }
            }
        })
        .await
        .expect("no probe at all");
        assert!(
            probe_after <= Duration::from_millis(100),
            "round {round}: first probe after {probe_after:?}, held to the idle RTO"
        );
        let _ = tracker.lock().report_received_receipts(&[id]);
    }
    recv_task.abort();
}

/// NAT keepalive under total reverse-path loss: even when the peer is never
/// heard from, an established connection sends at least every 15 s. It used
/// to back off to 60 s.
#[tokio::test(start_paused = true)]
async fn keepalive_gap_is_capped_when_the_peer_is_never_heard() {
    let start_t = tokio::time::Instant::now();
    let dur = Duration::from_secs(100); // under the 120 s idle timeout
    let link = run_lossy_link(CAPABLE, CAPABLE, 0, dur, keep_all(), Box::new(|_| true)).await;
    let gap = max_gap(&link.a_to_b, start_t, start_t + dur);
    // A literal, not MAX_KEEPALIVE_INTERVAL: the bound is the owner's NAT
    // requirement, and must not move if someone raises the constant.
    let nat_cap = Duration::from_secs(15);
    assert!(
        gap <= nat_cap + Duration::from_millis(50),
        "A was silent for {gap:?} with its peer unheard (NAT cap {nat_cap:?})"
    );
}

/// Lost Pongs on a live link must not stretch the keepalive interval: any
/// packet from the peer (here its own Pings) resets the backoff, so the Ping
/// cadence stays at KEEP_ALIVE_INTERVAL.
#[tokio::test(start_paused = true)]
async fn lost_pongs_do_not_stretch_the_ping_interval_on_a_live_link() {
    let start_t = tokio::time::Instant::now();
    let dur = Duration::from_secs(100);
    let drop_pongs: DropFilter =
        Box::new(|m| matches!(m.payload, SymmetricMessagePayload::Pong { .. }));
    let link = run_lossy_link(CAPABLE, CAPABLE, 0, dur, keep_all(), drop_pongs).await;
    let pings: Vec<_> = link
        .a_to_b
        .into_iter()
        .filter(|(_, m)| matches!(m.payload, SymmetricMessagePayload::Ping { .. }))
        .collect();
    let gap = max_gap(&pings, start_t, start_t + dur);
    assert!(
        gap <= KEEP_ALIVE_INTERVAL + Duration::from_millis(50),
        "Ping interval stretched to {gap:?} although the peer was heard every 5 s"
    );
}

/// The handshake's connection ack always carries packet id 0, the same id as
/// the first data packet of a remote on an earlier release. Recording it for
/// dedup made that data packet look like a duplicate and silently dropped it.
#[tokio::test(start_paused = true)]
async fn connection_ack_does_not_shadow_the_first_data_packet() {
    let mut e = single(CAPABLE);
    let ack = SymmetricMessage::ack_ok(&e.inbound_key, [0u8; 16], addr(2)).expect("ack");
    e.inbound
        .send(e.queued(PacketData::<UnknownEncryption>::from_buf(ack.data())))
        .await
        .expect("deliver ack");
    e.deliver(SymmetricMessage::FIRST_PACKET_ID, short(b"first"), vec![])
        .await;
    assert_eq!(
        e.pump(Duration::from_secs(1)).await.as_deref(),
        Some(&b"first"[..]),
        "the first data packet must be delivered"
    );
}

/// A packet already recorded in the dedup window must reach `process_inbound`
/// even if `recv()` is cancelled while receipts are being flushed: the flush is
/// deferred, never awaited between recording and processing.
#[tokio::test(start_paused = true)]
async fn packet_survives_cancellation_during_a_blocked_receipt_flush() {
    let mut e = end_with_wire_capacity(addr(1), addr(2), random_key(), random_key(), CAPABLE, 1);
    // Fill the wire so any further send blocks.
    e.conn.noop(vec![1]).await.expect("fill wire");
    // Let the 600 ms receipt deadline lapse so the next packet forces a flush.
    tokio::time::advance(Duration::from_millis(700)).await;
    e.deliver(5, short(b"keep"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_secs(1)).await.as_deref(),
        Some(&b"keep"[..]),
        "recv must deliver the packet without first awaiting the blocked flush"
    );
}

// ---------------------------------------------------------------------------
// Review round 2 (#5803)
// ---------------------------------------------------------------------------

fn is_connection_ack(m: &SymmetricMessage) -> bool {
    matches!(
        m.payload,
        SymmetricMessagePayload::AckConnection { .. }
            | SymmetricMessagePayload::AckConnectionV2 { .. }
    )
}

/// A gateway on an earlier release keeps its completion ack TRACKED at packet
/// id 0, and our reply to a connection ack is itself a connection ack. Between
/// two peers that both answered every one, a single ack bounced forever. Each
/// side answers at most once, and the tracked handshake ack still gets its
/// receipt, so it stops being retransmitted.
#[tokio::test(start_paused = true)]
async fn connection_ack_exchange_is_bounded_and_clears_the_handshake_ack() {
    let (a, b) = pair(CAPABLE, CAPABLE);
    // A's completion ack, tracked at id 0 as a gateway on an earlier release
    // does, and delivered to B.
    let a_ack = SymmetricMessage::ack_ok(&a.outbound_key, [0u8; 16], addr(2)).expect("ack");
    a.conn
        .remote_conn
        .sent_tracker
        .lock()
        .report_sent_packet(SymmetricMessage::FIRST_PACKET_ID, a_ack.data().into());
    b.inbound
        .send(b.queued(PacketData::<UnknownEncryption>::from_buf(a_ack.data())))
        .await
        .expect("deliver");
    let a_tracker = a.conn.remote_conn.sent_tracker.clone();
    // Stop forwarding connection acks after a few, so a regression shows up
    // as a failed count instead of an unbounded loop that never lets the
    // paused clock advance (the loop answers instantly, forever).
    fn cap_acks() -> DropFilter {
        let mut seen = 0usize;
        Box::new(move |m| {
            if is_connection_ack(m) {
                seen += 1;
                return seen > 20;
            }
            false
        })
    }
    let running = start(a, b, cap_acks(), cap_acks());
    tokio::time::sleep(Duration::from_secs(10)).await;
    let link = running.stop();
    let a_acks = link
        .a_to_b
        .iter()
        .filter(|(_, m)| is_connection_ack(m))
        .count();
    let b_acks = link
        .b_to_a
        .iter()
        .filter(|(_, m)| is_connection_ack(m))
        .count();
    assert!(
        b_acks <= 1 && a_acks <= 1,
        "connection acks must not ping-pong: A sent {a_acks}, B sent {b_acks}"
    );
    assert!(b_acks == 1, "premise: B answered A's ack once");
    assert!(
        !a_tracker
            .lock()
            .contains_packet(SymmetricMessage::FIRST_PACKET_ID),
        "A's tracked handshake ack must be acked, not retransmitted until abandoned"
    );
}

/// The keepalive task must survive a send error (network switch) and resume
/// pinging, never leaving more than 15 s between attempts. It used to exit on
/// the first error, leaving only Pong replies to hold the NAT mapping.
#[tokio::test(start_paused = true)]
async fn keepalive_survives_send_errors_and_resumes_within_cap() {
    let mut e = single(CAPABLE);
    let fail = e.fail_sends.clone();
    fail.store(true, std::sync::atomic::Ordering::Relaxed);
    // 30 s of failing sends (several keepalive ticks).
    for _ in 0..300 {
        assert!(e.pump(Duration::from_millis(100)).await.is_none());
    }
    assert!(
        e.drain_sent().is_empty(),
        "premise: nothing left while failing"
    );
    fail.store(false, std::sync::atomic::Ordering::Relaxed);
    let recovered = tokio::time::Instant::now();
    let mut pings = Vec::new();
    while recovered.elapsed() < Duration::from_secs(40) {
        assert!(e.pump(Duration::from_millis(100)).await.is_none());
        for m in e.drain_sent() {
            if matches!(m.payload, SymmetricMessagePayload::Ping { .. }) {
                pings.push(recovered.elapsed());
            }
        }
    }
    let first = *pings
        .first()
        .expect("keepalive never resumed after send errors");
    assert!(
        first <= Duration::from_secs(15),
        "first Ping {first:?} after recovery, NAT cap is 15 s"
    );
    for w in pings.windows(2) {
        assert!(
            w[1] - w[0] <= Duration::from_secs(15),
            "Ping gap {:?}",
            w[1] - w[0]
        );
    }
}

/// A full receipt queue (MAX_PENDING_RECEIPTS) is flushed right away, not at
/// the next 100 ms ack tick, even though the flush is deferred to the top of
/// the recv loop.
#[tokio::test(start_paused = true)]
async fn full_receipt_queue_flushes_before_the_ack_tick() {
    use crate::transport::received_packet_tracker::MAX_PENDING_RECEIPTS;
    let mut e = single(CAPABLE);
    let n = MAX_PENDING_RECEIPTS as u32;
    for id in 0..n {
        e.deliver(100 + id, short(b"m"), vec![]).await;
    }
    let start_t = tokio::time::Instant::now();
    for _ in 0..n {
        assert!(e.pump(Duration::from_millis(1)).await.is_some());
    }
    assert!(e.pump(Duration::from_millis(1)).await.is_none());
    assert!(
        start_t.elapsed() < ACK_CHECK_INTERVAL,
        "premise: still before the first ack tick"
    );
    let sent = e.drain_sent();
    let acked: std::collections::HashSet<u32> = sent
        .iter()
        .flat_map(|m| m.confirm_receipt.clone())
        .collect();
    assert!(
        (100..100 + n).all(|id| acked.contains(&id)),
        "a full queue must be flushed immediately: acked {acked:?}"
    );
}

/// Deterministic loss: drop every `nth` datagram that passes.
fn drop_every(nth: usize) -> DropFilter {
    let mut count = 0usize;
    Box::new(move |_| {
        count += 1;
        count % nth == 0
    })
}

/// Exchange data both ways over a lossy path, then let it settle. Every
/// message is delivered exactly once, nothing stays in flight, and no packet
/// gets anywhere near the abandon limit.
async fn lossy_exchange(
    a_seen_by_b: Option<(u8, u8, u16)>,
    b_seen_by_a: Option<(u8, u8, u16)>,
    b_legacy: bool,
) {
    let (mut a, mut b) = pair(a_seen_by_b, b_seen_by_a);
    b.conn.legacy_wire_behaviour = b_legacy;
    let a_tracker = a.conn.remote_conn.sent_tracker.clone();
    let b_tracker = b.conn.remote_conn.sent_tracker.clone();
    const N: usize = 40;
    for i in 0..N {
        a.conn.send(format!("a-{i}")).await.expect("send");
        b.conn.send(format!("b-{i}")).await.expect("send");
    }
    // One multi-fragment stream each way too.
    a.conn.send(vec![1u8; 200_000]).await.expect("stream");
    b.conn.send(vec![2u8; 200_000]).await.expect("stream");
    // ~14% loss A->B, 20% B->A, hitting data, acks and retransmissions alike.
    let running = start(a, b, drop_every(7), drop_every(5));
    tokio::time::sleep(Duration::from_secs(60)).await;
    let got_a = running.got_a.lock().clone();
    let got_b = running.got_b.lock().clone();
    let link = running.stop();

    for i in 0..N {
        let want = bincode::serialize(&format!("b-{i}")).unwrap();
        assert_eq!(
            got_a.iter().filter(|m| **m == want).count(),
            1,
            "message b-{i} delivered to A exactly once"
        );
    }
    let stream_b = bincode::serialize(&vec![2u8; 200_000]).unwrap();
    assert_eq!(
        got_a.iter().filter(|m| **m == stream_b).count(),
        1,
        "B's stream delivered to A once"
    );
    for i in 0..N {
        let want = bincode::serialize(&format!("a-{i}")).unwrap();
        assert_eq!(
            got_b.iter().filter(|m| **m == want).count(),
            1,
            "message a-{i} delivered exactly once"
        );
    }
    let stream = bincode::serialize(&vec![1u8; 200_000]).unwrap();
    assert_eq!(
        got_b.iter().filter(|m| **m == stream).count(),
        1,
        "stream delivered once"
    );
    for (name, tracker, log) in [
        ("A", &a_tracker, &link.a_to_b),
        ("B", &b_tracker, &link.b_to_a),
    ] {
        let t = tracker.lock();
        // A pre-#5795 stand-in keeps one tracked ack-only NoOp in flight at
        // any instant (that is the chatter), so NoOps are exempt; every data
        // packet must have been acked.
        let noop_ids: std::collections::HashSet<u32> = log
            .iter()
            .filter(|(_, m)| matches!(m.payload, SymmetricMessagePayload::NoOp))
            .map(|(_, m)| m.packet_id)
            .collect();
        for id in 0..10_000u32 {
            assert!(
                noop_ids.contains(&id) || !t.contains_packet(id),
                "{name}: data packet {id} still in flight after settling"
            );
        }
    }
    for (name, log) in [("A", &link.a_to_b), ("B", &link.b_to_a)] {
        let mut per_id: std::collections::HashMap<u32, usize> = std::collections::HashMap::new();
        for (_, m) in log.iter().filter(|(_, m)| {
            !matches!(
                m.payload,
                SymmetricMessagePayload::Ping { .. } | SymmetricMessagePayload::Pong { .. }
            )
        }) {
            *per_id.entry(m.packet_id).or_default() += 1;
        }
        let worst = per_id.values().max().copied().unwrap_or(0);
        // 1 + MAX_PACKET_RETRANSMITS (12) sends means it was abandoned.
        assert!(
            worst < 13,
            "{name}: some packet was sent {worst} times, i.e. abandoned"
        );
    }
}

/// Gate ON (both peers at or above the floor), lossy both ways.
#[tokio::test(start_paused = true)]
async fn lossy_exchange_between_capable_peers_recovers_every_ack() {
    lossy_exchange(CAPABLE, CAPABLE, false).await;
}

/// Mixed versions, lossy: B behaves like a pre-#5795 peer (tracked ack-only
/// NoOps, a receipt for every packet, no duplicate re-ack). A sees B's version
/// as old, so it acks B's NoOps; B never ends up retransmitting them to the
/// abandon limit.
#[tokio::test(start_paused = true)]
async fn lossy_exchange_with_an_old_peer_stand_in() {
    lossy_exchange(CAPABLE, OLD, true).await;
}

/// The thread-local test API turns the receive-side gate on for connections
/// created while it is enabled, whatever version the remote reports.
#[tokio::test(start_paused = true)]
async fn force_noop_gate_api_applies_to_new_connections() {
    crate::config::SimulationForceNoopGate::enable();
    let forced = single(OLD);
    crate::config::SimulationForceNoopGate::disable();
    let normal = single(OLD);
    assert!(
        !forced.conn.ack_remote_noops,
        "forced: an old-version remote is treated as capable"
    );
    // Unless the whole run set the env override.
    if std::env::var("FREENET_TEST_FORCE_NOOP_GATE").as_deref() != Ok("1") {
        assert!(normal.conn.ack_remote_noops);
    }
}

// ---------------------------------------------------------------------------
// Review round 3 (#5803)
// ---------------------------------------------------------------------------

/// A legacy stream fragment is recorded for dedup BEFORE it is handed to its
/// reassembly task. If `recv()` is cancelled while that hand-off waits for
/// channel space, the fragment must not be lost: its retransmission would be
/// dropped as a duplicate. It stays parked and the next `recv()` delivers it.
#[tokio::test(start_paused = true)]
async fn legacy_fragment_survives_cancellation_during_a_blocked_handoff() {
    let mut e = single(CAPABLE);
    let stream_id = StreamId::next_transport_internal();
    assert!(!stream_id.is_caller_named(), "premise: legacy stream");
    // A full one-slot channel stands in for a backed-up recv_stream task.
    let (tx, mut rx) = mpsc::channel(1);
    tx.try_send((99u32, bytes::Bytes::from_static(b"filler")))
        .expect("fill");
    e.conn.inbound_streams.insert(stream_id, tx);

    let fragment = SymmetricMessagePayload::StreamFragment {
        stream_id,
        total_length_bytes: 1_000_000,
        fragment_number: 7,
        payload: bytes::Bytes::from_static(b"fragment-7"),
        metadata_bytes: None,
    };
    // The hand-off blocks on the full channel; cancel it (as the listener's
    // select does when an outbound message wins).
    let blocked = tokio::time::timeout(
        Duration::from_millis(10),
        e.conn.process_inbound(fragment, 0),
    )
    .await;
    assert!(
        blocked.is_err(),
        "premise: the hand-off was blocked and cancelled"
    );

    // The reassembly task catches up; the next recv() must finish the hand-off.
    assert_eq!(rx.recv().await.expect("filler").0, 99);
    assert!(e.pump(Duration::from_millis(10)).await.is_none());
    let delivered = rx
        .try_recv()
        .expect("the parked fragment must be delivered");
    assert_eq!(delivered.0, 7);
    assert_eq!(&delivered.1[..], b"fragment-7");
}

// ---------------------------------------------------------------------------
// Transport telemetry (redesign baseline)
// ---------------------------------------------------------------------------

/// A forced retransmission is counted: the connection's tracker counts the
/// RTO expiry, and the recv loop records the retransmission (asserted per
/// connection, not on the process-wide counters concurrent tests also move).
#[tokio::test(start_paused = true)]
async fn forced_retransmit_increments_loss_counters() {
    let mut e = single(CAPABLE);
    e.conn.send("needs-ack".to_string()).await.expect("send");
    let data_id = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("data packet sent")
        .packet_id;

    let start = tokio::time::Instant::now();
    let mut resent = false;
    while start.elapsed() < Duration::from_secs(3) && !resent {
        assert!(e.pump(Duration::from_millis(5)).await.is_none());
        resent = e.drain_sent().iter().any(|m| m.packet_id == data_id);
    }
    assert!(resent, "the unacked packet must be retransmitted");

    assert!(
        e.conn.remote_conn.sent_tracker.lock().rto_expiries() >= 1,
        "the connection's tracker must count the RTO expiry"
    );
    assert!(
        e.conn.telemetry_test_counts.retransmissions >= 1,
        "the retransmission must be recorded"
    );
    assert!(
        e.conn.telemetry_test_counts.retransmitted_bytes >= b"needs-ack".len() as u64,
        "the retransmitted packet's on-wire byte length ({}) must be at least the payload size ({})",
        e.conn.telemetry_test_counts.retransmitted_bytes,
        b"needs-ack".len(),
    );
}

/// After a ping/pong round trip an otherwise idle connection has a
/// non-zero per-connection SRTT (and min RTT) for the snapshot's
/// cross-connection distribution.
#[tokio::test(start_paused = true)]
async fn ping_pong_gives_connection_nonzero_srtt() {
    let mut e = single(CAPABLE);
    assert_eq!(
        e.conn.remote_conn.rolling_rtt_stats.gauge().read(),
        (None, None)
    );

    let seq = 4242;
    let sent_at = e.conn.time_source.now_nanos();
    e.conn.pending_pings.write().insert(seq, sent_at);
    tokio::time::advance(Duration::from_millis(40)).await;
    e.deliver(1, SymmetricMessagePayload::Pong { sequence: seq }, vec![])
        .await;
    e.deliver(2, short(b"after-pong"), vec![]).await;
    assert!(e.pump(Duration::from_millis(50)).await.is_some());

    let (srtt, min_rtt) = e.conn.remote_conn.rolling_rtt_stats.gauge().read();
    let srtt = srtt.expect("SRTT must be set after a ping/pong");
    let min_rtt = min_rtt.expect("min RTT must be set after a ping/pong");
    assert!(
        (40_000..60_000).contains(&srtt),
        "SRTT {srtt}us should reflect the 40 ms round trip"
    );
    assert_eq!(srtt, min_rtt, "one sample: SRTT == min RTT");
}

/// A data ACK publishes the sent-packet tracker's SRTT, which then takes
/// precedence over the keep-alive estimate.
#[tokio::test(start_paused = true)]
async fn data_ack_publishes_tracker_srtt() {
    let mut e = single(CAPABLE);
    e.conn.send("needs-ack".to_string()).await.expect("send");
    let data_id = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("data packet sent")
        .packet_id;
    tokio::time::advance(Duration::from_millis(30)).await;
    e.deliver(1, SymmetricMessagePayload::NoOp, vec![data_id])
        .await;
    e.deliver(2, short(b"after-ack"), vec![]).await;
    assert!(e.pump(Duration::from_millis(50)).await.is_some());

    let tracker_srtt = e
        .conn
        .remote_conn
        .sent_tracker
        .lock()
        .smoothed_rtt()
        .expect("the ack must give the tracker an SRTT");
    let (srtt, _) = e.conn.remote_conn.rolling_rtt_stats.gauge().read();
    assert_eq!(srtt, Some(tracker_srtt.as_micros() as u64));
    assert!(srtt.unwrap() >= 30_000);
}

/// Standalone ack-only NoOps are counted.
#[tokio::test(start_paused = true)]
async fn standalone_ack_noops_are_counted() {
    let mut e = single(CAPABLE);
    e.deliver(5, short(b"please-ack"), vec![]).await;
    assert!(e.pump(Duration::from_millis(10)).await.is_some());
    // Let the ack timer flush the receipt as a standalone NoOp.
    let start = tokio::time::Instant::now();
    let mut acked = false;
    while start.elapsed() < Duration::from_millis(500) && !acked {
        assert!(e.pump(Duration::from_millis(20)).await.is_none());
        acked = receipts_for(&e.drain_sent(), 5) > 0;
    }
    assert!(acked, "the receipt must be sent in a standalone NoOp");
    assert!(
        e.conn.telemetry_test_counts.standalone_ack_flushes >= 1,
        "the standalone ack-only NoOp must be recorded"
    );
}

/// When nothing arrives for the idle timeout, `recv` errors and the
/// connection reports that it closed on the idle timeout, so the node labels
/// the disconnect "timeout".
#[tokio::test(start_paused = true)]
async fn idle_timeout_is_reported_for_disconnect_reason() {
    let mut e = single(CAPABLE);
    assert!(!e.conn.closed_by_idle_timeout);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    let err = loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "idle timeout never fired"
        );
        match tokio::time::timeout(Duration::from_secs(1), e.conn.recv()).await {
            Ok(Ok(_)) => panic!("no message was delivered"),
            Ok(Err(err)) => break err,
            Err(_) => {
                // Keep the wire drained so keepalive sends never block.
                e.drain_sent();
            }
        }
    };
    assert!(
        matches!(err, TransportError::ConnectionClosed(_)),
        "{err:?}"
    );
    assert!(
        crate::transport::PeerConnectionApi::close_reason(&e.conn)
            == Some(crate::transport::CloseReason::IdleTimeout),
        "the idle-timeout exit must be flagged"
    );
}

/// End to end through `send_stream`: a streamed message whose fragments are
/// all acknowledged after the stream handed them to the socket is counted as
/// a fully acknowledged transfer once the recv loop processes the receipts.
#[tokio::test(start_paused = true)]
async fn streamed_transfer_counts_final_ack() {
    let mut e = single(CAPABLE);
    e.conn.send("s".repeat(20_000)).await.expect("send");
    // Let the spawned stream task hand every fragment to the socket and
    // register its final-ACK watch.
    let mut fragments = Vec::new();
    for _ in 0..50 {
        assert!(e.pump(Duration::from_millis(2)).await.is_none());
        fragments.extend(
            e.drain_sent()
                .into_iter()
                .filter(|m| matches!(m.payload, SymmetricMessagePayload::StreamFragment { .. }))
                .map(|m| m.packet_id),
        );
    }
    assert!(fragments.len() > 1, "a 20 KB message must be streamed");
    assert_eq!(e.conn.telemetry_test_counts.transfers_acked, 0);
    e.deliver(1, SymmetricMessagePayload::NoOp, fragments).await;
    e.deliver(2, short(b"after-acks"), vec![]).await;
    assert!(e.pump(Duration::from_millis(50)).await.is_some());
    assert_eq!(
        e.conn.telemetry_test_counts.transfers_acked, 1,
        "acknowledging every fragment must count one fully acknowledged transfer"
    );
}

/// The Abandon arm of the recv loop: a packet that is never acknowledged is
/// eventually abandoned, and the abandonment is counted.
#[tokio::test(start_paused = true)]
async fn never_acked_packet_is_abandoned_and_counted() {
    let mut e = single(CAPABLE);
    e.conn.send("never-acked".to_string()).await.expect("send");
    let data_id = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("data packet sent")
        .packet_id;
    let start = tokio::time::Instant::now();
    let mut next_ping = 1_000u32;
    while e
        .conn
        .remote_conn
        .sent_tracker
        .lock()
        .contains_packet(data_id)
    {
        assert!(
            start.elapsed() < Duration::from_secs(1_200),
            "the packet was never abandoned"
        );
        // Keep the connection alive (no ACK for our packet, so the backoff
        // still escalates) by delivering a remote Ping now and then.
        e.deliver(
            next_ping,
            SymmetricMessagePayload::Ping {
                sequence: next_ping as u64,
            },
            vec![],
        )
        .await;
        next_ping += 1;
        for _ in 0..10 {
            assert!(e.pump(Duration::from_secs(1)).await.is_none());
            e.drain_sent();
        }
    }
    assert_eq!(
        e.conn.telemetry_test_counts.abandoned, 1,
        "the recv loop's Abandon arm must record exactly one abandonment"
    );
}

/// An ACK batch that yields no RTT sample (Karn's rule: it acks only a
/// retransmitted packet) must not republish the old data-ACK SRTT as the
/// freshest value over a newer keep-alive SRTT.
#[tokio::test(start_paused = true)]
async fn retransmit_only_ack_does_not_republish_stale_srtt() {
    let mut e = single(CAPABLE);
    let first_data_id = |sent: Vec<SymmetricMessage>| {
        sent.into_iter()
            .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
            .expect("data packet sent")
            .packet_id
    };
    // 1. A fresh data ACK: ack SRTT ~30 ms.
    e.conn.send("first".to_string()).await.expect("send");
    let a = first_data_id(e.drain_sent());
    tokio::time::advance(Duration::from_millis(30)).await;
    e.deliver(1, SymmetricMessagePayload::NoOp, vec![a]).await;
    e.deliver(2, short(b"x"), vec![]).await;
    assert!(e.pump(Duration::from_millis(5)).await.is_some());
    // 2. A newer keep-alive sample: keep-alive SRTT ~80 ms, now the freshest.
    let seq = 77;
    let sent_at = e.conn.time_source.now_nanos();
    e.conn.pending_pings.write().insert(seq, sent_at);
    tokio::time::advance(Duration::from_millis(80)).await;
    e.deliver(3, SymmetricMessagePayload::Pong { sequence: seq }, vec![])
        .await;
    e.deliver(4, short(b"y"), vec![]).await;
    assert!(e.pump(Duration::from_millis(5)).await.is_some());
    let (keepalive_srtt, _) = e.conn.remote_conn.rolling_rtt_stats.gauge().read();
    let keepalive_srtt = keepalive_srtt.expect("keep-alive SRTT");
    assert!(keepalive_srtt >= 80_000, "{keepalive_srtt}");
    // 3. A packet that is retransmitted, then acked: no RTT sample.
    e.conn.send("second".to_string()).await.expect("send");
    let b = first_data_id(e.drain_sent());
    let start = tokio::time::Instant::now();
    let mut resent = false;
    while start.elapsed() < Duration::from_secs(3) && !resent {
        assert!(e.pump(Duration::from_millis(5)).await.is_none());
        resent = e.drain_sent().iter().any(|m| m.packet_id == b);
    }
    assert!(resent, "packet must be retransmitted");
    e.deliver(5, SymmetricMessagePayload::NoOp, vec![b]).await;
    e.deliver(6, short(b"z"), vec![]).await;
    assert!(e.pump(Duration::from_millis(5)).await.is_some());
    assert_eq!(
        e.conn.remote_conn.rolling_rtt_stats.gauge().read().0,
        Some(keepalive_srtt),
        "a sample-less ACK batch must not make the stale ack SRTT the freshest"
    );
}

// ---------------------------------------------------------------------------
// Inbound stream admission and accounting
// ---------------------------------------------------------------------------

fn fragment(
    stream_id: StreamId,
    total_length_bytes: u64,
    fragment_number: u32,
) -> SymmetricMessagePayload {
    fragment_with(
        stream_id,
        total_length_bytes,
        fragment_number,
        bytes::Bytes::from_static(b"fragment"),
    )
}

fn fragment_with(
    stream_id: StreamId,
    total_length_bytes: u64,
    fragment_number: u32,
    payload: bytes::Bytes,
) -> SymmetricMessagePayload {
    SymmetricMessagePayload::StreamFragment {
        stream_id,
        total_length_bytes,
        fragment_number,
        payload,
        metadata_bytes: None,
    }
}

impl<S: crate::transport::Socket, T: TimeSource> PeerConnection<S, T> {
    /// [`Self::admit_inbound_stream_locked`] with the budget locked here.
    fn admit_inbound_stream(
        &mut self,
        stream_id: StreamId,
        total_length_bytes: u64,
    ) -> std::result::Result<(), InboundStreamRejection> {
        let shared_budget = self.inbound_budget.clone();
        let mut budget = shared_budget.lock();
        self.admit_inbound_stream_locked(&mut budget, stream_id, total_length_bytes)
    }
}

/// Pin: both UDP admission paths (operations and legacy) hold ONE guard on
/// the shared budget from the `contains` test through `check` to `charge`.
/// The admission tests call the wrapper above, so they would still pass if
/// a path dropped the guard and locked again between check and charge,
/// which lets a QUIC path sharing the budget take the room in between.
#[test]
fn udp_admission_holds_one_budget_lock_from_check_to_charge() {
    use super::inbound_budget::pin;
    let source = include_str!("../peer_connection.rs");
    for (signature, what) in [
        ("fn process_operations_fragment(", "operations admission"),
        ("async fn process_inbound(", "legacy admission"),
    ] {
        let body = pin::fn_body(source, signature);
        let after = pin::assert_one_guard(
            &body,
            what,
            "let mut budget = shared_budget.lock();",
            &[
                "if budget.contains(InboundKey::Udp(stream_id))",
                "self.admit_inbound_stream_locked(&mut budget, stream_id, total_length_bytes)",
            ],
            "budget.charge(",
        );
        assert!(
            after
                .trim_start()
                .starts_with("InboundKey::Udp(stream_id),"),
            "{what}: the charge must be the UDP stream's"
        );
    }
}

/// What the connection's budget charges a stream declaring `declared` bytes.
fn cost(declared: u64) -> u64 {
    super::inbound_budget::ChargeOverhead::DEFAULT.cost(declared)
}

/// True if the connection holds no reassembly state at all for `stream_id`.
fn holds_no_state(e: &End, stream_id: StreamId) -> bool {
    !e.conn.streaming_handles.contains_key(&stream_id)
        && e.conn.streaming_registry.get(stream_id).is_none()
        && !e.conn.inbound_streams.contains_key(&stream_id)
        && e.conn.inbound_stream_futures.is_empty()
        && !e
            .conn
            .inbound_budget
            .lock()
            .contains(InboundKey::Udp(stream_id))
}

async fn feed(e: &mut End, payload: SymmetricMessagePayload) -> Option<Vec<u8>> {
    let queued_nanos = e.clock.now_nanos();
    e.conn
        .process_inbound(payload, queued_nanos)
        .await
        .expect("an inbound stream fragment must not fail the connection")
}

/// Let spawned reassembly tasks run to completion.
async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

/// A fragment declaring an invalid stream length is dropped before anything
/// is created for its stream, on either reassembly path.
#[tokio::test(start_paused = true)]
async fn fragment_declaring_an_invalid_length_creates_no_stream_state() {
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    for declared in [MAX_STREAM_TOTAL_BYTES + 1, 0, u64::MAX] {
        for stream_id in [StreamId::next_transport_internal(), StreamId::next()] {
            let mut e = single(CAPABLE);
            assert!(
                feed(&mut e, fragment(stream_id, declared, 1))
                    .await
                    .is_none()
            );
            assert!(
                holds_no_state(&e, stream_id),
                "declared {declared} on {stream_id:?}: no state may be created"
            );
        }
    }
}

/// A stream declaring exactly the cap is admitted on both paths and charged
/// its declared length.
#[tokio::test(start_paused = true)]
async fn fragment_declaring_the_maximum_length_is_admitted() {
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    let mut e = single(CAPABLE);
    let ops = StreamId::next();
    feed(&mut e, fragment(ops, MAX_STREAM_TOTAL_BYTES, 1)).await;
    let (handle, _) = e.conn.streaming_handles.get(&ops).expect("registered");
    assert_eq!(handle.total_bytes(), MAX_STREAM_TOTAL_BYTES);
    assert_eq!(handle.received_fragments(), 1);
    assert_eq!(
        e.conn.inbound_budget.charged_bytes(),
        cost(MAX_STREAM_TOTAL_BYTES)
    );

    let mut e = single(CAPABLE);
    let legacy = StreamId::next_transport_internal();
    feed(&mut e, fragment(legacy, MAX_STREAM_TOTAL_BYTES, 1)).await;
    assert!(e.conn.inbound_streams.contains_key(&legacy));
    assert!(
        !e.conn.streaming_handles.contains_key(&legacy),
        "a legacy stream is reassembled on one path only"
    );
    assert_eq!(e.conn.inbound_budget.stream_count(), 1);
    assert_eq!(
        e.conn.inbound_budget.charged_bytes(),
        cost(MAX_STREAM_TOTAL_BYTES)
    );
}

/// The UDP sweep ends a stream below its minimum progress rate with that
/// reason: never idle (a fragment every 4 s) but far under the floor for its
/// declared length, it is evicted as `EvictedBelowRate` soon after the grace
/// period, and a consumer holding it sees `BelowMinimumRate`, not
/// `Cancelled`.
#[tokio::test(start_paused = true)]
async fn the_sweep_ends_a_stream_below_its_floor_with_that_reason() {
    use super::streaming::{MAX_STREAM_TOTAL_BYTES, STREAM_PROGRESS_GRACE, StreamError};
    use crate::transport::metrics::InboundStreamOutcome as O;
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    feed(&mut e, fragment(id, MAX_STREAM_TOTAL_BYTES, 1)).await;
    let consumer = e.conn.streaming_registry.get(id).expect("registered");
    let start = tokio::time::Instant::now();
    let mut n = 1;
    while e.conn.inbound_outcomes[O::EvictedBelowRate as usize] == 0 {
        assert!(
            start.elapsed() <= STREAM_PROGRESS_GRACE + Duration::from_secs(10),
            "not evicted soon after the grace period"
        );
        tokio::time::advance(Duration::from_secs(4)).await;
        n += 1;
        feed(&mut e, fragment(id, MAX_STREAM_TOTAL_BYTES, n)).await;
        e.conn.sweep_inbound_streams();
    }
    assert!(start.elapsed() >= STREAM_PROGRESS_GRACE);
    assert_eq!(e.conn.inbound_outcomes[O::EvictedIdle as usize], 0);
    assert!(!e.conn.streaming_handles.contains_key(&id));
    assert!(e.conn.streaming_registry.get(id).is_none());
    assert_eq!(
        consumer.assemble().await,
        Err(StreamError::BelowMinimumRate)
    );
}

/// The floor's leniency on UDP, at literal rates so a stricter floor cannot
/// rescale them: the design's floor for a 32 MiB stream is 32 MiB / 8 h,
/// about 1,165 B/s. A stream at 1,223 B/s (1.05 times that) from admission
/// (full fragments, each within the consumer's gap), with its remainder sent
/// before its age limit, is never ended by the sweep and assembles whole;
/// one at 1,107 B/s (0.95 times) is ended below its floor about 600 s in.
#[tokio::test(start_paused = true)]
async fn an_honest_udp_stream_just_above_the_floor_completes() {
    use super::streaming::{StreamError, max_inbound_stream_age};
    use super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE;
    use crate::transport::metrics::InboundStreamOutcome as O;
    for (rate, completes) in [(1223.0f64, true), (1107.0, false)] {
        let mut e = single(CAPABLE);
        let id = StreamId::next();
        let total: u64 = 32 * 1024 * 1024;
        let fragments = total.div_ceil(FRAGMENT_PAYLOAD_SIZE as u64) as u32;
        let piece = |n: u32| {
            let left = total - u64::from(n - 1) * FRAGMENT_PAYLOAD_SIZE as u64;
            fragment_with(
                id,
                total,
                n,
                bytes::Bytes::from(vec![7u8; left.min(FRAGMENT_PAYLOAD_SIZE as u64) as usize]),
            )
        };
        let paced = max_inbound_stream_age(total) - Duration::from_secs(30);
        let start = tokio::time::Instant::now();
        feed(&mut e, piece(1)).await;
        let consumer = e.conn.streaming_registry.get(id).expect("registered");
        let mut n = 1;
        let mut ended_at = None;
        while start.elapsed() < paced {
            tokio::time::advance(Duration::from_millis(500)).await;
            let due = (rate * start.elapsed().as_secs_f64()) as u64;
            while u64::from(n) * (FRAGMENT_PAYLOAD_SIZE as u64) < due {
                n += 1;
                feed(&mut e, piece(n)).await;
            }
            e.conn.sweep_inbound_streams();
            if e.conn.inbound_outcomes[O::EvictedBelowRate as usize] > 0 {
                ended_at = Some(start.elapsed());
                break;
            }
        }
        assert_eq!(e.conn.inbound_outcomes[O::EvictedIdle as usize], 0);
        if completes {
            assert_eq!(ended_at, None, "rate {rate}");
            for n in n + 1..=fragments {
                feed(&mut e, piece(n)).await;
            }
            e.conn.sweep_inbound_streams();
            assert_eq!(e.conn.inbound_outcomes[O::EvictedBelowRate as usize], 0);
            assert_eq!(
                consumer.assemble().await.map(|d| d.len()),
                Ok(total as usize)
            );
        } else {
            let at = ended_at.expect("ended below the floor");
            assert!(
                at >= Duration::from_secs(580) && at <= Duration::from_secs(630),
                "{at:?}"
            );
            assert_eq!(
                consumer.assemble().await,
                Err(StreamError::BelowMinimumRate)
            );
        }
    }
}

/// A refused stream stays refused: a later fragment declaring a valid length
/// creates no state, since its earlier fragments were already dropped.
#[tokio::test(start_paused = true)]
async fn a_refused_stream_stays_refused() {
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    for stream_id in [StreamId::next_transport_internal(), StreamId::next()] {
        let mut e = single(CAPABLE);
        feed(&mut e, fragment(stream_id, MAX_STREAM_TOTAL_BYTES + 1, 1)).await;
        feed(&mut e, fragment(stream_id, 5_000, 2)).await;
        assert!(holds_no_state(&e, stream_id));
    }
}

/// A stream whose handle is gone but whose buffer a consumer still holds
/// keeps its charge, and its later fragments neither recreate state nor
/// slip past the allowance.
#[tokio::test(start_paused = true)]
async fn a_released_handle_cannot_restart_its_stream() {
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    feed(&mut e, fragment(id, 50_000, 1)).await;
    let consumer = e.conn.streaming_registry.get(id).expect("registered");
    // As the idle sweep does.
    e.conn.streaming_handles.remove(&id);
    e.conn.streaming_registry.remove(id);

    feed(&mut e, fragment(id, 50_000, 2)).await;
    assert!(!e.conn.streaming_handles.contains_key(&id));
    assert!(e.conn.streaming_registry.get(id).is_none());
    assert_eq!(e.conn.inbound_budget.stream_count(), 1);
    assert_eq!(e.conn.inbound_budget.charged_bytes(), cost(50_000));
    drop(consumer);
}

/// A charge is released only when every holder of the stream's reassembly
/// state has let go: for an operations stream, the handle map, the registry
/// and any consumer clone; for a legacy stream, its reassembly task.
#[tokio::test(start_paused = true)]
async fn charges_are_released_only_when_all_reassembly_state_is_gone() {
    let mut e = single(CAPABLE);

    let ops = StreamId::next();
    feed(&mut e, fragment(ops, 50_000, 1)).await;
    let consumer = e.conn.streaming_registry.get(ops).expect("registered");
    e.conn.streaming_handles.remove(&ops);
    e.conn.streaming_registry.remove(ops);
    e.conn.sweep_inbound_streams();
    assert_eq!(
        e.conn.inbound_budget.charged_bytes(),
        cost(50_000),
        "a consumer clone still holds the buffer"
    );
    drop(consumer);
    e.conn.sweep_inbound_streams();
    assert_eq!(e.conn.inbound_budget.charged_bytes(), 0);

    let legacy = StreamId::next_transport_internal();
    feed(&mut e, fragment(legacy, 50_000, 1)).await;
    // Dropping the map entry alone does not release it while the task runs.
    let sender = e
        .conn
        .inbound_streams
        .remove(&legacy)
        .expect("legacy state");
    settle().await;
    e.conn.sweep_inbound_streams();
    assert_eq!(
        e.conn.inbound_budget.charged_bytes(),
        cost(50_000),
        "the reassembly task is still alive"
    );
    drop(sender);
    settle().await;
    e.conn.sweep_inbound_streams();
    assert_eq!(
        e.conn.inbound_budget.charged_bytes(),
        cost(50_000),
        "the task's output has not been taken by recv() yet"
    );
    // recv() takes the ended task's output, releasing the charge.
    assert!(e.pump(Duration::from_millis(10)).await.is_none());
    assert_eq!(e.conn.inbound_budget.charged_bytes(), 0);
    assert_eq!(e.conn.inbound_budget.stream_count(), 0);
}

/// The bytes held per connection are bounded: beside one maximum-size
/// stream there is room for ordinary streams up to the headroom, and no
/// more, while the admitted ones keep receiving.
#[tokio::test(start_paused = true)]
async fn inbound_stream_bytes_are_bounded_per_connection() {
    use super::streaming::{MAX_INBOUND_STREAM_BYTES_PER_CONNECTION, MAX_STREAM_TOTAL_BYTES};
    let headroom = 16 * 1024 * 1024;
    assert_eq!(
        MAX_INBOUND_STREAM_BYTES_PER_CONNECTION,
        cost(MAX_STREAM_TOTAL_BYTES) + headroom,
        "premise"
    );
    let mut e = single(CAPABLE);
    let first = StreamId::next();
    feed(&mut e, fragment(first, MAX_STREAM_TOTAL_BYTES, 1)).await;
    // Ordinary streams fit beside it, up to the headroom.
    let small = 1024 * 1024;
    let fit = headroom / cost(small);
    for i in 0..fit {
        let id = if i % 2 == 0 {
            StreamId::next()
        } else {
            StreamId::next_transport_internal()
        };
        feed(&mut e, fragment(id, small, 1)).await;
        assert!(
            e.conn.inbound_budget.lock().contains(InboundKey::Udp(id)),
            "stream {i} of {fit}"
        );
    }

    for over in [StreamId::next(), StreamId::next_transport_internal()] {
        feed(&mut e, fragment(over, small, 1)).await;
        assert!(holds_no_state_but_others(&e, over));
    }

    feed(&mut e, fragment(first, MAX_STREAM_TOTAL_BYTES, 2)).await;
    let (handle, _) = e.conn.streaming_handles.get(&first).unwrap();
    assert_eq!(handle.received_fragments(), 2);
}

fn holds_no_state_but_others(e: &End, stream_id: StreamId) -> bool {
    !e.conn.streaming_handles.contains_key(&stream_id)
        && e.conn.streaming_registry.get(stream_id).is_none()
        && !e.conn.inbound_streams.contains_key(&stream_id)
        && !e
            .conn
            .inbound_budget
            .lock()
            .contains(InboundKey::Udp(stream_id))
}

/// The number of streams per connection is bounded, so many small streams
/// cannot accumulate per-stream state without limit.
#[tokio::test(start_paused = true)]
async fn inbound_stream_count_is_bounded_per_connection() {
    use super::streaming::MAX_INBOUND_STREAMS_PER_CONNECTION;
    let mut e = single(CAPABLE);
    for _ in 0..MAX_INBOUND_STREAMS_PER_CONNECTION {
        let id = StreamId::next();
        feed(&mut e, fragment(id, 10_000, 1)).await;
        assert!(e.conn.streaming_handles.contains_key(&id));
    }
    let over = StreamId::next();
    feed(&mut e, fragment(over, 10_000, 1)).await;
    assert!(holds_no_state_but_others(&e, over));
    assert_eq!(
        e.conn.inbound_budget.stream_count(),
        MAX_INBOUND_STREAMS_PER_CONNECTION
    );
}

/// The connection's budget handle is the one a QUIC path to the same peer
/// charges (`QuicPath::with_budget`): a QUIC charge refuses a UDP stream
/// that no longer fits, and once its state is gone the room is the UDP
/// side's again. Charges are keyed by path, so the same numeric id held on
/// both is two charges, and releasing one leaves the other.
#[tokio::test(start_paused = true)]
async fn a_quic_charge_on_the_shared_budget_refuses_a_udp_stream() {
    use super::inbound_budget::{LegacyStreamToken, Liveness};
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    use crate::transport::metrics::InboundStreamOutcome as O;
    const AGE: Duration = Duration::from_secs(3600);
    let mut e = single(CAPABLE);
    let shared = e.conn.inbound_budget();

    // A maximum-size QUIC stream leaves less room than another one costs.
    let quic_token = LegacyStreamToken::new();
    let (on_quic, refused) = (StreamId::next(), StreamId::next());
    shared.lock().charge(
        InboundKey::Quic(on_quic),
        MAX_STREAM_TOTAL_BYTES,
        0,
        AGE,
        Liveness::Task(Arc::downgrade(&quic_token)),
    );
    feed(&mut e, fragment(refused, MAX_STREAM_TOTAL_BYTES, 1)).await;
    assert!(holds_no_state(&e, refused), "refused by the QUIC charge");
    assert_eq!(
        e.conn.inbound_outcomes[O::RefusedConnectionBytes as usize],
        1
    );
    assert!(
        shared.lock().contains(InboundKey::Quic(on_quic)),
        "untouched"
    );

    // Once the QUIC stream's state is gone, the UDP side has the room.
    drop(quic_token);
    let id = StreamId::next();
    feed(&mut e, fragment(id, MAX_STREAM_TOTAL_BYTES, 1)).await;
    assert!(e.conn.streaming_handles.contains_key(&id), "admitted");
    assert_eq!(
        e.conn.inbound_budget.stream_count(),
        1,
        "QUIC charge released"
    );

    // The same id on the QUIC side is a second charge, released alone.
    let quic_token = LegacyStreamToken::new();
    {
        let mut budget = shared.lock();
        assert_eq!(
            budget.check(1_000, super::inbound_budget::Releaser::Udp),
            Ok(())
        );
        budget.charge(
            InboundKey::Quic(id),
            1_000,
            0,
            AGE,
            Liveness::Task(Arc::downgrade(&quic_token)),
        );
        assert_eq!(budget.stream_count(), 2);
    }
    drop(quic_token);
    assert!(shared.lock().release_if_gone(InboundKey::Quic(id)));
    assert!(shared.lock().contains(InboundKey::Udp(id)));
    assert_eq!(
        e.conn.inbound_budget.charged_bytes(),
        cost(MAX_STREAM_TOTAL_BYTES)
    );
    feed(&mut e, fragment(id, MAX_STREAM_TOTAL_BYTES, 2)).await;
    let (handle, _) = e.conn.streaming_handles.get(&id).unwrap();
    assert_eq!(handle.received_fragments(), 2, "the UDP stream carries on");
}

/// A UDP stream whose id a QUIC stream of the same peer holds is refused on
/// either reassembly path, whatever length it declares. It is counted once and
/// stays refused, and the QUIC charge is left alone.
#[tokio::test(start_paused = true)]
async fn a_udp_stream_whose_id_a_quic_stream_holds_is_refused() {
    use super::inbound_budget::{LegacyStreamToken, Liveness};
    use crate::transport::metrics::InboundStreamOutcome as O;
    for id in [StreamId::next(), StreamId::next_transport_internal()] {
        for declared in [50_000, 0] {
            let mut e = single(CAPABLE);
            let shared = e.conn.inbound_budget();
            let token = LegacyStreamToken::new();
            shared.lock().charge(
                InboundKey::Quic(id),
                1_000,
                0,
                Duration::from_secs(3600),
                Liveness::Task(Arc::downgrade(&token)),
            );
            for number in [1, 2] {
                feed(&mut e, fragment(id, declared, number)).await;
                assert!(holds_no_state(&e, id), "{id} fragment {number}");
            }
            assert_eq!(
                e.conn.inbound_outcomes[O::StreamIdOnBothPaths as usize],
                1,
                "counted once per stream"
            );
            assert_eq!(e.conn.inbound_outcomes[O::RefusedInvalidLength as usize], 0);
            assert!(shared.lock().contains(InboundKey::Quic(id)));
            assert_eq!(e.conn.inbound_budget.charged_bytes(), cost(1_000));

            // Its first fragments are gone, so it does not start part way
            // through once the QUIC stream lets go of the id.
            drop(token);
            e.conn.sweep_inbound_streams();
            assert_eq!(e.conn.inbound_budget.stream_count(), 0);
            feed(&mut e, fragment(id, 50_000, 3)).await;
            assert!(holds_no_state(&e, id), "stays refused");
        }
    }
}

/// UDP admission under pressure releases the gone charges it needs room
/// from, its own included (`Releaser::Udp` at the admission check): a gone
/// UDP charge that no sweep has released yet does not refuse a new stream.
#[tokio::test(start_paused = true)]
async fn udp_admission_releases_its_own_gone_charges_for_room() {
    use super::inbound_budget::{LegacyStreamToken, Liveness};
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    let mut e = single(CAPABLE);
    let shared = e.conn.inbound_budget();
    let gone = StreamId::next();
    let token = LegacyStreamToken::new();
    shared.lock().charge(
        InboundKey::Udp(gone),
        MAX_STREAM_TOTAL_BYTES,
        0,
        Duration::from_secs(3600),
        Liveness::Task(Arc::downgrade(&token)),
    );
    drop(token);
    let id = StreamId::next();
    feed(&mut e, fragment(id, MAX_STREAM_TOTAL_BYTES, 1)).await;
    assert!(e.conn.streaming_handles.contains_key(&id), "admitted");
    assert!(!shared.lock().contains(InboundKey::Udp(gone)), "released");
}

/// The UDP sweep releases a gone QUIC charge on its own, with no later
/// admission on either path: otherwise a QUIC path that stopped needing
/// room (or is gone) would hold UDP's room until the next refusal.
#[tokio::test(start_paused = true)]
async fn the_udp_sweep_releases_a_gone_quic_charge() {
    use super::inbound_budget::{LegacyStreamToken, Liveness};
    let mut e = single(CAPABLE);
    let shared = e.conn.inbound_budget();
    let id = StreamId::next();
    let token = LegacyStreamToken::new();
    shared.lock().charge(
        InboundKey::Quic(id),
        1_000,
        0,
        Duration::from_secs(3600),
        Liveness::Task(Arc::downgrade(&token)),
    );
    e.conn.sweep_inbound_streams();
    assert!(shared.lock().contains(InboundKey::Quic(id)), "still held");
    drop(token);
    e.conn.sweep_inbound_streams();
    assert_eq!(
        e.conn.inbound_budget.stream_count(),
        0,
        "released by the sweep"
    );
}

/// A stream that keeps receiving data is still evicted at the absolute age
/// limit, and a stream that stops receiving is evicted when idle, on either
/// path; their charges are released once the state is gone.
#[tokio::test(start_paused = true)]
async fn inbound_streams_are_evicted_when_idle_or_too_old() {
    use super::streaming::{STREAM_INACTIVITY_TIMEOUT, max_inbound_stream_age};
    let mut e = single(CAPABLE);
    // `busy` arrives at ~28 KiB/s, too slow to finish within its age limit
    // (its length at 32 KiB/s); its progress keeps it from idling out.
    let total = 10 * 1024 * 1024u64;
    let age_limit = max_inbound_stream_age(total);
    let full = bytes::Bytes::from(vec![5u8; super::MAX_DATA_SIZE]);
    let per_step = 28 * 1024 * 5 / super::MAX_DATA_SIZE;
    let busy = StreamId::next();
    let quiet = StreamId::next_transport_internal();
    feed(&mut e, fragment(busy, total, 1)).await;
    feed(&mut e, fragment(quiet, total, 1)).await;

    let step = STREAM_INACTIVITY_TIMEOUT;
    let mut elapsed = Duration::ZERO;
    let mut fragment_number = 1;
    let mut quiet_evicted_at = None;
    while e.conn.streaming_handles.contains_key(&busy) {
        tokio::time::advance(step).await;
        elapsed += step;
        for _ in 0..per_step {
            fragment_number += 1;
            feed(
                &mut e,
                fragment_with(busy, total, fragment_number, full.clone()),
            )
            .await;
        }
        e.conn.sweep_inbound_streams();
        if quiet_evicted_at.is_none() && !e.conn.inbound_streams.contains_key(&quiet) {
            quiet_evicted_at = Some(elapsed);
        }
        assert!(elapsed <= age_limit + 2 * step, "never evicted");
    }
    assert!(
        elapsed > age_limit,
        "progress keeps it until the age limit, evicted at {elapsed:?}"
    );
    let quiet_at = quiet_evicted_at.expect("the idle legacy stream is evicted");
    assert!(quiet_at <= STREAM_INACTIVITY_TIMEOUT * 6 + 2 * step);

    settle().await;
    // Take the evicted legacy task's output (as recv() does; recv() itself
    // would hit the connection idle timeout after this much quiet), which
    // releases its token.
    let (result, token) = e
        .conn
        .inbound_stream_futures
        .next()
        .await
        .expect("the evicted task ended")
        .expect("task did not panic");
    assert_eq!(result.err(), Some(quiet), "ended without a message");
    drop(token);
    e.conn.sweep_inbound_streams();
    assert_eq!(e.conn.inbound_budget.stream_count(), 0);
    assert_eq!(e.conn.inbound_budget.charged_bytes(), 0);
}

/// A large stream arriving slowly but steadily (about 70 KB/s, a slow
/// residential uplink) is not evicted: its age limit scales with its length.
#[tokio::test(start_paused = true)]
async fn a_slow_steady_stream_completes() {
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    let f = super::MAX_DATA_SIZE;
    let total: usize = 50 * 1024 * 1024;
    let fragments = total.div_ceil(f);
    let per_second = 70_000 / f;
    let full = bytes::Bytes::from(vec![7u8; f]);
    let mut consumer = None;
    let mut next = 1usize;
    let mut elapsed = Duration::ZERO;
    while next <= fragments {
        for _ in 0..per_second {
            if next > fragments {
                break;
            }
            let len = if next == fragments {
                total - (fragments - 1) * f
            } else {
                f
            };
            feed(
                &mut e,
                fragment_with(id, total as u64, next as u32, full.slice(..len)),
            )
            .await;
            if consumer.is_none() {
                consumer = e.conn.streaming_registry.get(id);
            }
            next += 1;
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        elapsed += Duration::from_secs(1);
        if elapsed.as_secs() % 5 == 0 {
            e.conn.sweep_inbound_streams();
        }
        if next <= fragments {
            assert!(
                e.conn.streaming_handles.contains_key(&id),
                "evicted after {elapsed:?} at fragment {next} of {fragments}"
            );
        }
    }
    assert!(
        elapsed > Duration::from_secs(700),
        "premise: slower than the old fixed age limit"
    );
    let consumer = consumer.expect("registered");
    assert!(consumer.is_complete());
    assert_eq!(consumer.received_bytes(), total as u64);
}

/// One-byte fragments cannot make a stream look complete: it completes only
/// once its full declared length has arrived.
#[tokio::test(start_paused = true)]
async fn short_fragments_do_not_complete_a_stream() {
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    let total = 3_000u64;
    let max_fragment = total.div_ceil(super::MAX_DATA_SIZE as u64) as u32 + 1;
    for n in 1..=max_fragment {
        feed(
            &mut e,
            fragment_with(id, total, n, bytes::Bytes::from_static(b"x")),
        )
        .await;
    }
    let (handle, _) = e.conn.streaming_handles.get(&id).unwrap();
    assert!(!handle.is_complete());
    assert!(handle.try_assemble().is_none());
    assert_eq!(handle.received_bytes(), u64::from(max_fragment));
}

/// Refusal warnings are rate-limited per connection however many distinct
/// streams are refused.
#[tokio::test(start_paused = true)]
async fn refusals_are_logged_at_a_bounded_rate() {
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    let mut e = single(CAPABLE);
    for _ in 0..500 {
        feed(
            &mut e,
            fragment(
                StreamId::next_transport_internal(),
                MAX_STREAM_TOTAL_BYTES + 1,
                1,
            ),
        )
        .await;
    }
    assert_eq!(e.conn.refusal_log.suppressed, 499);
    tokio::time::advance(REFUSAL_WARN_INTERVAL).await;
    feed(
        &mut e,
        fragment(
            StreamId::next_transport_internal(),
            MAX_STREAM_TOTAL_BYTES + 1,
            1,
        ),
    )
    .await;
    assert_eq!(
        e.conn.refusal_log.suppressed, 0,
        "warned again, counter reset"
    );
}

/// Once an operations stream has all its bytes, the connection drops its own
/// references, so the stream's charge is released as soon as its consumers
/// let go, without waiting for the idle sweep. Holds in production and under
/// the simulation idle-timeout accommodation alike.
#[tokio::test(start_paused = true)]
async fn a_completed_stream_is_released_when_its_consumers_are() {
    /// Restores production behaviour even if an assertion below panics.
    struct ResetSimulationIdleTimeout;
    impl Drop for ResetSimulationIdleTimeout {
        fn drop(&mut self) {
            crate::config::SimulationIdleTimeout::disable();
        }
    }
    let _reset = ResetSimulationIdleTimeout;
    for simulation in [false, true] {
        if simulation {
            crate::config::SimulationIdleTimeout::enable();
        } else {
            crate::config::SimulationIdleTimeout::disable();
        }
        let mut e = single(CAPABLE);
        let id = StreamId::next();
        let f = super::MAX_DATA_SIZE;
        let total = (2 * f) as u64;
        let full = bytes::Bytes::from(vec![3u8; f]);
        feed(&mut e, fragment_with(id, total, 1, full.clone())).await;
        let consumer = e.conn.streaming_registry.get(id).expect("registered");
        feed(&mut e, fragment_with(id, total, 2, full)).await;

        assert!(consumer.is_complete());
        assert!(
            !e.conn.streaming_handles.contains_key(&id),
            "sim={simulation}"
        );
        assert!(
            e.conn.streaming_registry.get(id).is_none(),
            "sim={simulation}"
        );
        assert_eq!(
            e.conn.inbound_budget.charged_bytes(),
            cost(total),
            "consumer holds it"
        );
        drop(consumer);
        e.conn.sweep_inbound_streams();
        assert_eq!(e.conn.inbound_budget.stream_count(), 0, "sim={simulation}");
    }
}

/// A late retransmission of a stream that completed and was released does
/// not start it again, on either path.
#[tokio::test(start_paused = true)]
async fn a_retransmission_does_not_restart_a_completed_stream() {
    let mut e = single(CAPABLE);
    let one = bytes::Bytes::from_static(b"complete");
    let ops = StreamId::next();
    feed(&mut e, fragment_with(ops, one.len() as u64, 1, one.clone())).await;
    e.conn.sweep_inbound_streams();
    assert_eq!(e.conn.inbound_budget.stream_count(), 0, "released");
    feed(&mut e, fragment_with(ops, one.len() as u64, 1, one.clone())).await;
    assert!(holds_no_state(&e, ops), "not started again");

    let legacy = StreamId::next_transport_internal();
    assert!(
        feed(
            &mut e,
            fragment_with(legacy, one.len() as u64, 1, one.clone())
        )
        .await
        .is_some()
    );
    assert!(
        feed(&mut e, fragment_with(legacy, one.len() as u64, 1, one))
            .await
            .is_none(),
        "not delivered twice"
    );
    assert!(holds_no_state(&e, legacy));
}

/// A stream released without completing (here, evicted when idle) is
/// admitted again if its id reappears.
#[tokio::test(start_paused = true)]
async fn an_evicted_stream_id_can_be_admitted_again() {
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    feed(&mut e, fragment(id, 50_000, 1)).await;
    tokio::time::advance(super::streaming_handle_idle_timeout() * 2).await;
    e.conn.sweep_inbound_streams();
    e.conn.sweep_inbound_streams();
    assert_eq!(
        e.conn.inbound_budget.stream_count(),
        0,
        "evicted and released"
    );

    feed(&mut e, fragment(id, 50_000, 1)).await;
    assert!(e.conn.streaming_handles.contains_key(&id));
    assert_eq!(e.conn.inbound_budget.charged_bytes(), cost(50_000));
}

/// An outbound stream refused for its length does not end the connection:
/// `recv()` observes the stream's result and carries on.
#[tokio::test(start_paused = true)]
async fn an_outbound_stream_refused_for_length_keeps_the_connection() {
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    let mut e = single(CAPABLE);
    e.conn
        .send(vec![0u8; MAX_STREAM_TOTAL_BYTES as usize])
        .await
        .expect("send hands the stream off");
    assert_eq!(
        e.conn.outbound_stream_futures.len(),
        1,
        "premise: a stream task"
    );
    // `pump` panics if `recv()` returns an error.
    assert!(e.pump(Duration::from_millis(200)).await.is_none());
    assert!(
        e.conn.outbound_stream_futures.is_empty(),
        "recv() observed the refused stream's result"
    );
    // The connection still works.
    e.deliver(1, short(b"after"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_millis(200)).await.as_deref(),
        Some(&b"after"[..])
    );
}

/// Senders before the empty-fragment fix (still allowed to connect) left
/// fragment #1 empty when its embedded metadata used the whole packet, and
/// sent the payload from fragment #2 on. Replays that fragmenting: the
/// metadata is dispatched and the stream completes intact.
#[tokio::test(start_paused = true)]
async fn a_stream_from_an_older_sender_with_an_empty_first_fragment_completes() {
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    let f = super::MAX_DATA_SIZE;
    let data: Vec<u8> = (0..(3 * f + 100)).map(|i| i as u8).collect();
    let total = data.len() as u64;
    // The old sender: capacity of fragment #1 = MAX_DATA_SIZE - (1 + 8 + meta)
    // saturating to 0, then `1 + ceil(len / MAX_DATA_SIZE)` fragments.
    let metadata = bytes::Bytes::from(vec![0xAB; f - 9]);
    let first = SymmetricMessagePayload::StreamFragment {
        stream_id: id,
        total_length_bytes: total,
        fragment_number: 1,
        payload: bytes::Bytes::new(),
        metadata_bytes: Some(metadata.clone()),
    };
    assert_eq!(
        feed(&mut e, first).await.as_deref(),
        Some(&metadata[..]),
        "the embedded metadata is dispatched"
    );
    let consumer = e.conn.streaming_registry.get(id).expect("admitted");
    for (i, chunk) in data.chunks(f).enumerate() {
        feed(
            &mut e,
            fragment_with(
                id,
                total,
                i as u32 + 2,
                bytes::Bytes::copy_from_slice(chunk),
            ),
        )
        .await;
    }
    assert!(consumer.is_complete());
    assert_eq!(consumer.try_assemble().expect("complete"), data);
}

/// Refusals held back by the warning rate limit are reported on the next
/// sweep after the interval even if no further refusal arrives.
#[tokio::test(start_paused = true)]
async fn suppressed_refusals_are_flushed_without_a_further_refusal() {
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    let mut e = single(CAPABLE);
    for _ in 0..3 {
        feed(
            &mut e,
            fragment(
                StreamId::next_transport_internal(),
                MAX_STREAM_TOTAL_BYTES + 1,
                1,
            ),
        )
        .await;
    }
    assert_eq!(e.conn.refusal_log.suppressed, 2);
    e.conn.sweep_inbound_streams();
    assert_eq!(e.conn.refusal_log.suppressed, 2, "not due yet");
    tokio::time::advance(REFUSAL_WARN_INTERVAL).await;
    e.conn.sweep_inbound_streams();
    assert_eq!(e.conn.refusal_log.suppressed, 0, "flushed by the sweep");
}

/// Each refusal reason has its own counter, incremented exactly once per
/// refused stream (per-connection counts, which no other test can touch):
/// later fragments of a refused stream are dropped as previously refused,
/// not counted again, whatever they declare.
#[tokio::test(start_paused = true)]
async fn refusals_are_counted_once_per_reason() {
    use super::streaming::{MAX_INBOUND_STREAMS_PER_CONNECTION, MAX_STREAM_TOTAL_BYTES};
    use crate::transport::metrics::InboundStreamOutcome as O;
    let mut e = single(CAPABLE);
    let too_long = StreamId::next_transport_internal();
    feed(&mut e, fragment(too_long, MAX_STREAM_TOTAL_BYTES + 1, 1)).await;
    feed(&mut e, fragment(StreamId::next_transport_internal(), 0, 1)).await;
    feed(
        &mut e,
        fragment(StreamId::next(), MAX_STREAM_TOTAL_BYTES, 1),
    )
    .await;
    let over_bytes = StreamId::next();
    feed(&mut e, fragment(over_bytes, MAX_STREAM_TOTAL_BYTES, 1)).await;
    let mut f = single(CAPABLE);
    for _ in 0..MAX_INBOUND_STREAMS_PER_CONNECTION {
        feed(&mut f, fragment(StreamId::next(), 1_000, 1)).await;
    }
    let over_count = StreamId::next();
    feed(&mut f, fragment(over_count, 1_000, 1)).await;

    // Further fragments of each refused stream, now declaring a valid length.
    for (end, id) in [(0, too_long), (0, over_bytes), (1, over_count)] {
        let end = if end == 0 { &mut e } else { &mut f };
        assert_eq!(
            end.conn.admit_inbound_stream(id, 1_000),
            Err(InboundStreamRejection::PreviouslyRefused)
        );
        feed(end, fragment(id, 1_000, 2)).await;
        assert!(holds_no_state_but_others(end, id));
    }

    let mut expected = [0u64; O::COUNT];
    expected[O::RefusedInvalidLength as usize] = 2;
    expected[O::RefusedConnectionBytes as usize] = 1;
    assert_eq!(e.conn.inbound_outcomes, expected);
    let mut expected = [0u64; O::COUNT];
    expected[O::RefusedConnectionStreams as usize] = 1;
    assert_eq!(f.conn.inbound_outcomes, expected);
}

/// A stream is charged an overhead for every fragment its declared length
/// allows, so filling each of them with a one-byte payload (the most real
/// memory per payload byte) stays within what was charged.
#[tokio::test(start_paused = true)]
async fn every_fragment_a_stream_may_hold_is_charged() {
    use super::inbound_budget::ChargeOverhead;
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    let f = super::MAX_DATA_SIZE as u64;
    let total = 100 * f;
    let fragments = total.div_ceil(f) + 1;
    let overhead = ChargeOverhead::DEFAULT;
    assert!(overhead.per_fragment > 0, "premise");
    for n in 1..=fragments as u32 {
        feed(
            &mut e,
            fragment_with(id, total, n, bytes::Bytes::from_static(b"x")),
        )
        .await;
    }
    let (handle, _) = e.conn.streaming_handles.get(&id).expect("admitted");
    assert_eq!(handle.received_fragments() as u64, fragments);
    let charged = e.conn.inbound_budget.charged_bytes();
    assert_eq!(charged, cost(total));
    assert!(
        charged >= total + overhead.per_stream + fragments * overhead.per_fragment,
        "{charged}"
    );
}

/// The completed-stream memory is bounded: after more completions than it
/// holds, the oldest id is forgotten (and may start a stream again) while the
/// newest is still refused.
#[tokio::test(start_paused = true)]
async fn the_completed_stream_memory_is_bounded() {
    let mut e = single(CAPABLE);
    let one = bytes::Bytes::from_static(b"complete");
    let len = one.len() as u64;
    let ids: Vec<StreamId> = (0..COMPLETED_STREAM_MEMORY.get() + 1)
        .map(|_| StreamId::next())
        .collect();
    for id in &ids {
        feed(&mut e, fragment_with(*id, len, 1, one.clone())).await;
    }
    e.conn.sweep_inbound_streams();
    assert_eq!(e.conn.inbound_budget.stream_count(), 0, "all released");
    let (oldest, newest) = (ids[0], *ids.last().unwrap());
    assert_eq!(e.conn.admit_inbound_stream(oldest, len), Ok(()));
    assert_eq!(
        e.conn.admit_inbound_stream(newest, len),
        Err(InboundStreamRejection::AlreadyCompleted)
    );
    // The second id is still remembered: only one was evicted.
    assert_eq!(
        e.conn.admit_inbound_stream(ids[1], len),
        Err(InboundStreamRejection::AlreadyCompleted)
    );
}

/// A legacy stream reassembled by its task is remembered once `recv()` takes
/// its message, so a late retransmission does not start it again.
#[tokio::test(start_paused = true)]
async fn a_legacy_stream_completed_by_its_task_is_remembered() {
    let mut e = single(CAPABLE);
    let id = StreamId::next_transport_internal();
    let f = super::MAX_DATA_SIZE;
    let data: Vec<u8> = (0..(2 * f)).map(|i| i as u8).collect();
    let total = data.len() as u64;
    for (i, chunk) in data.chunks(f).enumerate() {
        feed(
            &mut e,
            fragment_with(
                id,
                total,
                i as u32 + 1,
                bytes::Bytes::copy_from_slice(chunk),
            ),
        )
        .await;
    }
    assert_eq!(
        e.pump(Duration::from_millis(10)).await.as_deref(),
        Some(&data[..])
    );
    assert!(holds_no_state(&e, id));
    assert_eq!(
        e.conn.admit_inbound_stream(id, total),
        Err(InboundStreamRejection::AlreadyCompleted)
    );
    feed(
        &mut e,
        fragment_with(id, total, 1, bytes::Bytes::copy_from_slice(&data[..f])),
    )
    .await;
    assert!(holds_no_state(&e, id), "not started again");
}

/// Allocates stream ids on this thread as thread `idx` would, and resets the
/// counter to this thread's own block when dropped, also when the test
/// panics (the thread stays in block mode; libtest threads end with the test).
struct ResetStreamCounter;

impl ResetStreamCounter {
    fn as_thread(idx: u64) -> Self {
        StreamId::reset_counter_as_thread(idx);
        Self
    }
}

impl Drop for ResetStreamCounter {
    fn drop(&mut self) {
        StreamId::reset_counter();
    }
}

/// #6143, the sender's side: an oversized message sent on UDP from a thread
/// whose index is past 21,475 goes out as fragments of a transport-internal
/// stream, without the caller-named bit. Before the fix every such fragment
/// carried the bit, so the receiver parked the message as an operations
/// stream nobody claims.
#[tokio::test(start_paused = true)]
async fn an_oversized_send_from_a_long_running_thread_is_not_caller_named() {
    let mut e = single(CAPABLE);
    let sent = {
        let _reset = ResetStreamCounter::as_thread(24_160);
        e.conn.send_serialized(vec![7u8; 4000]).await
    };
    sent.unwrap();
    let mut ids = Vec::new();
    for _ in 0..50 {
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
        for message in e.drain_sent() {
            if let SymmetricMessagePayload::StreamFragment { stream_id, .. } = message.payload {
                ids.push(stream_id);
            }
        }
        if !ids.is_empty() {
            break;
        }
    }
    assert!(!ids.is_empty(), "the message went out as a stream");
    assert!(ids.iter().all(|id| !id.is_caller_named()), "{ids:?}");
    // The id came from the counter set above, not one allocated elsewhere:
    // thread 24,160's block starts at 24,160 x 100,000 mod 2^31.
    let start = 268_516_352u32;
    assert!(
        ids.iter().all(|id| (start..start + 16).contains(&id.0)),
        "{ids:?}"
    );
}

/// #6143: an oversized message sent from a thread whose index is past
/// 21,475, which every node reaches after a few days of uptime, is still
/// reassembled and delivered. Before the fix its transport-internal id carried
/// the caller-named bit, so the receiver parked it as an operations stream
/// nobody claims and the message was lost without a trace.
#[tokio::test(start_paused = true)]
async fn a_legacy_stream_from_a_long_running_sender_thread_is_delivered() {
    let mut e = single(CAPABLE);
    let id = {
        let _reset = ResetStreamCounter::as_thread(24_160);
        StreamId::next_transport_internal()
    };
    let f = super::MAX_DATA_SIZE;
    let data: Vec<u8> = (0..(2 * f)).map(|i| i as u8).collect();
    let total = data.len() as u64;
    for (i, chunk) in data.chunks(f).enumerate() {
        feed(
            &mut e,
            fragment_with(
                id,
                total,
                i as u32 + 1,
                bytes::Bytes::copy_from_slice(chunk),
            ),
        )
        .await;
    }
    assert_eq!(
        e.pump(Duration::from_millis(10)).await.as_deref(),
        Some(&data[..]),
        "stream {id:?} was not delivered as a message"
    );
}

/// An evicted legacy stream delivers nothing even when the fragments that
/// would complete it are already queued for its reassembly task.
#[tokio::test(start_paused = true)]
async fn an_evicted_legacy_stream_with_queued_fragments_delivers_nothing() {
    use super::streaming::max_inbound_stream_age;
    use crate::transport::metrics::InboundStreamOutcome as O;
    let mut e = single(CAPABLE);
    let id = StreamId::next_transport_internal();
    let f = super::MAX_DATA_SIZE;
    let total = (3 * f) as u64;
    let full = bytes::Bytes::from(vec![4u8; f]);
    feed(&mut e, fragment_with(id, total, 1, full.clone())).await;
    settle().await;
    // Past the age limit, then queue the rest without letting the task run
    // (so they are not yet progress either).
    tokio::time::advance(max_inbound_stream_age(total) + Duration::from_secs(1)).await;
    for n in 2..=3 {
        feed(&mut e, fragment_with(id, total, n, full.clone())).await;
    }
    e.conn.sweep_inbound_streams();
    assert_eq!(
        e.conn.inbound_outcomes[O::EvictedIdle as usize],
        1,
        "premise"
    );
    settle().await;
    let (result, token) = e
        .conn
        .inbound_stream_futures
        .next()
        .await
        .expect("the evicted task ended")
        .expect("task did not panic");
    assert_eq!(result.err(), Some(id), "ended without a message");
    drop(token);
    e.conn.sweep_inbound_streams();
    assert_eq!(e.conn.inbound_budget.stream_count(), 0);
}

/// Refusals stay sticky however many there are: after many more refused
/// streams than the old 64-entry memory held, a later fragment of the first
/// refused stream still creates no state.
#[tokio::test(start_paused = true)]
async fn refusals_stay_sticky_beyond_many_refusals() {
    use super::streaming::MAX_STREAM_TOTAL_BYTES;
    for first in [StreamId::next_transport_internal(), StreamId::next()] {
        let mut e = single(CAPABLE);
        feed(&mut e, fragment(first, MAX_STREAM_TOTAL_BYTES + 1, 1)).await;
        // `first` is the oldest refusal: the first one a forgetting memory
        // would drop.
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..1_000 {
            feed(
                &mut e,
                fragment(
                    StreamId::next_transport_internal(),
                    MAX_STREAM_TOTAL_BYTES + 1,
                    1,
                ),
            )
            .await;
        }
        assert_eq!(
            e.conn.admit_inbound_stream(first, 5_000),
            Err(InboundStreamRejection::PreviouslyRefused)
        );
        feed(&mut e, fragment(first, 5_000, 2)).await;
        assert!(holds_no_state(&e, first));
    }
}

/// A refusal that cannot be remembered (the connection already has as many
/// refused streams outstanding as are remembered) closes the connection,
/// counted and labelled, rather than letting that stream in part-way later.
#[tokio::test(start_paused = true)]
async fn a_refusal_that_cannot_be_remembered_closes_the_connection() {
    use super::inbound_budget::MAX_REMEMBERED_REFUSALS;
    use crate::transport::metrics::InboundStreamOutcome as O;
    let mut e = single(CAPABLE);
    for _ in 0..MAX_REMEMBERED_REFUSALS {
        feed(&mut e, fragment(StreamId::next_transport_internal(), 0, 1)).await;
    }
    // Ordinary streams are still admitted.
    let ok = StreamId::next();
    feed(&mut e, fragment(ok, 10_000, 1)).await;
    assert!(e.conn.streaming_handles.contains_key(&ok));
    assert_eq!(
        crate::transport::PeerConnectionApi::close_reason(&e.conn),
        None
    );

    let result = e
        .conn
        .process_inbound(fragment(StreamId::next_transport_internal(), 0, 1), 0)
        .await;
    assert!(
        matches!(result, Err(TransportError::ConnectionClosed(_))),
        "{result:?}"
    );
    assert_eq!(
        crate::transport::PeerConnectionApi::close_reason(&e.conn),
        Some(crate::transport::CloseReason::InboundStreamRefusals)
    );
    assert_eq!(
        e.conn.inbound_outcomes[O::ClosedTooManyRefusals as usize],
        1
    );
}

/// The periodic sweep counts an idle operations stream's eviction even
/// though the idle-handle sweep would also drop it.
#[tokio::test(start_paused = true)]
async fn the_periodic_sweep_counts_an_idle_eviction() {
    use crate::transport::metrics::InboundStreamOutcome as O;
    let mut e = single(CAPABLE);
    let id = StreamId::next();
    feed(&mut e, fragment(id, 50_000, 1)).await;
    tokio::time::advance(super::streaming_handle_idle_timeout() + Duration::from_secs(1)).await;
    e.conn.sweep_streams();
    assert_eq!(e.conn.inbound_outcomes[O::EvictedIdle as usize], 1);
    assert_eq!(e.conn.inbound_budget.stream_count(), 0, "released");
}

/// When the connection goes, its unclaimed streams are cancelled in the
/// orphan registry, complete (already retired) ones included, so GC drops
/// them rather than keeping them for the orphan timeout uncharged.
#[tokio::test(start_paused = true)]
async fn unclaimed_streams_go_with_the_connection() {
    let registry = Arc::new(crate::operations::orphan_streams::OrphanStreamRegistry::new());
    let mut e = single(CAPABLE);
    e.conn.set_inbound_stream_registry(registry.clone());
    let one = bytes::Bytes::from_static(b"complete");
    let done = StreamId::next();
    feed(&mut e, fragment_with(done, one.len() as u64, 1, one)).await;
    assert!(
        !e.conn.streaming_handles.contains_key(&done),
        "premise: retired"
    );
    feed(&mut e, fragment(StreamId::next(), 50_000, 1)).await;
    assert_eq!(registry.orphan_count(), 2, "premise: both unclaimed");
    drop(e);
    registry.gc_expired();
    assert_eq!(registry.orphan_count(), 0);
}

/// UDP admission refusal (invalid length / budget) notifies the registry once;
/// trailing `PreviouslyRefused` fragments and late `AlreadyCompleted`
/// retransmissions do NOT notify again. A refusal because a QUIC stream holds
/// the id never notifies: the waiter is that stream's.
#[tokio::test(start_paused = true)]
async fn udp_admission_refusal_notifies_once_and_skips_previously_refused_and_already_completed() {
    use std::sync::Mutex;

    struct RecordingRegistry {
        failed: Mutex<Vec<(SocketAddr, StreamId)>>,
    }
    impl crate::transport::InboundStreamRegistry for RecordingRegistry {
        fn register_inbound_stream(
            &self,
            _peer_addr: SocketAddr,
            _stream_id: StreamId,
            _stream: crate::transport::IncomingStream,
        ) {
        }
        fn fail_inbound_stream(&self, peer_addr: SocketAddr, stream_id: StreamId) {
            self.failed.lock().unwrap().push((peer_addr, stream_id));
        }
        fn register_connection(&self, _peer_addr: SocketAddr) -> u64 {
            1
        }
        fn cancel_unclaimed_streams(
            &self,
            _peer_addr: SocketAddr,
            _streams: &mut dyn Iterator<Item = (StreamId, crate::transport::StreamIdentity)>,
        ) {
        }
        fn cancel_peer_waiters(&self, _peer_addr: SocketAddr, _conn_gen: u64) {}
    }

    let recorder = Arc::new(RecordingRegistry {
        failed: Mutex::new(Vec::new()),
    });
    let mut e = single(CAPABLE);
    e.conn.set_inbound_stream_registry(recorder.clone());

    // 1. Invalid declared length (0 bytes) refuses and notifies ONCE.
    let bad_id = StreamId::next();
    feed(
        &mut e,
        fragment_with(bad_id, 0, 1, bytes::Bytes::from_static(b"x")),
    )
    .await;
    assert_eq!(
        recorder.failed.lock().unwrap().len(),
        1,
        "first UDP admission refusal must notify fail_inbound_stream"
    );
    assert_eq!(recorder.failed.lock().unwrap()[0].1, bad_id);

    // 2. Trailing fragment for the same stream hits PreviouslyRefused -> MUST NOT notify again.
    feed(
        &mut e,
        fragment_with(bad_id, 0, 2, bytes::Bytes::from_static(b"y")),
    )
    .await;
    assert_eq!(
        recorder.failed.lock().unwrap().len(),
        1,
        "PreviouslyRefused trailing fragment must NOT call fail_inbound_stream again"
    );

    // 3. Complete stream retired, then late retransmission hits AlreadyCompleted -> MUST NOT notify.
    let done_id = StreamId::next();
    let payload = bytes::Bytes::from_static(b"complete");
    feed(
        &mut e,
        fragment_with(done_id, payload.len() as u64, 1, payload.clone()),
    )
    .await;
    feed(
        &mut e,
        fragment_with(done_id, payload.len() as u64, 1, payload),
    )
    .await;
    assert_eq!(
        recorder.failed.lock().unwrap().len(),
        1,
        "AlreadyCompleted late retransmission must NOT call fail_inbound_stream"
    );

    // 4. A QUIC stream holds the id: its waiter must not be failed.
    let quic_id = StreamId::next();
    let token = super::inbound_budget::LegacyStreamToken::new();
    e.conn.inbound_budget.lock().charge(
        InboundKey::Quic(quic_id),
        1_000,
        0,
        Duration::from_secs(3600),
        super::inbound_budget::Liveness::Task(Arc::downgrade(&token)),
    );
    for declared in [50_000, 0] {
        feed(&mut e, fragment(quic_id, declared, 1)).await;
    }
    assert!(holds_no_state_but_others(&e, quic_id));
    assert_eq!(
        recorder.failed.lock().unwrap().len(),
        1,
        "a UDP fragment must NOT fail the waiter of the QUIC stream with its id"
    );
}

/// `PeerConnection::drop` wakes its own parked waiter with `Disconnected`
/// without cancelling a replacement connection's waiter on the same `SocketAddr`.
#[tokio::test]
async fn peer_connection_drop_wakes_own_waiter_and_spares_replacement_waiter() {
    use crate::operations::orphan_streams::{
        OrphanStreamError, OrphanStreamRegistry, STREAM_CLAIM_TIMEOUT,
    };

    let registry = Arc::new(OrphanStreamRegistry::new());
    let mut old_conn = single(CAPABLE);
    old_conn.conn.set_inbound_stream_registry(registry.clone());
    let addr = old_conn.conn.remote_conn.remote_addr;

    let old_sid = StreamId::next();
    let reg1 = registry.clone();
    let old_waiter = tokio::spawn(async move {
        reg1.claim_or_wait(addr, old_sid, STREAM_CLAIM_TIMEOUT)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while registry.waiter_count() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("old waiter must register");

    // Replacement connection attaches for the same SocketAddr before old_conn drops.
    let mut new_conn = single(CAPABLE);
    new_conn.conn.set_inbound_stream_registry(registry.clone());
    assert_eq!(new_conn.conn.remote_conn.remote_addr, addr);

    let new_sid = StreamId::next();
    let reg2 = registry.clone();
    let new_waiter = tokio::spawn(async move {
        reg2.claim_or_wait(addr, new_sid, STREAM_CLAIM_TIMEOUT)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while registry.waiter_count() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("new waiter must register");

    // Dropping old_conn wakes old_waiter immediately while sparing new_waiter.
    drop(old_conn);
    let old_res = tokio::time::timeout(Duration::from_secs(1), old_waiter)
        .await
        .expect("dropping old PeerConnection must wake its waiter")
        .expect("join old_waiter");
    assert!(matches!(old_res, Err(OrphanStreamError::Disconnected)));
    assert_eq!(
        registry.waiter_count(),
        1,
        "replacement connection's waiter must remain parked"
    );

    // Dropping new_conn wakes new_waiter immediately too.
    drop(new_conn);
    let new_res = tokio::time::timeout(Duration::from_secs(1), new_waiter)
        .await
        .expect("dropping replacement PeerConnection must wake its waiter")
        .expect("join new_waiter");
    assert!(matches!(new_res, Err(OrphanStreamError::Disconnected)));
}

/// Dropping a `PeerConnection` forgets the claims of its streams, so a peer
/// that restarted on the same address can use their ids again, also when its
/// new connection was attached before the old one dropped.
#[tokio::test]
async fn a_replacement_connection_can_reuse_an_id_claimed_on_the_dropped_one() {
    use crate::operations::orphan_streams::OrphanStreamRegistry;

    let registry = Arc::new(OrphanStreamRegistry::new());
    let id = StreamId::next();
    let mut old_conn = single(CAPABLE);
    old_conn.conn.set_inbound_stream_registry(registry.clone());
    let addr = old_conn.conn.remote_conn.remote_addr;
    let claim = || async {
        registry.register_test_orphan(addr, id, crate::transport::StreamHandle::new(id, 1));
        registry
            .claim_or_wait(addr, id, Duration::from_secs(1))
            .await
    };
    assert!(claim().await.is_ok());

    let mut new_conn = single(CAPABLE);
    new_conn.conn.set_inbound_stream_registry(registry.clone());
    assert_eq!(new_conn.conn.remote_conn.remote_addr, addr);
    drop(old_conn);

    let reused = claim().await;
    assert!(reused.is_ok(), "{:?}", reused.err());
}

/// A stream whose bytes all arrive except fragment #1 (using the extra
/// fragment number) holds its full length but is not complete, so it is
/// still evicted, on either path.
#[tokio::test(start_paused = true)]
async fn a_stream_missing_its_first_fragment_is_evicted() {
    use crate::transport::metrics::InboundStreamOutcome as O;
    for id in [StreamId::next_transport_internal(), StreamId::next()] {
        let mut e = single(CAPABLE);
        let f = super::MAX_DATA_SIZE;
        let total = (4 * f) as u64;
        let full = bytes::Bytes::from(vec![7u8; f]);
        for n in 2..=5 {
            feed(&mut e, fragment_with(id, total, n, full.clone())).await;
        }
        settle().await;
        let step = Duration::from_secs(5);
        let mut elapsed = Duration::ZERO;
        while e.conn.inbound_budget.stream_count() > 0
            && e.conn.inbound_outcomes[O::EvictedIdle as usize] == 0
        {
            tokio::time::advance(step).await;
            elapsed += step;
            e.conn.sweep_inbound_streams();
            assert!(
                elapsed <= super::streaming_handle_idle_timeout() + 2 * step,
                "{id:?} never evicted"
            );
        }
        assert_eq!(
            e.conn.inbound_outcomes[O::EvictedIdle as usize],
            1,
            "{id:?}"
        );
    }
}

/// A legacy stream receiving a new fragment within every idle timeout stays
/// alive: the sweep counts the bytes its task reports as progress.
#[tokio::test(start_paused = true)]
async fn a_legacy_stream_receiving_new_fragments_stays_alive() {
    let mut e = single(CAPABLE);
    let id = StreamId::next_transport_internal();
    let f = super::MAX_DATA_SIZE;
    let total = (40 * f) as u64;
    let full = bytes::Bytes::from(vec![6u8; f]);
    feed(&mut e, fragment_with(id, total, 1, full.clone())).await;
    let step = Duration::from_secs(5);
    let mut n = 1;
    for s in 1..=36u64 {
        tokio::time::advance(step).await;
        if s % 4 == 0 {
            n += 1;
            feed(&mut e, fragment_with(id, total, n, full.clone())).await;
            settle().await;
        }
        e.conn.sweep_inbound_streams();
        assert!(
            e.conn.inbound_streams.contains_key(&id),
            "evicted after {} s while progressing",
            s * 5
        );
    }
}

/// Replays do not keep a legacy stream alive: one that receives only
/// already-held fragments (at or below its frontier, or a pending one
/// again) is evicted when idle.
#[tokio::test(start_paused = true)]
async fn a_legacy_stream_receiving_only_replays_goes_idle() {
    use crate::transport::metrics::InboundStreamOutcome as O;
    let mut e = single(CAPABLE);
    let id = StreamId::next_transport_internal();
    let f = super::MAX_DATA_SIZE;
    let total = (20 * f) as u64;
    let full = bytes::Bytes::from(vec![3u8; f]);
    for n in (1..=10).chain([15]) {
        feed(&mut e, fragment_with(id, total, n, full.clone())).await;
    }
    settle().await;
    e.conn.sweep_inbound_streams();
    let step = Duration::from_secs(5);
    let mut elapsed = Duration::ZERO;
    while e.conn.inbound_streams.contains_key(&id) {
        tokio::time::advance(step).await;
        elapsed += step;
        for n in [5, 15] {
            feed(&mut e, fragment_with(id, total, n, full.clone())).await;
        }
        settle().await;
        e.conn.sweep_inbound_streams();
        assert!(
            elapsed <= super::streaming_handle_idle_timeout() + 2 * step,
            "kept alive by replays for {elapsed:?}"
        );
    }
    assert_eq!(e.conn.inbound_outcomes[O::EvictedIdle as usize], 1);
}

/// A legacy stream delivered out of order, with its gap at the very end,
/// completes intact and is charged at least what it held.
#[tokio::test(start_paused = true)]
async fn an_out_of_order_legacy_stream_completes_within_its_charge() {
    let mut e = single(CAPABLE);
    let id = StreamId::next_transport_internal();
    let f = super::MAX_DATA_SIZE;
    let n = 60usize;
    let data: Vec<u8> = (0..n * f).map(|i| (i % 251) as u8).collect();
    let total = data.len() as u64;
    let chunk = |i: usize| bytes::Bytes::copy_from_slice(&data[(i - 1) * f..i * f]);
    // In order to past half, the rest backwards, the gap last.
    let gap = n / 2 + 2;
    let order: Vec<usize> = (1..gap).chain((gap + 1..=n).rev()).chain([gap]).collect();
    for &i in &order[..order.len() - 1] {
        feed(&mut e, fragment_with(id, total, i as u32, chunk(i))).await;
        settle().await;
    }
    assert!(e.conn.inbound_budget.charged_bytes() >= cost(total));
    assert!(cost(total) >= total + (n as u64 + 1) * super::inbound_budget::PER_FRAGMENT_OVERHEAD);
    feed(&mut e, fragment_with(id, total, gap as u32, chunk(gap))).await;
    assert_eq!(
        e.pump(Duration::from_millis(10)).await.as_deref(),
        Some(&data[..])
    );
}

/// A packet that decrypts under the session key but whose plaintext does not
/// decode as a `SymmetricMessage` (for example a payload variant from a newer
/// release) is dropped. `recv()` keeps running, delivers the next valid
/// message, and does not count the dropped packet as a decryption failure.
#[tokio::test(start_paused = true)]
async fn undecodable_authenticated_packet_is_dropped_not_fatal() {
    let mut e = single(CAPABLE);
    // Three bytes cannot hold the leading `u32` packet id, so this fails to
    // decode whatever the payload layout is. A payload variant from a newer
    // release fails later in decoding but takes the same error arm.
    let undecodable =
        PacketData::<_, { crate::transport::packet_data::MAX_PACKET_SIZE }>::from_buf_plain([
            0xFF, 0xFF, 0xFF,
        ])
        .encrypt_symmetric(&e.inbound_key);
    assert!(SymmetricMessage::deser(&[0xFF, 0xFF, 0xFF]).is_err());
    e.inbound
        .send(e.queued(PacketData::<UnknownEncryption>::from_buf(
            undecodable.data(),
        )))
        .await
        .expect("deliver");
    e.deliver(0, short(b"after"), vec![]).await;

    assert_eq!(
        e.pump(Duration::from_millis(10)).await.as_deref(),
        Some(&b"after"[..])
    );
    assert_eq!(e.conn.telemetry_test_counts.undecryptable_dropped, 0);
    assert_eq!(e.conn.undecodable_count, 1);
}

/// A packet the session cannot authenticate: random bytes marked symmetric,
/// a packet under some other key, or an intro-typed packet (`i % 3`).
fn unauthenticated_packet(i: u32) -> PacketData<UnknownEncryption> {
    match i % 3 {
        0 => {
            let mut junk = vec![0u8; 64];
            crate::config::GlobalRng::fill_bytes(&mut junk);
            junk[0] = crate::transport::crypto::PACKET_TYPE_SYMMETRIC;
            PacketData::from_buf(&junk)
        }
        1 => {
            let (_, other) = random_key();
            let packet =
                SymmetricMessage::serialize_msg_to_packet_data(i, short(b"x"), &other, vec![])
                    .expect("encrypt");
            PacketData::from_buf(packet.data())
        }
        _ => {
            let mut payload = crate::transport::connection_handler::native_version::OWN.to_vec();
            payload.extend_from_slice(&[7u8; 16]);
            let intro = PacketData::<_, { crate::transport::packet_data::MAX_PACKET_SIZE }>::encrypt_with_pubkey(
                &payload,
                TransportKeypair::new().public(),
            );
            PacketData::from_buf(intro.data())
        }
    }
}

/// Packets that do not decrypt under the session key are dropped: however
/// many arrive, they neither end the session nor refresh its idle timer, and
/// the next authenticated packet is delivered.
#[tokio::test(start_paused = true)]
async fn unauthenticated_packets_neither_close_nor_refresh_the_session() {
    let mut e = single(CAPABLE);
    e.deliver(1, short(b"first"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_millis(10)).await.as_deref(),
        Some(&b"first"[..])
    );
    let last_authenticated = e.conn.last_received_nanos;
    tokio::time::advance(Duration::from_secs(1)).await;
    for i in 0..100 {
        e.inbound
            .send(e.queued(unauthenticated_packet(i)))
            .await
            .expect("deliver");
    }
    // `pump` panics if `recv()` errors, which is how a closed session shows.
    assert!(e.pump(Duration::from_millis(10)).await.is_none());
    assert_eq!(e.conn.telemetry_test_counts.undecryptable_dropped, 100);
    assert_eq!(
        e.conn.last_received_nanos, last_authenticated,
        "an unauthenticated packet must not refresh the idle timer"
    );
    e.deliver(2, short(b"after"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_millis(10)).await.as_deref(),
        Some(&b"after"[..])
    );
}

/// A session that receives only unauthenticated packets is ended by the idle
/// timeout, as if it received nothing.
#[tokio::test(start_paused = true)]
async fn the_idle_timeout_ends_a_session_hearing_only_unauthenticated_packets() {
    let mut e = single(CAPABLE);
    let feeder = e.inbound.clone();
    let clock = e.clock.clone();
    let feed = tokio::spawn(async move {
        for i in 0.. {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let packet = InboundPacket {
                packet: unauthenticated_packet(i),
                queued_nanos: clock.now_nanos(),
            };
            if feeder.send(packet).await.is_err() {
                break;
            }
        }
    });
    let start = tokio::time::Instant::now();
    let ended = tokio::time::timeout(Duration::from_secs(300), e.conn.recv()).await;
    feed.abort();
    assert!(
        matches!(ended, Ok(Err(_))),
        "the session must end, got {:?}",
        ended.map(|r| r.map(|m| m.len()))
    );
    let elapsed = start.elapsed();
    let idle = RealTime::new().connection_idle_timeout();
    assert!(
        elapsed >= idle && elapsed < idle + Duration::from_secs(10),
        "ended by the idle timeout, after {elapsed:?}"
    );
    assert!(e.conn.telemetry_test_counts.undecryptable_dropped >= 50);
}

// ---------------------------------------------------------------------------
// QUIC upgrade control message (#5940 e1): decoded, counted, ignored
// ---------------------------------------------------------------------------

/// Anything this end sent other than receipt carriers and keepalive probes.
fn replies(sent: &[SymmetricMessage]) -> Vec<&SymmetricMessage> {
    sent.iter()
        .filter(|m| {
            !matches!(
                m.payload,
                SymmetricMessagePayload::NoOp | SymmetricMessagePayload::Ping { .. }
            )
        })
        .collect()
}

/// Every form of the upgrade message, received on an established connection
/// with QUIC off, is counted: nothing is delivered to the application, only an
/// Offer is answered (a reply needs no version gate, so whatever version the
/// remote reports), and the connection carries on and delivers the next message.
#[tokio::test(start_paused = true)]
async fn upgrade_control_with_quic_off_is_counted_and_only_an_offer_is_answered() {
    for version in [CAPABLE, OLD, None] {
        let mut e = single(version);
        // Never reset, so another test's `take_snapshot` cannot disturb it;
        // other tests may only add to it, hence `>=`.
        let cumulative_before =
            crate::transport::TRANSPORT_METRICS.cumulative_upgrade_control_received();
        let controls = [
            UpgradeControl::Offer {
                attempt: 1,
                caps: u32::MAX,
            },
            UpgradeControl::Accept { attempt: 1 },
            UpgradeControl::Decline {
                attempt: 1,
                reason: u8::MAX,
            },
        ];
        for (id, control) in (1u32..).zip(controls) {
            e.deliver(id, upgrade(control), vec![]).await;
        }
        e.deliver(4, short(b"after"), vec![]).await;
        assert_eq!(
            e.pump(Duration::from_secs(1)).await.as_deref(),
            Some(&b"after"[..]),
            "{version:?}: the upgrade messages are not delivered and the next message is"
        );
        assert_eq!(e.conn.telemetry_test_counts.upgrade_controls_ignored, 3);
        assert!(
            crate::transport::TRANSPORT_METRICS.cumulative_upgrade_control_received()
                - cumulative_before
                >= 3,
            "{version:?}: each upgrade message must reach TRANSPORT_METRICS"
        );
        assert_eq!(e.conn.telemetry_test_counts.undecryptable_dropped, 0);
        assert_eq!(e.conn.undecodable_count, 0);

        assert!(e.pump(Duration::from_secs(2)).await.is_none());
        let sent = e.drain_sent();
        // QUIC is off here, so the Offer gets `Disabled` and the two answers to
        // offers this node never made get nothing. The Decline is a tracked
        // packet, so unacked here it is retransmitted under its one id.
        let answers = replies(&sent);
        let ids: std::collections::BTreeSet<u32> = answers.iter().map(|m| m.packet_id).collect();
        assert_eq!(ids.len(), 1, "{version:?}: one reply, under one packet id");
        for answer in answers {
            assert!(
                matches!(
                    answer.payload,
                    SymmetricMessagePayload::Upgrade(UpgradeControl::Decline {
                        attempt: 1,
                        reason,
                    }) if reason == crate::transport::symmetric_message::DeclineReason::Disabled.wire()
                ),
                "{version:?}: only the Offer is answered, got {}",
                answer.payload
            );
        }
        for id in 1..=3 {
            assert_eq!(
                receipts_for(&sent, id),
                1,
                "{version:?}: upgrade packet {id} is acked exactly once"
            );
        }
    }
}

/// A retransmitted upgrade message (our receipt was lost) is re-acked, as a
/// `ShortMessage` is, and not processed a second time.
#[tokio::test(start_paused = true)]
async fn duplicate_upgrade_control_is_reacked_and_not_recounted() {
    let mut e = single(CAPABLE);
    let offer = UpgradeControl::Offer {
        attempt: 7,
        caps: 0,
    };
    e.deliver(5, upgrade(offer), vec![]).await;
    assert!(e.pump(Duration::from_millis(300)).await.is_none());
    let first = e.drain_sent();
    assert_eq!(receipts_for(&first, 5), 1, "first ack");
    let declined = replies(&first)
        .first()
        .expect("QUIC is off, so the offer is declined")
        .packet_id;
    assert_eq!(e.conn.telemetry_test_counts.upgrade_controls_ignored, 1);

    tokio::time::advance(Duration::from_millis(700)).await;
    e.deliver(5, upgrade(offer), vec![]).await;
    e.deliver(6, short(b"next"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_secs(1)).await.as_deref(),
        Some(&b"next"[..])
    );
    assert!(e.pump(Duration::from_millis(300)).await.is_none());
    let sent = e.drain_sent();
    assert_eq!(
        receipts_for(&sent, 5),
        1,
        "the duplicate must be re-acked so the sender stops retransmitting"
    );
    assert!(
        replies(&sent).iter().all(|m| m.packet_id == declined),
        "the duplicate gets no new reply; only the first one's retransmission"
    );
    assert_eq!(
        e.conn.telemetry_test_counts.upgrade_controls_ignored, 1,
        "a duplicate is not processed again"
    );
}

/// A newer peer's upgrade message with an inner variant this release does not
/// know fails to decode and is dropped like any undecodable packet: no panic,
/// no reply, not counted as an upgrade message, and the connection delivers
/// the next message.
#[tokio::test(start_paused = true)]
async fn upgrade_control_with_unknown_inner_variant_is_dropped() {
    const INNER_VARIANT_OFFSET: usize = 4 + 8 + 4;
    let mut e = single(CAPABLE);
    let mut bytes = bincode::serialize(&SymmetricMessage {
        packet_id: 3,
        confirm_receipt: vec![],
        payload: upgrade(UpgradeControl::Accept { attempt: 1 }),
    })
    .unwrap();
    bytes[INNER_VARIANT_OFFSET..INNER_VARIANT_OFFSET + 4].copy_from_slice(&3u32.to_le_bytes());
    assert!(SymmetricMessage::deser(&bytes).is_err());
    let packet =
        PacketData::<_, { crate::transport::packet_data::MAX_PACKET_SIZE }>::from_buf_plain(&bytes)
            .encrypt_symmetric(&e.inbound_key);
    e.inbound
        .send(e.queued(PacketData::<UnknownEncryption>::from_buf(packet.data())))
        .await
        .expect("deliver");
    e.deliver(4, short(b"after"), vec![]).await;

    assert_eq!(
        e.pump(Duration::from_millis(10)).await.as_deref(),
        Some(&b"after"[..])
    );
    assert_eq!(e.conn.undecodable_count, 1);
    assert_eq!(e.conn.telemetry_test_counts.undecryptable_dropped, 0);
    assert_eq!(e.conn.telemetry_test_counts.upgrade_controls_ignored, 0);
    assert!(e.pump(Duration::from_millis(300)).await.is_none());
    let sent = e.drain_sent();
    assert!(replies(&sent).is_empty());
    assert_eq!(
        receipts_for(&sent, 3),
        0,
        "an undecodable packet earns no receipt"
    );
}

// ---------------------------------------------------------------------------
// Inbound concurrency estimate (telemetry only)
// ---------------------------------------------------------------------------

/// Short messages received through `recv()` drive the estimate: each
/// distinct one is one sample counting the short messages still inside the
/// window, a duplicate is not sampled again, and one arriving after the
/// window has passed counts alone.
#[tokio::test(start_paused = true)]
async fn received_short_messages_drive_the_inbound_concurrency_estimate() {
    let mut e = single(CAPABLE);
    assert_eq!(e.conn.remote_conn.rolling_rtt_stats.srtt(), None);
    let messages: [(u32, &'static [u8]); 3] = [(1, b"a"), (2, b"b"), (3, b"c")];
    for (id, msg) in messages {
        e.deliver(id, short(msg), vec![]).await;
        assert_eq!(e.pump(Duration::from_millis(1)).await.as_deref(), Some(msg));
    }
    // A retransmission of message 2 is re-acked, not delivered or sampled.
    e.deliver(2, short(b"b"), vec![]).await;
    assert!(e.pump(Duration::from_millis(1)).await.is_none());
    let counts = &e.conn.telemetry_test_counts;
    assert_eq!(counts.inbound_concurrency_samples, 3);
    assert_eq!(
        counts.inbound_concurrency_max, 3,
        "three short messages inside one window"
    );

    // Past the no-RTT window (100 ms + 25 ms): only the new one counts.
    tokio::time::advance(Duration::from_secs(1)).await;
    e.deliver(4, short(b"d"), vec![]).await;
    assert_eq!(
        e.pump(Duration::from_millis(1)).await.as_deref(),
        Some(&b"d"[..])
    );
    assert_eq!(e.conn.telemetry_test_counts.inbound_concurrency_samples, 4);
    assert_eq!(
        e.conn
            .inbound_concurrency
            .on_stream_admitted(e.conn.time_source.now_nanos(), None, 0),
        1,
        "the earlier three have left the window"
    );
}

/// A new inbound stream is sampled once, on admission, counting itself; its
/// later fragments are not sampled. Both reassembly paths.
#[tokio::test(start_paused = true)]
async fn an_admitted_inbound_stream_is_sampled_once() {
    let length = 3 * super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE as u64;
    for stream_id in [StreamId::next(), StreamId::next_transport_internal()] {
        let mut e = single(CAPABLE);
        feed(&mut e, short(b"m")).await;
        feed(&mut e, fragment(stream_id, length, 1)).await;
        let counts = &e.conn.telemetry_test_counts;
        assert_eq!(counts.inbound_concurrency_samples, 2, "{stream_id:?}");
        assert_eq!(
            counts.inbound_concurrency_max, 2,
            "{stream_id:?}: the open stream plus the short message"
        );
        feed(&mut e, fragment(stream_id, length, 2)).await;
        settle().await;
        assert_eq!(
            e.conn.telemetry_test_counts.inbound_concurrency_samples, 2,
            "{stream_id:?}: a later fragment is not sampled"
        );
    }
}

/// Point `e`'s inbound concurrency samples at a private metrics instance,
/// so other tests snapshotting `TRANSPORT_METRICS` cannot disturb them.
fn private_concurrency_metrics(
    e: &mut End,
) -> &'static crate::transport::metrics::TransportMetrics {
    let metrics = Box::leak(Box::new(crate::transport::metrics::TransportMetrics::new()));
    e.conn.inbound_concurrency_metrics = metrics;
    metrics
}

/// The connection's samples reach `TransportMetrics`: its peak is the
/// period's maximum and is counted at each threshold it reached, once per
/// period.
#[tokio::test(start_paused = true)]
async fn inbound_concurrency_peak_reaches_transport_metrics() {
    let mut e = single(CAPABLE);
    let metrics = private_concurrency_metrics(&mut e);
    for id in 1..=9u32 {
        e.deliver(id, short(b"s"), vec![]).await;
        assert!(e.pump(Duration::from_millis(1)).await.is_some());
    }
    let snap = metrics.take_snapshot().expect("samples are activity");
    assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
    assert_eq!(snap.inbound_concurrency_max, 9);
    assert_eq!(snap.inbound_concurrency_conns_ge_8, 1);
    assert_eq!(snap.inbound_concurrency_conns_ge_16, 0);

    // The next period counts the connection again, from its own estimate.
    tokio::time::advance(Duration::from_secs(1)).await;
    e.deliver(10, short(b"t"), vec![]).await;
    assert!(e.pump(Duration::from_millis(1)).await.is_some());
    let snap = metrics.take_snapshot().expect("samples are activity");
    assert_eq!(snap.inbound_concurrency_conns_sampled, 1);
    assert_eq!(snap.inbound_concurrency_max, 1);
    assert_eq!(snap.inbound_concurrency_conns_ge_8, 0);
}

/// With a smoothed RTT published, the window is that RTT + 25 ms, not the
/// 125 ms fallback: two short messages 40 ms apart overlap without an RTT
/// and do not overlap at a 10 ms RTT.
#[tokio::test(start_paused = true)]
async fn a_published_srtt_sets_the_inbound_concurrency_window() {
    for (srtt, expected) in [(None, 2), (Some(Duration::from_millis(10)), 1)] {
        let mut e = single(CAPABLE);
        let metrics = private_concurrency_metrics(&mut e);
        if let Some(srtt) = srtt {
            e.conn.remote_conn.rolling_rtt_stats.publish_srtt(srtt);
        }
        assert_eq!(e.conn.remote_conn.rolling_rtt_stats.srtt(), srtt);
        e.deliver(1, short(b"a"), vec![]).await;
        assert!(e.pump(Duration::from_millis(1)).await.is_some());
        tokio::time::advance(Duration::from_millis(40)).await;
        e.deliver(2, short(b"b"), vec![]).await;
        assert!(e.pump(Duration::from_millis(1)).await.is_some());
        assert_eq!(
            metrics.read_snapshot().inbound_concurrency_max,
            expected,
            "srtt {srtt:?}"
        );
    }
}

/// A legacy stream that arrives whole in one fragment is never charged and
/// is counted as a short message: it stays in the window afterwards, and
/// holds no open stream.
#[tokio::test(start_paused = true)]
async fn a_single_fragment_legacy_stream_is_sampled_as_a_short_message() {
    let mut e = single(CAPABLE);
    let stream_id = StreamId::next_transport_internal();
    let delivered = feed(&mut e, fragment(stream_id, b"fragment".len() as u64, 1)).await;
    assert!(
        delivered.is_some(),
        "a one-fragment stream completes at once"
    );
    assert_eq!(e.conn.inbound_budget.stream_count(), 0);
    assert_eq!(e.conn.telemetry_test_counts.inbound_concurrency_samples, 1);
    assert_eq!(e.conn.telemetry_test_counts.inbound_concurrency_max, 1);
    assert_eq!(
        e.conn
            .inbound_concurrency
            .on_stream_admitted(e.conn.time_source.now_nanos(), None, 0),
        1,
        "it is in the short-message window"
    );
}

/// A stream refused at admission takes no sample, on either path.
#[tokio::test(start_paused = true)]
async fn a_refused_inbound_stream_is_not_sampled() {
    for stream_id in [StreamId::next(), StreamId::next_transport_internal()] {
        let mut e = single(CAPABLE);
        assert!(feed(&mut e, fragment(stream_id, 0, 1)).await.is_none());
        assert!(holds_no_state(&e, stream_id));
        assert_eq!(
            e.conn.telemetry_test_counts.inbound_concurrency_samples, 0,
            "{stream_id:?}"
        );
    }
}

/// Short messages are timed from when the listener queued them, not from
/// when the connection task got to them. The first arrives at 0 and is
/// taken at once; the second and third arrive at 50 and 100 ms while the
/// task is busy and are taken a second apart. By arrival all three fall in
/// one no-RTT window (125 ms), so the third counts 3; timed by when they
/// were taken, no sample would reach more than 2 (one short plus one still
/// queued).
#[tokio::test(start_paused = true)]
async fn queued_short_messages_count_from_their_arrival() {
    let mut e = single(CAPABLE);
    let metrics = private_concurrency_metrics(&mut e);
    e.deliver(1, short(b"q"), vec![]).await;
    assert!(e.pump(Duration::from_millis(1)).await.is_some());
    for id in 2..=3u32 {
        tokio::time::advance(Duration::from_millis(50)).await;
        e.deliver(id, short(b"q"), vec![]).await;
    }
    for _ in 0..2 {
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(e.pump(Duration::from_millis(1)).await.is_some());
    }
    assert_eq!(e.conn.telemetry_test_counts.inbound_concurrency_samples, 3);
    assert_eq!(
        metrics.read_snapshot().inbound_concurrency_max,
        3,
        "the three arrived within one window"
    );
}

/// Packets still queued for the connection count: five short messages
/// queued while the task is busy, and the first one taken already counts
/// all five (itself plus four waiting).
#[tokio::test(start_paused = true)]
async fn queued_packets_count_toward_the_estimate() {
    let mut e = single(CAPABLE);
    let metrics = private_concurrency_metrics(&mut e);
    for id in 1..=5u32 {
        e.deliver(id, short(b"w"), vec![]).await;
    }
    assert!(e.pump(Duration::from_millis(1)).await.is_some());
    assert_eq!(e.conn.telemetry_test_counts.inbound_concurrency_samples, 1);
    assert_eq!(
        e.conn.telemetry_test_counts.inbound_concurrency_max, 5,
        "one short message plus four queued packets"
    );
    assert_eq!(metrics.read_snapshot().inbound_concurrency_max, 5);
}

// ---------------------------------------------------------------------------
// Replies to upgrade offers (#5940)
// ---------------------------------------------------------------------------

fn offer(attempt: u32) -> SymmetricMessagePayload {
    upgrade(UpgradeControl::Offer { attempt, caps: 0 })
}

/// The ids of the `Decline`s in `sent`; a retransmission keeps its id.
fn decline_ids(sent: &[SymmetricMessage]) -> std::collections::BTreeSet<u32> {
    sent.iter()
        .filter(|m| {
            matches!(
                m.payload,
                SymmetricMessagePayload::Upgrade(UpgradeControl::Decline { .. })
            )
        })
        .map(|m| m.packet_id)
        .collect()
}

impl End {
    fn tracked_packets(&self) -> usize {
        self.conn.remote_conn.sent_tracker.lock().pending_len()
    }

    fn flight(&self) -> usize {
        self.conn.remote_conn.congestion_controller.flightsize()
    }

    /// `offers` rising Offers under new packet ids from `first`, none acked, with
    /// the connection's task running between them.
    async fn take_offers(&mut self, first: u32, offers: u32) {
        for attempt in first..first + offers {
            self.deliver(attempt, offer(attempt), vec![]).await;
            assert!(self.pump(Duration::from_millis(1)).await.is_none());
        }
    }
}

/// N Offers under new packet ids, none acked, leave one tracked `Decline` with QUIC
/// off, and the next one goes a full interval later. Without the gate each Offer
/// costs a tracked packet retransmitted until abandoned.
#[tokio::test(start_paused = true)]
async fn rising_offers_with_quic_off_keep_one_tracked_decline() {
    let mut e = single(CAPABLE);
    let before = crate::transport::TRANSPORT_METRICS.cumulative_upgrade_decline_suppressed();
    e.take_offers(1, 200).await;
    assert_eq!(decline_ids(&e.drain_sent()).len(), 1);
    assert_eq!(e.tracked_packets(), 1);
    assert_eq!(e.flight(), 64);
    // Other tests may only add to it.
    assert!(
        crate::transport::TRANSPORT_METRICS.cumulative_upgrade_decline_suppressed() - before >= 199
    );
    tokio::time::advance(Duration::from_secs(60)).await;
    e.take_offers(201, 1).await;
    assert_eq!(e.conn.pending_decline, None);
    assert!(
        e.tracked_packets() <= 2,
        "the first may be abandoned by now"
    );
}

/// The same with a session: the machine answers every rising Offer, the driver's
/// gate lets one through per interval. An unpromoted session answers each one.
#[tokio::test(start_paused = true)]
async fn rising_offers_with_a_session_keep_one_tracked_decline() {
    let hub =
        crate::transport::quic::upgrade::driver::tests::Harness::server("ack-policy-rising-offers")
            .await;
    let mut e = single(CAPABLE);
    e.conn = e.conn.with_upgrade_site(&hub.site());
    e.take_offers(1, 200).await;
    assert_eq!(decline_ids(&e.drain_sent()).len(), 1);
    assert_eq!(e.tracked_packets(), 1);
    assert_eq!(e.flight(), 64);
    tokio::time::advance(Duration::from_secs(60)).await;
    e.take_offers(201, 1).await;
    assert_eq!(
        decline_ids(&e.drain_sent()).len(),
        2,
        "its retransmissions keep their id, and the second has a new one"
    );
}

/// A `recv` cancelled while the reply is blocked on the socket owes it still, with
/// nothing in flight, and the next `recv` sends it: the Offer is already in the
/// dedup window, so nothing else would bring it back.
#[tokio::test(start_paused = true)]
async fn a_decline_survives_cancellation_during_a_blocked_send() {
    let mut e = end_with_wire_capacity(addr(1), addr(2), random_key(), random_key(), CAPABLE, 1);
    e.conn.noop(vec![1]).await.expect("fill wire");
    e.deliver(5, offer(3), vec![]).await;
    assert!(e.pump(Duration::from_millis(50)).await.is_none());
    assert_eq!(e.conn.pending_decline, Some(3), "still owed");
    assert_eq!(
        e.flight(),
        0,
        "the send was dropped, so nothing is in flight"
    );
    assert_eq!(e.tracked_packets(), 0);

    let mut sent = Vec::new();
    for _ in 0..10 {
        sent.extend(e.drain_sent());
        assert!(e.pump(Duration::from_millis(20)).await.is_none());
    }
    sent.extend(e.drain_sent());
    assert_eq!(decline_ids(&sent).len(), 1, "sent, once");
    assert_eq!(e.conn.pending_decline, None);
    assert_eq!(e.flight(), 64, "charged once it was sent");
    assert_eq!(e.tracked_packets(), 1);
}

/// A failed send of the reply leaves nothing in flight or tracked, is not owed any
/// more, and does not end `recv`. Its ack, in the success case, gives the flight back.
#[tokio::test(start_paused = true)]
async fn a_failed_decline_send_leaves_nothing_in_flight() {
    let mut e = single(CAPABLE);
    e.fail_sends
        .store(true, std::sync::atomic::Ordering::Relaxed);
    e.deliver(5, offer(3), vec![]).await;
    assert!(e.pump(Duration::from_millis(1)).await.is_none());
    assert_eq!(e.conn.pending_decline, None);
    assert_eq!(e.flight(), 0);
    assert_eq!(e.tracked_packets(), 0);
    e.fail_sends
        .store(false, std::sync::atomic::Ordering::Relaxed);

    tokio::time::advance(Duration::from_secs(60)).await;
    e.deliver(6, offer(4), vec![]).await;
    assert!(e.pump(Duration::from_millis(1)).await.is_none());
    let sent = e.drain_sent();
    let ids = decline_ids(&sent);
    assert_eq!(ids.len(), 1);
    assert_eq!(e.flight(), 64);
    e.deliver(7, SymmetricMessagePayload::NoOp, ids.into_iter().collect())
        .await;
    assert!(e.pump(Duration::from_millis(1)).await.is_none());
    assert_eq!(e.flight(), 0, "an ack releases what the send charged");
    assert_eq!(e.tracked_packets(), 0);
}

/// What arrives on the QUIC side reaches the session's driver and moves neither of
/// the UDP session's clocks; a UDP packet moves both, so the check can fail. It
/// hands the driver the events a path's pump sends, not a frame off a real path.
#[tokio::test(start_paused = true)]
async fn quic_inbound_does_not_move_the_udp_idle_clocks() {
    let hub =
        crate::transport::quic::upgrade::driver::tests::Harness::server("ack-policy-idle-clocks")
            .await;
    let mut e = single(CAPABLE);
    e.conn = e.conn.with_upgrade_site(&hub.site());
    e.deliver(1, short(b"first"), vec![]).await;
    assert!(e.pump(Duration::from_millis(1)).await.is_some());
    let clocks = |e: &End| {
        (
            e.conn.last_received_nanos,
            e.conn
                .last_inbound_nanos
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    };
    let before = clocks(&e);

    tokio::time::advance(Duration::from_secs(1)).await;
    e.conn
        .quic_path
        .as_ref()
        .expect("joined")
        .inject_quic_inbound();
    assert!(e.pump(Duration::from_millis(50)).await.is_none());
    assert_eq!(clocks(&e), before);

    e.deliver(2, short(b"second"), vec![]).await;
    assert!(e.pump(Duration::from_millis(1)).await.is_some());
    let after = clocks(&e);
    assert!(after.0 > before.0 && after.1 > before.1, "{after:?}");
}

/// What a session's active path writes reaches the connection's receipt stamp,
/// the session and the connection sharing the one value, and moves neither of the
/// UDP clocks that the keepalive backoff and the idle timeout read.
#[tokio::test(start_paused = true)]
async fn a_quic_receipt_moves_the_stamp_and_no_udp_clock() {
    use std::sync::atomic::Ordering;
    let hub =
        crate::transport::quic::upgrade::driver::tests::Harness::server("ack-policy-stamp").await;
    let mut e = single(CAPABLE);
    e.conn = e.conn.with_upgrade_site(&hub.site());
    let time = e.conn.remote_conn.time_source.clone();
    let stamp = e.conn.receipt_stamp_handle();
    let udp_clocks = |e: &End| {
        (
            e.conn.last_received_nanos,
            e.conn.last_inbound_nanos.load(Ordering::Relaxed),
        )
    };
    let before = udp_clocks(&e);
    tokio::time::advance(Duration::from_secs(40)).await;
    assert!(
        stamp.since_last_receipt() >= Duration::from_secs(40),
        "the premise: nothing heard yet"
    );
    e.conn
        .quic_path
        .as_ref()
        .expect("joined")
        .quic_receipt_nanos()
        .store(time.now_nanos(), Ordering::Release);
    assert_eq!(stamp.since_last_receipt(), Duration::ZERO);
    assert_eq!(udp_clocks(&e), before);
}

/// A session starts on `Set` and `Same`, the two outcomes of a promotion the
/// transport takes. A key merely dialled starts nothing, and a promotion refused
/// for another key starts nothing.
#[tokio::test(start_paused = true)]
async fn set_peer_identity_promotes_the_session_on_set_and_same_only() {
    let hub =
        crate::transport::quic::upgrade::driver::tests::Harness::server("ack-policy-identity")
            .await;
    let key = hub.peer.clone();
    let other = TransportKeypair::new().public().clone();
    let promoted = |e: &End| e.conn.quic_path.as_ref().expect("joined").promoted_key();

    // Set, with nothing held.
    let mut e = single(CAPABLE);
    e.conn = e.conn.with_upgrade_site(&hub.site());
    assert_eq!(promoted(&e), None);
    e.conn.set_peer_identity(key.clone());
    assert_eq!(promoted(&e), Some(key.clone()), "Set");
    drop(e);

    // Dialled only, then Same.
    let mut e = single(CAPABLE);
    e.conn = e.conn.with_dialled_key(key.clone());
    e.conn = e.conn.with_upgrade_site(&hub.site());
    assert_eq!(promoted(&e), None, "a dialled key starts nothing");
    e.conn.set_peer_identity(key.clone());
    assert_eq!(promoted(&e), Some(key.clone()), "Same");
    drop(e);

    // Refused: the transport keeps the dialled key and the session stays out.
    let mut e = single(CAPABLE);
    e.conn = e.conn.with_dialled_key(key.clone());
    e.conn = e.conn.with_upgrade_site(&hub.site());
    e.conn.set_peer_identity(other);
    assert_eq!(promoted(&e), None, "Refused");
    assert_eq!(e.conn.peer_identity(), Some(&key));
}

/// A connection opens its upgrade session with a pacer when it has a bandwidth
/// limit, and without one when it has none: `open_session` builds the pacer
/// from the connection's limit.
#[tokio::test(start_paused = true)]
async fn a_session_paces_its_data_only_under_a_limit() {
    for (case, limit) in [("none", None), ("limited", Some(100_000))] {
        let hub = crate::transport::quic::upgrade::driver::tests::Harness::server(&format!(
            "ack-policy-paced-{case}"
        ))
        .await;
        let mut e = single(CAPABLE);
        e.conn.remote_conn.bandwidth_limit = limit;
        e.conn = e.conn.with_upgrade_site(&hub.site());
        assert_eq!(
            e.conn.quic_path.as_ref().expect("a session").paces_data(),
            limit.is_some(),
            "{case}"
        );
    }
}

/// The pacer a session builds runs on the path's clock, the one its paths'
/// send deadlines run on, not the connection's: a 200 kB reservation at a
/// 100 kB/s limit waits about 1.9 s (the burst is 10 kB), and that wait shrinks
/// as the path's virtual clock advances, while the connection's clock (real
/// time here) barely moves.
#[tokio::test(start_paused = true)]
async fn a_sessions_pacer_runs_on_the_path_clock() {
    let hub =
        crate::transport::quic::upgrade::driver::tests::Harness::server("ack-policy-pacer-clock")
            .await;
    let mut e = single(CAPABLE);
    e.conn.remote_conn.bandwidth_limit = Some(100_000);
    e.conn = e.conn.with_upgrade_site(&hub.site());
    let pacer = e
        .conn
        .quic_path
        .as_ref()
        .expect("a session")
        .pacer()
        .expect("a limit paces");
    let first = pacer
        .reserve_within(200_000, Duration::MAX)
        .expect("no limit to refuse at");
    assert!(
        first >= Duration::from_millis(1_850) && first <= Duration::from_millis(1_950),
        "{first:?}"
    );
    hub.time().advance(Duration::from_secs(1));
    let after = pacer
        .reserve_within(0, Duration::MAX)
        .expect("no limit to refuse at");
    assert!(
        after >= Duration::from_millis(850) && after <= Duration::from_millis(950),
        "a second of the path's clock paid a second of the debt: {after:?}"
    );
}

/// Bytes charged to the outbound budget are returned when the stream they
/// were handed to ends, however it ends: through the trait the event loop
/// dispatches on, on a real connection, after delivery, after the receiving
/// side of the wire is gone mid-stream, and after the connection itself is
/// dropped. While a stream is still running its charge is held.
#[tokio::test(start_paused = true)]
async fn charged_stream_bytes_are_returned_when_the_stream_ends() {
    use crate::node::outbound_budget::{OutboundPayloadBudget, SharedPayloadKey};
    use crate::transport::{PeerConnectionApi, StreamSendOutcome};
    use tokio::sync::oneshot;

    let budget = OutboundPayloadBudget::with_caps(1 << 30, 1 << 29);
    let to = addr(2);
    let charge = |n: u8, len: usize| {
        budget
            .try_reserve_shared(to, SharedPayloadKey::for_test(n), len as u64, || {
                Ok::<_, std::convert::Infallible>(vec![n; len])
            })
            .expect("charged")
    };
    async fn settle(budget: &OutboundPayloadBudget) {
        for _ in 0..2000 {
            if budget.node_total() == 0 {
                return;
            }
            tokio::time::advance(Duration::from_millis(10)).await;
            tokio::task::yield_now().await;
        }
    }

    // Completed.
    let mut e = single(CAPABLE);
    let (done, rx) = oneshot::channel();
    PeerConnectionApi::send_stream_data(
        &mut e.conn,
        StreamId::next(),
        charge(1, 200_000),
        None,
        Some(done),
        None,
    )
    .await
    .unwrap();
    assert_eq!(budget.node_total(), 200_000);
    settle(&budget).await;
    assert_eq!(rx.await.unwrap(), StreamSendOutcome::Delivered);
    assert_eq!(budget.node_total(), 0, "returned after delivery");
    assert_eq!(budget.charged_to(to), 0);

    // The receiving side of the wire closes mid-stream. The charge is still
    // held while the stream is running.
    let mut e = single(CAPABLE);
    PeerConnectionApi::send_stream_data(
        &mut e.conn,
        StreamId::next(),
        charge(2, 2_000_000),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    tokio::time::advance(Duration::from_millis(10)).await;
    tokio::task::yield_now().await;
    assert_eq!(budget.node_total(), 2_000_000, "held while streaming");
    drop(e.wire);
    settle(&budget).await;
    assert_eq!(budget.node_total(), 0, "returned after the wire closed");
    assert_eq!(budget.charged_to(to), 0);

    // The connection is dropped mid-stream.
    let mut e = single(CAPABLE);
    PeerConnectionApi::send_stream_data(
        &mut e.conn,
        StreamId::next(),
        charge(3, 2_000_000),
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(budget.node_total(), 2_000_000);
    drop(e);
    settle(&budget).await;
    assert_eq!(
        budget.node_total(),
        0,
        "returned after the connection dropped"
    );
    assert_eq!(budget.charged_to(to), 0);
}

/// Real UDP `PeerConnection` invokes `StreamDeliveryCallback` with actual
/// transferred bytes when `send_stream_data_with_delivery` or
/// `pipe_stream_data_with_delivery` completes, and does not invoke it when
/// the wire closes mid-stream or the inbound pipe source is cancelled (#6171).
#[tokio::test(start_paused = true)]
async fn peer_connection_delivery_callback_fires_on_udp_stream_and_pipe_success_not_failure() {
    use crate::transport::{
        IncomingStream, PeerConnectionApi, StreamHandle, StreamSendOutcome, TransportError,
    };
    use futures::StreamExt;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::sync::oneshot;

    async fn pump_until(pred: impl Fn() -> bool) {
        for _ in 0..2000 {
            if pred() {
                return;
            }
            tokio::time::advance(Duration::from_millis(10)).await;
            tokio::task::yield_now().await;
        }
    }

    // 1. Successful UDP send_stream_data_with_delivery fires with exact payload bytes.
    let mut e = single(CAPABLE);
    let delivered = Arc::new(AtomicU64::new(0));
    let calls = Arc::new(AtomicU64::new(0));
    let (done_tx, done_rx) = oneshot::channel();
    let d = Arc::clone(&delivered);
    let c = Arc::clone(&calls);
    PeerConnectionApi::send_stream_data_with_delivery(
        &mut e.conn,
        StreamId::next(),
        bytes::Bytes::from(vec![0x5Au8; 200_000]),
        None,
        Some(done_tx),
        None,
        Some(Box::new(move |n| {
            d.fetch_add(n, Ordering::Relaxed);
            c.fetch_add(1, Ordering::Release);
        })),
    )
    .await
    .unwrap();
    pump_until(|| calls.load(Ordering::Acquire) >= 1).await;
    assert_eq!(done_rx.await.unwrap(), StreamSendOutcome::Delivered);
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(delivered.load(Ordering::Relaxed), 200_000);

    // 2. Wire closed mid-stream: task finishes with error and callback must NOT fire.
    let mut e = single(CAPABLE);
    let failed_calls = Arc::new(AtomicU64::new(0));
    let fc = Arc::clone(&failed_calls);
    let (done_tx, done_rx) = oneshot::channel();
    PeerConnectionApi::send_stream_data_with_delivery(
        &mut e.conn,
        StreamId::next(),
        bytes::Bytes::from(vec![0x33u8; 2_000_000]),
        None,
        Some(done_tx),
        None,
        Some(Box::new(move |_| {
            fc.fetch_add(1, Ordering::Relaxed);
        })),
    )
    .await
    .unwrap();
    tokio::time::advance(Duration::from_millis(10)).await;
    tokio::task::yield_now().await;
    drop(e.wire);
    let task_res = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                res = e.conn.outbound_stream_futures.next() => break res,
                _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
    })
    .await
    .expect("aborted stream task finishes");
    assert!(
        matches!(task_res, Some(Ok(Err(_)))),
        "aborted UDP stream task must end in Err, got {task_res:?}"
    );
    assert_ne!(done_rx.await.ok(), Some(StreamSendOutcome::Delivered));
    assert_eq!(
        failed_calls.load(Ordering::Relaxed),
        0,
        "aborted UDP stream must not invoke delivery callback"
    );

    // 3. Successful UDP pipe_stream_data_with_delivery fires with exact forwarded bytes.
    let mut e = single(CAPABLE);
    let pipe_payload = vec![0x77u8; 4096];
    let inbound_ok = StreamHandle::new(StreamId::next(), pipe_payload.len() as u64);
    for (idx, chunk) in pipe_payload
        .chunks(super::streaming_buffer::FRAGMENT_PAYLOAD_SIZE)
        .enumerate()
    {
        inbound_ok
            .push_fragment((idx + 1) as u32, bytes::Bytes::copy_from_slice(chunk))
            .unwrap();
    }
    let pipe_delivered = Arc::new(AtomicU64::new(0));
    let pipe_calls = Arc::new(AtomicU64::new(0));
    let pd = Arc::clone(&pipe_delivered);
    let pc = Arc::clone(&pipe_calls);
    PeerConnectionApi::pipe_stream_data_with_delivery(
        &mut e.conn,
        StreamId::next(),
        IncomingStream::from(inbound_ok),
        None,
        None,
        Some(Box::new(move |n| {
            pd.fetch_add(n, Ordering::Relaxed);
            pc.fetch_add(1, Ordering::Release);
        })),
    )
    .await
    .unwrap();
    pump_until(|| pipe_calls.load(Ordering::Acquire) >= 1).await;
    assert_eq!(pipe_calls.load(Ordering::Acquire), 1);
    assert_eq!(pipe_delivered.load(Ordering::Relaxed), 4096);

    // 4. Cancelled inbound pipe source: task finishes with error and callback must NOT fire.
    let mut e = single(CAPABLE);
    let inbound_cancelled = StreamHandle::new(StreamId::next(), 4096);
    inbound_cancelled.cancel();
    let cancelled_calls = Arc::new(AtomicU64::new(0));
    let cc = Arc::clone(&cancelled_calls);
    PeerConnectionApi::pipe_stream_data_with_delivery(
        &mut e.conn,
        StreamId::next(),
        IncomingStream::from(inbound_cancelled),
        None,
        None,
        Some(Box::new(move |_| {
            cc.fetch_add(1, Ordering::Relaxed);
        })),
    )
    .await
    .unwrap();
    let cancelled_res = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                res = e.conn.outbound_stream_futures.next() => break res,
                _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
    })
    .await
    .expect("cancelled UDP pipe task finishes");
    assert!(
        matches!(
            cancelled_res,
            Some(Ok(Err(TransportError::OutboundStreamFailed(_))))
        ),
        "cancelled UDP pipe task must fail with OutboundStreamFailed, got {cancelled_res:?}"
    );
    assert_eq!(
        cancelled_calls.load(Ordering::Relaxed),
        0,
        "cancelled UDP pipe must not invoke delivery callback"
    );
}

/// Drive `conn.recv()` for `duration`, returning `(polls, timeout_checks_delta)`.
async fn count_idle_recv_polls(
    conn: &mut PeerConnection<ChanSocket, RealTime>,
    duration: Duration,
) -> (usize, u64) {
    let checks_before = conn.timeout_checks_run;
    let mut polls = 0usize;
    {
        let recv = conn.recv();
        tokio::pin!(recv);
        let outcome = tokio::time::timeout(
            duration,
            std::future::poll_fn(|cx| {
                polls += 1;
                recv.as_mut().poll(cx)
            }),
        )
        .await;
        assert!(
            outcome.is_err(),
            "idle recv() must not return early during the idle window"
        );
    }
    (polls, conn.timeout_checks_run - checks_before)
}

/// Regression test: an idle `PeerConnection::recv()` with no pending receipts
/// and no packets in flight must not wake every 100 ms (`ack_check` /
/// `rate_update_check`) or every RTO (`resend`). After the single initial rate
/// sync, only the 5 s `timeout_check` should wake the connection while idle.
#[tokio::test(start_paused = true)]
async fn idle_recv_wakes_only_on_timeout_check() {
    let mut e = single(CAPABLE);

    // Let the one-shot initial rate sync at ACK_CHECK_INTERVAL (100 ms) complete.
    assert!(
        e.pump(Duration::from_millis(500)).await.is_none(),
        "idle connection must not yield an inbound message during warmup"
    );

    // Hold the connection completely idle for 10 seconds (2 timeout_check ticks).
    let (total_polls, timeout_checks) =
        count_idle_recv_polls(&mut e.conn, Duration::from_secs(10)).await;

    assert_eq!(
        timeout_checks, 2,
        "5 s timeout_check must fire twice during 10 s idle window"
    );
    assert!(
        total_polls <= 4,
        "idle recv() polled {total_polls} times over 10s; expected <= 4 \
         (initial poll + two 5s timeout_check ticks)"
    );
}

/// Event-driven ACK deadline: inbound packets and duplicate retransmissions
/// are still acknowledged within `ACK_CHECK_INTERVAL`, piggybacking on an
/// outbound short message disarms the pending ACK deadline, and once drained
/// the connection returns to idle (`timeout_check`-only wakeups).
#[tokio::test(start_paused = true)]
async fn event_driven_ack_flushes_within_interval_and_returns_to_idle() {
    let mut e = single(CAPABLE);
    // Let initial one-shot rate sync complete.
    let _ = e.pump(Duration::from_millis(500)).await;
    let _ = e.drain_sent();

    // 1. Fresh inbound ShortMessage -> delivered, then ACKed within ACK_CHECK_INTERVAL.
    e.deliver(10, short(b"hello"), vec![]).await;
    let msg = e.pump(Duration::from_millis(10)).await;
    assert_eq!(msg.as_deref(), Some(&b"hello"[..]));
    assert!(
        e.conn.recv_timers.ack_deadline.is_armed(),
        "receiving a packet must arm ack_deadline even when recv() returns Ok(msg)"
    );

    let _ = e.pump(ACK_CHECK_INTERVAL + Duration::from_millis(20)).await;
    let sent = e.drain_sent();
    assert_eq!(
        receipts_for(&sent, 10),
        1,
        "packet 10 must be acknowledged within ACK_CHECK_INTERVAL"
    );
    assert!(
        !e.conn.recv_timers.ack_deadline.is_armed(),
        "ack_deadline must disarm once pending receipts are flushed"
    );

    // 2. Duplicate retransmission -> re-acked within ACK_CHECK_INTERVAL, not re-delivered.
    e.deliver(10, short(b"hello"), vec![]).await;
    let dup = e.pump(ACK_CHECK_INTERVAL + Duration::from_millis(20)).await;
    assert!(
        dup.is_none(),
        "duplicate packet must not be delivered twice"
    );
    let sent = e.drain_sent();
    assert_eq!(
        receipts_for(&sent, 10),
        1,
        "duplicate packet 10 must be re-acknowledged within ACK_CHECK_INTERVAL"
    );

    // 3. Outbound short message piggybacks pending receipts and disarms ack_deadline.
    e.deliver(11, short(b"piggy"), vec![]).await;
    let msg = e.pump(Duration::from_millis(10)).await;
    assert_eq!(msg.as_deref(), Some(&b"piggy"[..]));
    assert!(e.conn.recv_timers.ack_deadline.is_armed());

    e.conn
        .outbound_short_message(b"reply".to_vec())
        .await
        .expect("outbound short");
    assert!(
        !e.conn.recv_timers.ack_deadline.is_armed(),
        "piggybacking receipts on outbound_short_message must disarm ack_deadline"
    );
    let sent = e.drain_sent();
    assert_eq!(receipts_for(&sent, 11), 1);

    // Acknowledge our own outbound short so flight is also empty, then verify idle polls.
    let out_id = sent
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("outbound short on wire")
        .packet_id;
    e.deliver(12, SymmetricMessagePayload::NoOp, vec![out_id])
        .await;
    let _ = e.pump(Duration::from_millis(50)).await;

    let (total_polls, timeout_checks) =
        count_idle_recv_polls(&mut e.conn, Duration::from_secs(10)).await;
    assert_eq!(timeout_checks, 2);
    assert!(
        total_polls <= 4,
        "connection did not return to idle after ACK/piggyback: {total_polls} polls in 10s"
    );
}

/// Event-driven resend timer: disarmed while idle, woken immediately via
/// `NewFlightSignal` when a packet is sent, retransmits at RTO, and disarms
/// immediately once the final ACK clears flight.
#[tokio::test(start_paused = true)]
async fn event_driven_resend_wakes_on_new_flight_and_disarms_on_ack() {
    let mut e = single(CAPABLE);
    let _ = e.pump(Duration::from_millis(500)).await;
    let _ = e.drain_sent();
    assert!(
        !e.conn.recv_timers.resend.is_armed(),
        "resend timer must be disarmed while flight is empty"
    );

    // Send a tracked packet while resend is disarmed.
    e.conn
        .outbound_short_message(b"ping-payload".to_vec())
        .await
        .expect("send");
    let first_sent = e.drain_sent();
    let pkt_id = first_sent
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("initial packet on wire")
        .packet_id;

    // Pump past the 1 s initial RTO: NewFlightSignal must wake recv() and retransmit.
    let _ = e.pump(Duration::from_millis(1200)).await;
    let resent = e.drain_sent();
    assert!(
        resent.iter().any(|m| m.packet_id == pkt_id),
        "disarmed resend loop must wake via NewFlightSignal and retransmit packet {pkt_id}"
    );
    assert!(
        e.conn.recv_timers.resend.is_armed(),
        "resend timer must remain armed while packet is still unacked"
    );

    // ACK the packet: resend timer must disarm immediately.
    e.deliver(20, SymmetricMessagePayload::NoOp, vec![pkt_id])
        .await;
    let _ = e.pump(Duration::from_millis(50)).await;
    assert!(
        !e.conn.recv_timers.resend.is_armed(),
        "resend timer must disarm immediately when final ACK empties flight"
    );

    let (total_polls, timeout_checks) =
        count_idle_recv_polls(&mut e.conn, Duration::from_secs(10)).await;
    assert_eq!(timeout_checks, 2);
    assert!(
        total_polls <= 4,
        "connection did not return to idle after final ACK: {total_polls} polls in 10s"
    );
}

/// Event-driven rate updates: initial sync runs once and disarms, and a
/// `GlobalBandwidthManager` peer-count change still refreshes an idle
/// connection's pacing rate on the 5 s `timeout_check` without 100 ms polling.
#[tokio::test(start_paused = true)]
async fn event_driven_rate_update_tracks_global_bandwidth_while_idle() {
    let mut e = single(CAPABLE);
    let global = Arc::new(GlobalBandwidthManager::new(400_000, Some(1000)));
    let _conn1 = global.register_connection();
    e.conn.remote_conn.global_bandwidth = Some(Arc::clone(&global));

    // Initial one-shot rate sync at ACK_CHECK_INTERVAL (100 ms).
    let _ = e.pump(Duration::from_millis(200)).await;
    assert_eq!(e.conn.remote_conn.token_bucket.rate(), 400_000);
    assert!(
        !e.conn.recv_timers.rate_update.is_armed(),
        "rate_update must disarm after initial sync"
    );

    // A second connection joins, halving the per-connection share while idle.
    let _conn2 = global.register_connection();
    let _ = e
        .pump(TIMEOUT_CHECK_INTERVAL + Duration::from_millis(100))
        .await;
    assert_eq!(
        e.conn.remote_conn.token_bucket.rate(),
        200_000,
        "5s timeout_check must refresh pacing rate when global_bandwidth changes"
    );
    assert!(
        !e.conn.recv_timers.rate_update.is_armed(),
        "rate_update must stay disarmed while idle"
    );

    let (total_polls, timeout_checks) =
        count_idle_recv_polls(&mut e.conn, Duration::from_secs(10)).await;
    assert_eq!(timeout_checks, 2);
    assert!(
        total_polls <= 4,
        "idle connection with global_bandwidth polled {total_polls} times in 10s"
    );
}

/// Cancellation safety: when `recv()` is genuinely suspended inside
/// `socket.send_to().await` during a resend (1-slot wire channel full) and
/// cancelled, `resend_needs_rearm` is set by production code and the next
/// `recv()` entry re-arms `resend` rather than stranding the packet.
#[tokio::test(start_paused = true)]
async fn cancelled_resend_rearms_on_reentry() {
    let mut e = end_with_wire_capacity(addr(1), addr(2), random_key(), random_key(), CAPABLE, 1);
    // Stop keepalive pings so only our controlled packets occupy the 1-slot wire.
    if let Some(handle) = e.conn.keep_alive_handle.take() {
        handle.abort();
    }
    let _ = e.pump(Duration::from_millis(500)).await;
    let _ = e.drain_sent();

    e.conn
        .outbound_short_message(b"cancel-safe".to_vec())
        .await
        .expect("send");
    let pkt_id = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("initial packet")
        .packet_id;

    // Fill the 1-slot wire so the RTO retransmit blocks inside `send_to().await`.
    e.conn.noop(vec![999]).await.expect("fill 1-slot wire");

    // Pump past the 1 s RTO: `recv()` enters the resend arm, sets
    // `resend_needs_rearm = true`, suspends in `send_to().await`, and is
    // cancelled when `pump` times out.
    let _ = e.pump(Duration::from_millis(1200)).await;
    assert!(
        e.conn.resend_needs_rearm,
        "cancelling recv() mid-resend send_to().await must leave resend_needs_rearm set"
    );
    assert!(
        !e.conn.recv_timers.resend.is_armed(),
        "resend timer was disarmed when the resend arm fired"
    );

    // Unblock the wire: re-entering `recv()` must re-arm via `resend_needs_rearm`
    // (clearing the flag and re-arming `resend` for the backed-off 2 s RTO rather
    // than leaving `resend` disarmed forever).
    let _ = e.drain_sent();
    let _ = e.pump(Duration::from_millis(50)).await;
    assert!(
        !e.conn.resend_needs_rearm,
        "re-entering recv() must consume resend_needs_rearm"
    );
    assert!(
        e.conn.recv_timers.resend.is_armed(),
        "resend_needs_rearm must re-arm resend for the backed-off RTO instead of stranding packet {pkt_id}"
    );

    // Pump past the backed-off 2 s RTO and confirm packet delivery resumes.
    let _ = e.pump(Duration::from_millis(2200)).await;
    let resent = e.drain_sent();
    assert!(
        resent.iter().any(|m| m.packet_id == pkt_id),
        "resend_needs_rearm must recover a cancelled resend without stranding packet {pkt_id}"
    );
}

/// Regression test: when an inbound ACK empties flight while an `EgressCap`
/// retransmit deferral is active, `recv()` must end the deferral run
/// immediately (refunding the booked slot and clearing `refused_since`), not
/// leave the slot leaked or allow a future packet to bypass the cap uncapped.
#[tokio::test(start_paused = true)]
async fn ack_emptying_flight_ends_egress_cap_deferral_run() {
    use crate::transport::egress_cap::{EgressCap, RetxDeferral};
    use crate::transport::sent_packet_tracker::ResendKind;

    let cap_holder: Arc<parking_lot::Mutex<Option<Arc<EgressCap>>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let cap_holder_init = Arc::clone(&cap_holder);
    let mut e = end_with_options(
        addr(1),
        addr(2),
        random_key(),
        random_key(),
        CAPABLE,
        4096,
        Some(Box::new(move |clock| {
            // 100 KB/s cap => 50 KB/s retx share: taking 1200 B every 15 ms
            // (80 KB/s) stays below the 100 KB/s bucket while exhausting the
            // 50 KB/s retransmit share cleanly (triggering RetxRefused::Share).
            let cap = Arc::new(EgressCap::new(100_000, clock));
            *cap_holder_init.lock() = Some(Arc::clone(&cap));
            cap
        })),
        crate::transport::congestion_control::CongestionControlConfig::default(),
        |_| {},
    );
    if let Some(handle) = e.conn.keep_alive_handle.take() {
        handle.abort();
    }
    let cap = cap_holder.lock().clone().expect("cap created");

    let _ = e.pump(Duration::from_millis(200)).await;
    let _ = e.drain_sent();

    // Pre-exhaust the share (keeping the bucket clear of debt).
    while let Ok(take) = cap.try_take_retransmit(1_200) {
        take.sent(1_200);
        tokio::time::advance(Duration::from_millis(15)).await;
    }

    // Send one tracked packet and keep the share exhausted right up to RTO.
    e.conn
        .outbound_short_message(vec![0x5Au8; 600])
        .await
        .expect("send pkt 1");
    let (_, pkt1_raw) = e.wire.try_recv().expect("pkt 1 on wire");
    let pkt1_wire_len = pkt1_raw.len();
    let pkt1_dec = PacketData::<UnknownEncryption>::from_buf(&*pkt1_raw)
        .try_decrypt_sym(&e.outbound_key)
        .expect("decrypt pkt 1");
    let pkt1 = SymmetricMessage::deser(pkt1_dec.data())
        .expect("deser pkt 1")
        .packet_id;

    for _ in 0..49 {
        if let Ok(take) = cap.try_take_retransmit(1_200) {
            take.sent(1_200);
        }
        let _ = e.pump(Duration::from_millis(20)).await;
    }
    // Another peer books 10 KB (200 ms of share) ahead of us so our connection's
    // booked slot stays live across the pump window.
    let mut peer_ahead = RetxDeferral::default();
    let _ = peer_ahead.admit(
        &cap,
        ResendKind::Rto,
        10_000,
        Duration::from_secs(1),
        e.clock.now_nanos(),
    );

    // Pump 40 ms past RTO (well before our booked slot ~200 ms out): resend is
    // refused by the share and books a slot in `retx_deferral`.
    let _ = e.pump(Duration::from_millis(40)).await;
    let booked_slot = e
        .conn
        .retx_deferral
        .booked_slot()
        .expect("deferred resend must book a slot");
    let deferred_after_first = e.conn.telemetry_test_counts.retransmits_deferred;
    assert!(
        deferred_after_first >= 1,
        "expected at least one deferred retransmit"
    );

    // ACK the packet so flight becomes empty: `recv()` must call `end_run(cap)`
    // immediately, refunding the booked slot and clearing `refused_since`.
    e.deliver(50, SymmetricMessagePayload::NoOp, vec![pkt1])
        .await;
    let _ = e.pump(Duration::from_millis(10)).await;
    assert!(
        !e.conn.recv_timers.resend.is_armed(),
        "resend timer must disarm when flight empties"
    );
    assert_eq!(
        e.conn.retx_deferral.booked_slot(),
        None,
        "flight-emptying ACK must clear and refund the booked deferral slot"
    );

    // Prove the refunded share slot is available to another connection at the
    // exact same slot position.
    let mut other = RetxDeferral::default();
    let _ = other.admit(
        &cap,
        ResendKind::Rto,
        pkt1_wire_len,
        Duration::from_secs(1),
        e.clock.now_nanos(),
    );
    assert_eq!(
        other.booked_slot(),
        Some(booked_slot),
        "refunded slot must be handed back to the cap's retransmit share"
    );
    other.end_run(Some(&cap));
    peer_ahead.end_run(Some(&cap));

    // Also prove `refused_since` was cleared: advance past 1x RTO, send a second
    // packet, exhaust the share right before its RTO (which grew after pkt1's
    // ~1 s RTT sample), and verify its first RTO refusal is deferred rather than
    // bypassing the cap as `Uncapped`.
    let rto2 = e.conn.remote_conn.sent_tracker.lock().effective_rto();
    tokio::time::advance(rto2 + Duration::from_secs(1)).await;
    while let Ok(take) = cap.try_take_retransmit(1_200) {
        take.sent(1_200);
        tokio::time::advance(Duration::from_millis(15)).await;
    }
    e.conn
        .outbound_short_message(vec![0xA5u8; 600])
        .await
        .expect("send pkt 2");
    let _ = e.drain_sent();
    // Step in 5 ms increments (at 50 KB/s share, 5 ms refills only 250 B, so
    // remaining share stays < 450 B < 653 B and neither TlpProbe nor RTO can
    // slip through).
    let steps = (rto2.as_millis() as usize / 5) + 4;
    for _ in 0..steps {
        while let Ok(take) = cap.try_take_retransmit(200) {
            take.sent(200);
        }
        let _ = e.pump(Duration::from_millis(5)).await;
        if e.conn.telemetry_test_counts.retransmits_deferred > deferred_after_first
            || e.conn.telemetry_test_counts.retransmits_uncapped > 0
        {
            break;
        }
    }
    assert_eq!(
        e.conn.telemetry_test_counts.retransmits_uncapped, 0,
        "stale refused_since must not let a later packet bypass the cap uncapped"
    );
    assert!(
        e.conn.telemetry_test_counts.retransmits_deferred > deferred_after_first,
        "second packet must be deferred cleanly under a fresh deferral run"
    );
}

/// Regression test: a partial ACK that records the first SRTT sample (enabling
/// TLP) or resets `rto_backoff` must pull `recv_timers.resend` earlier so the
/// remaining in-flight packet does not wait at a stale distant deadline.
#[tokio::test(start_paused = true)]
async fn partial_ack_tightens_resend_deadline_on_first_rtt_and_backoff_reset() {
    // Case A: First SRTT sample enables TLP (~100 ms) while `resend` was armed
    // for the 1 s initial RTO.
    let mut e = single(CAPABLE);
    if let Some(handle) = e.conn.keep_alive_handle.take() {
        handle.abort();
    }
    let _ = e.pump(Duration::from_millis(200)).await;
    let _ = e.drain_sent();

    e.conn
        .outbound_short_message(b"pkt-1".to_vec())
        .await
        .expect("send pkt 1");
    let pkt1 = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt 1")
        .packet_id;

    let _ = e.pump(Duration::from_millis(10)).await;
    e.conn
        .outbound_short_message(b"pkt-2".to_vec())
        .await
        .expect("send pkt 2");
    let pkt2 = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt 2")
        .packet_id;

    // ACK pkt1 at 50 ms RTT: establishes SRTT = 50 ms, so pkt2's TLP (2 * 50 ms
    // = 100 ms from send) is due well before the 1 s initial RTO.
    let _ = e.pump(Duration::from_millis(40)).await;
    e.deliver(60, SymmetricMessagePayload::NoOp, vec![pkt1])
        .await;
    let _ = e.pump(Duration::from_millis(200)).await;
    let sent = e.drain_sent();
    assert!(
        sent.iter().any(|m| m.packet_id == pkt2),
        "partial ACK setting first SRTT must pull resend earlier to fire TLP for pkt {pkt2} well before 1 s"
    );

    // Case B: Backoff reset. Let a fresh connection back off to 4 s RTO (two
    // expiries), send pkt_b while pkt_a is still pending, then ACK pkt_a.
    // `rto_backoff` resets to 1, so pkt_b must retransmit near 1 s rather than 4 s.
    let mut e2 = single(CAPABLE);
    if let Some(handle) = e2.conn.keep_alive_handle.take() {
        handle.abort();
    }
    let _ = e2.pump(Duration::from_millis(200)).await;
    let _ = e2.drain_sent();

    e2.conn
        .outbound_short_message(b"pkt-a".to_vec())
        .await
        .expect("send pkt_a");
    let pkt_a = e2
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt_a")
        .packet_id;

    // Two RTO timeouts (1 s + 2 s) push effective RTO to 4 s.
    let _ = e2.pump(Duration::from_millis(3200)).await;
    let _ = e2.drain_sent();

    // Send pkt_b while pkt_a is still pending (so `resend` is parked ~4 s out).
    e2.conn
        .outbound_short_message(b"pkt-b".to_vec())
        .await
        .expect("send pkt_b");
    let pkt_b = e2
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt_b")
        .packet_id;

    // ACK pkt_a (resets rto_backoff from 4 -> 1, pulling pkt_b's RTO back to 1 s).
    e2.deliver(70, SymmetricMessagePayload::NoOp, vec![pkt_a])
        .await;
    let _ = e2.pump(Duration::from_millis(1200)).await;
    let sent2 = e2.drain_sent();
    assert!(
        sent2.iter().any(|m| m.packet_id == pkt_b),
        "partial ACK resetting rto_backoff must pull resend earlier so pkt {pkt_b} retransmits near 1 s instead of 4 s"
    );
}

/// Event-driven rate update throttle: when an ACK triggers
/// `maybe_update_pacing_rate` inside the `[50 ms, 500 ms]` RTT-adaptive
/// throttle window, `rate_update` arms for the end of the window and applies
/// the pending rate change once the window elapses without further ACKs.
#[tokio::test(start_paused = true)]
async fn deferred_rate_update_fires_after_rtt_throttle_window() {
    let mut e = single(CAPABLE);
    let global = Arc::new(GlobalBandwidthManager::new(600_000, Some(1000)));
    let _c1 = global.register_connection();
    e.conn.remote_conn.global_bandwidth = Some(Arc::clone(&global));

    // Initial sync sets rate to 600_000 at t = 100 ms.
    let _ = e.pump(Duration::from_millis(110)).await;
    assert_eq!(e.conn.remote_conn.token_bucket.rate(), 600_000);
    assert!(!e.conn.recv_timers.rate_update.is_armed());

    // Send a packet and ACK it 10 ms later (well inside the 50 ms minimum
    // throttle window) after a second peer halves the global share to 300_000.
    e.conn
        .outbound_short_message(b"throttle-check".to_vec())
        .await
        .expect("send");
    let pkt_id = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("packet")
        .packet_id;
    let _c2 = global.register_connection();
    e.deliver(80, SymmetricMessagePayload::NoOp, vec![pkt_id])
        .await;
    let _ = e.pump(Duration::from_millis(10)).await;

    assert_eq!(
        e.conn.remote_conn.token_bucket.rate(),
        600_000,
        "rate update must be throttled inside the 50 ms window"
    );
    assert!(
        e.conn.recv_timers.rate_update.is_armed(),
        "throttled update must arm one-shot rate_update deadline"
    );

    // Advance past the throttle window (500 ms max) with no further ACKs.
    let _ = e.pump(Duration::from_millis(600)).await;
    assert_eq!(
        e.conn.remote_conn.token_bucket.rate(),
        300_000,
        "deferred rate_update must fire and apply the new rate once the throttle window ends"
    );
    assert!(
        !e.conn.recv_timers.rate_update.is_armed(),
        "rate_update must disarm after applying the deferred update"
    );
}

/// Resuming outbound traffic after idle must sync:
/// 1. BBR cold-start pacing recovery triggered inside `on_send` (via `NewFlightSignal`), and
/// 2. Any `GlobalBandwidthManager` share change before starting an outbound stream.
#[tokio::test(start_paused = true)]
async fn bbr_cold_start_and_global_limit_sync_on_outbound_resume() {
    use crate::transport::congestion_control::{
        CongestionControlAlgorithm, CongestionControlConfig,
    };

    let mut e = end_with_options(
        addr(1),
        addr(2),
        random_key(),
        random_key(),
        CAPABLE,
        4096,
        None,
        CongestionControlConfig::new(CongestionControlAlgorithm::Bbr),
        |_| {},
    );
    let _ = e.pump(Duration::from_millis(200)).await;
    let _ = e.drain_sent();

    // Drive 6 slow ACK rounds (~500 B in 200 ms -> ~2.5 KB/s) so BBR exits
    // Startup (which floors pacing at 25 MB/s for 3 plateau rounds) and Drain,
    // entering ProbeBW with a pacing rate well below 1 MB/s.
    for round in 0..6u32 {
        e.conn
            .outbound_short_message(vec![0x11u8; 500])
            .await
            .expect("send slow pkt");
        let pkt = e
            .drain_sent()
            .iter()
            .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
            .expect("slow pkt")
            .packet_id;
        let _ = e.pump(Duration::from_millis(200)).await;
        e.deliver(90 + round, SymmetricMessagePayload::NoOp, vec![pkt])
            .await;
        let _ = e.pump(Duration::from_millis(50)).await;
    }
    let _ = e.pump(Duration::from_millis(600)).await;
    assert!(
        e.conn.remote_conn.token_bucket.rate() < 500_000,
        "BBR should pace well below 1 MB/s after exiting Startup on slow delivery, got {}",
        e.conn.remote_conn.token_bucket.rate()
    );

    // Stay idle for 12 s (past BBR's 10 s MIN_RTT_FILTER_WINDOW, well under 120 s
    // idle timeout) so BBR's bandwidth samples expire.
    let _ = e.pump(Duration::from_secs(12)).await;

    // Send a new packet into empty flight: `on_send` restores BBR's 1 MB/s
    // cold-start pacing rate and raises `NewFlightSignal`; `recv()` must sync
    // `token_bucket` immediately without waiting for an ACK or 5 s timeout_check.
    e.conn
        .outbound_short_message(b"wake-bbr".to_vec())
        .await
        .expect("send resume pkt");
    let _ = e.drain_sent();
    let _ = e.pump(Duration::from_millis(20)).await;
    assert!(
        e.conn.remote_conn.token_bucket.rate() >= 1_000_000,
        "NewFlightSignal wake must sync BBR cold-start recovery (>= 1 MB/s), got {}",
        e.conn.remote_conn.token_bucket.rate()
    );

    // Part 2: Global bandwidth share change before spawning an outbound stream.
    let mut e2 = single(CAPABLE);
    let global = Arc::new(GlobalBandwidthManager::new(400_000, Some(1000)));
    let _c1 = global.register_connection();
    e2.conn.remote_conn.global_bandwidth = Some(Arc::clone(&global));
    let _ = e2.pump(Duration::from_millis(200)).await;
    assert_eq!(e2.conn.remote_conn.token_bucket.rate(), 400_000);

    // Second peer joins while idle; wait past the 500 ms throttle window (well
    // under the 5 s timeout_check) and start an outbound stream.
    let _c2 = global.register_connection();
    tokio::time::advance(Duration::from_millis(600)).await;
    e2.conn
        .send_serialized(vec![0xCDu8; MAX_DATA_SIZE * 2])
        .await
        .expect("start outbound stream");
    assert_eq!(
        e2.conn.remote_conn.token_bucket.rate(),
        200_000,
        "outbound stream startup must sync changed global_bandwidth before waiting for timeout_check"
    );
}

/// Even while completely idle (no `get_receipts()` or inbound traffic), the
/// 5 s `timeout_check` cleans up expired `received_tracker` dedup entries past
/// `RETAIN_TIME` (60 s).
#[tokio::test(start_paused = true)]
async fn idle_timeout_check_cleans_up_received_dedup_window() {
    let mut e = single(CAPABLE);
    let _ = e.pump(Duration::from_millis(200)).await;

    e.deliver(42, short(b"first"), vec![]).await;
    let msg = e.pump(Duration::from_millis(10)).await;
    assert_eq!(msg.as_deref(), Some(&b"first"[..]));
    let _ = e.pump(ACK_CHECK_INTERVAL + Duration::from_millis(20)).await;
    assert_eq!(
        e.conn.received_tracker.dedup_len(),
        1,
        "packet 42 must remain in dedup window immediately after ACK flush"
    );

    // Stay completely idle past RETAIN_TIME (60 s) + TIMEOUT_CHECK_INTERVAL (5 s),
    // still well under the 120 s connection idle timeout.
    let _ = e.pump(Duration::from_secs(66)).await;
    assert_eq!(
        e.conn.received_tracker.dedup_len(),
        0,
        "5 s timeout_check must expire received_tracker dedup entries past RETAIN_TIME while idle"
    );
}

/// If a `RemoteConnection` already has pending packets in `sent_tracker` at
/// `PeerConnection::new`, `recv_timers.resend` is armed immediately and
/// retransmits them without requiring a new `NewFlightSignal` transition.
#[tokio::test(start_paused = true)]
async fn prepopulated_sent_tracker_arms_resend_at_construction() {
    let outbound = random_key();
    let prepop_packet = SymmetricMessage::serialize_msg_to_packet_data(
        77,
        short(b"prepopulated"),
        &outbound.1,
        vec![],
    )
    .expect("encrypt prepop packet");
    let prepop_bytes: Box<[u8]> = prepop_packet.data().into();

    let mut e = end_with_options(
        addr(1),
        addr(2),
        outbound,
        random_key(),
        CAPABLE,
        4096,
        None,
        crate::transport::congestion_control::CongestionControlConfig::default(),
        move |tracker| {
            tracker.report_sent_packet(77, prepop_bytes);
            // Drain the empty->non-empty `NewFlightSignal` so retransmission
            // genuinely requires `PeerConnection::new` to arm `resend` rather
            // than waking via `new_flight`.
            let waker = std::task::Waker::noop();
            let mut cx = std::task::Context::from_waker(waker);
            assert!(tracker.new_flight_signal().poll_take(&mut cx).is_ready());
        },
    );
    assert!(
        e.conn.recv_timers.resend.is_armed(),
        "pre-populated sent_tracker must arm resend at PeerConnection::new"
    );

    let _ = e.pump(Duration::from_millis(1200)).await;
    let sent = e.drain_sent();
    assert!(
        sent.iter().any(|m| m.packet_id == 77),
        "pre-populated packet 77 must be retransmitted at RTO"
    );
}

/// Regression test for partial ACKs under an active `EgressCap` deferral run:
/// 1. A duplicate ACK or partial ACK for a non-head packet while the deferred
///    head packet is overdue must NOT clobber the booked slot or inflate
///    `retransmits_deferred`.
/// 2. A partial ACK acknowledging the deferred head packet while only non-due
///    packets remain must end the deferral run immediately (refunding the
///    booked slot and clearing `refused_since` so the next packet's first RTO
///    is deferred rather than bypassing the cap uncapped).
#[tokio::test(start_paused = true)]
async fn partial_ack_preserves_egress_cap_deferral_and_ends_run_when_head_acked() {
    use crate::transport::egress_cap::{EgressCap, RetxDeferral};
    use crate::transport::sent_packet_tracker::ResendKind;

    let cap_holder: Arc<parking_lot::Mutex<Option<Arc<EgressCap>>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let cap_holder_init = Arc::clone(&cap_holder);
    let mut e = end_with_options(
        addr(1),
        addr(2),
        random_key(),
        random_key(),
        CAPABLE,
        4096,
        Some(Box::new(move |clock| {
            let cap = Arc::new(EgressCap::new(100_000, clock));
            *cap_holder_init.lock() = Some(Arc::clone(&cap));
            cap
        })),
        crate::transport::congestion_control::CongestionControlConfig::default(),
        |_| {},
    );
    if let Some(handle) = e.conn.keep_alive_handle.take() {
        handle.abort();
    }
    let cap = cap_holder.lock().clone().expect("cap created");

    let _ = e.pump(Duration::from_millis(200)).await;
    let _ = e.drain_sent();

    while let Ok(take) = cap.try_take_retransmit(1_200) {
        take.sent(1_200);
        tokio::time::advance(Duration::from_millis(15)).await;
    }

    // Send pkt1 (head) and pkt2 (non-head, sent at the same time).
    e.conn
        .outbound_short_message(vec![0x11u8; 600])
        .await
        .expect("send pkt 1");
    let (_, pkt1_raw) = e.wire.try_recv().expect("pkt 1 on wire");
    let pkt1_wire_len = pkt1_raw.len();
    let pkt1_dec = PacketData::<UnknownEncryption>::from_buf(&*pkt1_raw)
        .try_decrypt_sym(&e.outbound_key)
        .expect("decrypt pkt 1");
    let pkt1 = SymmetricMessage::deser(pkt1_dec.data())
        .expect("deser pkt 1")
        .packet_id;

    e.conn
        .outbound_short_message(vec![0x22u8; 600])
        .await
        .expect("send pkt 2");
    let pkt2 = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt 2 on wire")
        .packet_id;

    // Advance close to pkt1's 1 s RTO while keeping the share spent.
    for _ in 0..49 {
        if let Ok(take) = cap.try_take_retransmit(1_200) {
            take.sent(1_200);
        }
        let _ = e.pump(Duration::from_millis(20)).await;
    }
    // Book 10 KB (200 ms) ahead so pkt1's booked slot is ~200 ms out.
    let mut peer_ahead = RetxDeferral::default();
    let _ = peer_ahead.admit(
        &cap,
        ResendKind::Rto,
        10_000,
        Duration::from_secs(1),
        e.clock.now_nanos(),
    );

    // Hit pkt1's RTO: deferred and books a slot.
    let _ = e.pump(Duration::from_millis(40)).await;
    let booked_slot = e
        .conn
        .retx_deferral
        .booked_slot()
        .expect("pkt 1 must book a deferral slot");
    let deferred_before = e.conn.telemetry_test_counts.retransmits_deferred;
    assert_eq!(deferred_before, 1);

    // Send pkt3 now (fresh, non-due for > 1 s) while pkt1 is deferred.
    e.conn
        .outbound_short_message(vec![0x33u8; 600])
        .await
        .expect("send pkt 3");
    let _ = e.drain_sent();

    // 1. Partial ACK for non-head pkt2 + duplicate receipt while pkt1 is still
    //    overdue and deferred: must NOT clobber the booked slot or trigger a
    //    premature resend check.
    e.deliver(60, SymmetricMessagePayload::NoOp, vec![pkt2, 9999])
        .await;
    let _ = e.pump(Duration::from_millis(10)).await;
    assert_eq!(
        e.conn.telemetry_test_counts.retransmits_deferred, deferred_before,
        "partial/duplicate ACK while deferred head is overdue must not clobber booked-slot timer"
    );
    assert_eq!(
        e.conn.retx_deferral.booked_slot(),
        Some(booked_slot),
        "booked slot must remain intact while deferred head pkt1 is still pending"
    );

    // 2. Partial ACK for deferred head pkt1 while fresh pkt3 remains in flight:
    //    nothing is due now, so `recv()` must end the deferral run immediately
    //    (refunding pkt1's booked slot and clearing `refused_since`).
    e.deliver(61, SymmetricMessagePayload::NoOp, vec![pkt1])
        .await;
    let _ = e.pump(Duration::from_millis(10)).await;
    assert_eq!(
        e.conn.retx_deferral.booked_slot(),
        None,
        "partial ACK clearing deferred head while only future packets remain must end deferral run"
    );
    let mut other = RetxDeferral::default();
    let _ = other.admit(
        &cap,
        ResendKind::Rto,
        pkt1_wire_len,
        Duration::from_secs(1),
        e.clock.now_nanos(),
    );
    assert_eq!(
        other.booked_slot(),
        Some(booked_slot),
        "refunded slot must be handed back to the share immediately"
    );
    other.end_run(Some(&cap));
    peer_ahead.end_run(Some(&cap));

    // Step to pkt3's RTO while keeping share below pkt3's size: pkt3's first
    // RTO must be deferred cleanly under a fresh run, NOT sent uncapped due to
    // pkt1's stale `refused_since`.
    let rto3 = e.conn.remote_conn.sent_tracker.lock().effective_rto();
    let steps = (rto3.as_millis() as usize / 5) + 4;
    for _ in 0..steps {
        while let Ok(take) = cap.try_take_retransmit(200) {
            take.sent(200);
        }
        let _ = e.pump(Duration::from_millis(5)).await;
        if e.conn.telemetry_test_counts.retransmits_deferred > deferred_before
            || e.conn.telemetry_test_counts.retransmits_uncapped > 0
        {
            break;
        }
    }
    assert_eq!(
        e.conn.telemetry_test_counts.retransmits_uncapped, 0,
        "cleared refused_since must not allow pkt3's first RTO to bypass the cap uncapped"
    );
    assert!(
        e.conn.telemetry_test_counts.retransmits_deferred > deferred_before,
        "pkt3's first RTO must be deferred cleanly under a fresh deferral run"
    );
}

/// `DeadlineSleep` allocates its underlying `sleep_until_cancelable` lazily
/// inside `poll_fire`, reuses it while the deadline is unchanged, cancels
/// superseded or disarmed wakeups cleanly in `VirtualTime`, and avoids
/// touching the clock when armed/re-armed/disarmed outside a poll.
#[test]
fn deadline_sleep_allocates_sleep_lazily_and_reuses_unchanged_deadline() {
    use crate::simulation::VirtualTime;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Waker};

    #[derive(Clone)]
    struct CountingTime {
        inner: VirtualTime,
        cancelable_sleeps: Arc<AtomicUsize>,
        other_sleeps: Arc<AtomicUsize>,
    }

    impl TimeSource for CountingTime {
        fn now_nanos(&self) -> u64 {
            self.inner.now_nanos()
        }

        fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            self.other_sleeps.fetch_add(1, Ordering::Relaxed);
            self.inner.sleep(duration)
        }

        fn sleep_until(&self, deadline_nanos: u64) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            self.other_sleeps.fetch_add(1, Ordering::Relaxed);
            self.inner.sleep_until(deadline_nanos)
        }

        fn sleep_cancelable(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            self.other_sleeps.fetch_add(1, Ordering::Relaxed);
            self.inner.sleep_cancelable(duration)
        }

        fn sleep_until_cancelable(
            &self,
            deadline_nanos: u64,
        ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            self.cancelable_sleeps.fetch_add(1, Ordering::Relaxed);
            self.inner.sleep_until_cancelable(deadline_nanos)
        }

        fn timeout<F, T>(
            &self,
            duration: Duration,
            future: F,
        ) -> Pin<Box<dyn Future<Output = Option<T>> + Send>>
        where
            F: Future<Output = T> + Send + 'static,
            T: Send + 'static,
        {
            self.inner.timeout(duration, future)
        }
    }

    let cancelable_sleeps = Arc::new(AtomicUsize::new(0));
    let other_sleeps = Arc::new(AtomicUsize::new(0));
    let vt = VirtualTime::new();
    let time = CountingTime {
        inner: vt.clone(),
        cancelable_sleeps: Arc::clone(&cancelable_sleeps),
        other_sleeps: Arc::clone(&other_sleeps),
    };
    let mut timer = DeadlineSleep::new(time);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    // Arm, tighten, and disarm without polling: zero sleep allocations.
    timer.arm_at(500_000_000);
    timer.arm_no_later_than(200_000_000);
    timer.disarm();
    assert_eq!(cancelable_sleeps.load(Ordering::Relaxed), 0);
    assert_eq!(other_sleeps.load(Ordering::Relaxed), 0);
    assert_eq!(timer.poll_fire(&mut cx), Poll::Pending);
    assert_eq!(vt.pending_wakeup_count(), 0);

    // Arm and poll twice with unchanged deadline: one cancelable sleep reused.
    timer.arm_at(500_000_000);
    assert_eq!(timer.poll_fire(&mut cx), Poll::Pending);
    assert_eq!(timer.poll_fire(&mut cx), Poll::Pending);
    assert_eq!(cancelable_sleeps.load(Ordering::Relaxed), 1);
    assert_eq!(other_sleeps.load(Ordering::Relaxed), 0);
    assert_eq!(vt.next_wakeup_deadline(), Some(500_000_000));

    // Pulling deadline earlier cancels the 500 ms wakeup and registers 200 ms.
    timer.arm_no_later_than(200_000_000);
    assert_eq!(timer.poll_fire(&mut cx), Poll::Pending);
    assert_eq!(cancelable_sleeps.load(Ordering::Relaxed), 2);
    assert_eq!(vt.pending_wakeup_count(), 1);
    assert_eq!(vt.next_wakeup_deadline(), Some(200_000_000));

    // Advancing past the deadline fires and leaves zero pending wakeups.
    vt.advance(Duration::from_millis(250));
    assert_eq!(timer.poll_fire(&mut cx), Poll::Ready(()));
    assert!(!timer.is_armed());
    assert_eq!(vt.pending_wakeup_count(), 0);
    assert_eq!(vt.next_wakeup_deadline(), None);
    assert_eq!(timer.poll_fire(&mut cx), Poll::Pending);
    assert_eq!(cancelable_sleeps.load(Ordering::Relaxed), 2);

    // Arming, polling, then disarming removes the VirtualTime wakeup cleanly.
    timer.arm_at(900_000_000);
    assert_eq!(timer.poll_fire(&mut cx), Poll::Pending);
    assert_eq!(vt.pending_wakeup_count(), 1);
    timer.disarm();
    assert_eq!(vt.pending_wakeup_count(), 0);
    assert_eq!(vt.next_wakeup_deadline(), None);
    assert_eq!(other_sleeps.load(Ordering::Relaxed), 0);
}

/// When an ACK clears the deferred head packet while the next pending packet's
/// TLP probe is already due (`tlp_deadline <= now < rto_deadline`), `recv()`
/// must still end the `RetxDeferral` run (because `RetxDeferral` only defers
/// RTOs, never TLP probes), refund the booked slot immediately, and clear
/// `refused_since` so the new head's first RTO cannot bypass the cap uncapped.
#[tokio::test(start_paused = true)]
async fn ack_of_deferred_head_with_tlp_due_new_head_ends_deferral_run() {
    use crate::transport::egress_cap::{EgressCap, RetxDeferral};
    use crate::transport::sent_packet_tracker::ResendKind;

    let cap_holder: Arc<parking_lot::Mutex<Option<Arc<EgressCap>>>> =
        Arc::new(parking_lot::Mutex::new(None));
    let cap_holder_init = Arc::clone(&cap_holder);
    let mut e = end_with_options(
        addr(1),
        addr(2),
        random_key(),
        random_key(),
        CAPABLE,
        4096,
        Some(Box::new(move |clock| {
            let cap = Arc::new(EgressCap::new(100_000, clock));
            *cap_holder_init.lock() = Some(Arc::clone(&cap));
            cap
        })),
        crate::transport::congestion_control::CongestionControlConfig::default(),
        |_| {},
    );
    if let Some(handle) = e.conn.keep_alive_handle.take() {
        handle.abort();
    }
    let cap = cap_holder.lock().clone().expect("cap created");

    let _ = e.pump(Duration::from_millis(200)).await;
    let _ = e.drain_sent();

    // Establish a 20 ms RTT sample so PTO = 40 ms and RTO = 500 ms (MIN_RTO).
    e.conn
        .outbound_short_message(vec![0x10u8; 20])
        .await
        .expect("send pkt0");
    let pkt0 = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt0 on wire")
        .packet_id;
    let _ = e.pump(Duration::from_millis(20)).await;
    e.deliver(50, SymmetricMessagePayload::NoOp, vec![pkt0])
        .await;
    let _ = e.pump(Duration::from_millis(5)).await;
    assert!(
        e.conn
            .remote_conn
            .sent_tracker
            .lock()
            .smoothed_rtt()
            .is_some()
    );

    // Send pkt1 (600 B) and let its TLP probe fire at +40 ms so its RTO lands
    // ~500 ms later. Drain the initial cap burst window beforehand so pkt1's
    // RTO hits `RetxRefused::Share` cleanly.
    while let Ok(take) = cap.try_take_retransmit(1_200) {
        take.sent(1_200);
        tokio::time::advance(Duration::from_millis(15)).await;
    }
    e.conn
        .outbound_short_message(vec![0x11u8; 600])
        .await
        .expect("send pkt1");
    let (_, pkt1_raw) = e.wire.try_recv().expect("pkt1 on wire");
    let pkt1_wire_len = pkt1_raw.len();
    let pkt1_dec = PacketData::<UnknownEncryption>::from_buf(&*pkt1_raw)
        .try_decrypt_sym(&e.outbound_key)
        .expect("decrypt pkt1");
    let pkt1 = SymmetricMessage::deser(pkt1_dec.data())
        .expect("deser pkt1")
        .packet_id;
    let _ = e.pump(Duration::from_millis(60)).await;
    let _ = e.drain_sent();

    // Advance ~380 ms after pkt1's TLP refresh and send pkt2 (600 B): by the
    // time pkt1 hits its RTO (~100 ms later), pkt2's TLP (40 ms) will ALREADY
    // be overdue while pkt2's RTO (500 ms) is still ~400 ms in the future.
    // Drain the cap bucket along the way so pkt1 hits `RetxRefused::Share`.
    for _ in 0..19 {
        while let Ok(take) = cap.try_take_retransmit(200) {
            take.sent(200);
        }
        let _ = e.pump(Duration::from_millis(20)).await;
    }
    let pkt2_sent_nanos = e.clock.now_nanos();
    e.conn
        .outbound_short_message(vec![0x22u8; 600])
        .await
        .expect("send pkt2");
    let _ = e.drain_sent();

    // Drain any remaining share budget and book a peer ahead so pkt1 hits
    // `RetxRefused::Share` on its RTO.
    let mut peer_ahead = RetxDeferral::default();
    let mut booked_slot = None;
    for _ in 0..40 {
        while let Ok(take) = cap.try_take_retransmit(200) {
            take.sent(200);
        }
        if peer_ahead.booked_slot().is_none() {
            let _ = peer_ahead.admit(
                &cap,
                ResendKind::Rto,
                10_000,
                Duration::from_secs(1),
                e.clock.now_nanos(),
            );
        }
        let _ = e.pump(Duration::from_millis(5)).await;
        if let Some(slot) = e.conn.retx_deferral.booked_slot() {
            booked_slot = Some(slot);
            break;
        }
    }
    let booked_slot = booked_slot.expect("pkt1 RTO must be deferred with a booked share slot");
    let deferred_before = e.conn.telemetry_test_counts.retransmits_deferred;
    assert_eq!(deferred_before, 1);

    // Confirm pkt2 currently has `tlp_deadline <= now < rto_deadline` right
    // before pkt1 is ACKed (so `earliest_deadline <= now < rto_deadline` when
    // the ACK promotes pkt2 to head).
    let now_before_ack = e.clock.now_nanos();
    let (pto_nanos, rto_nanos) = {
        let tracker = e.conn.remote_conn.sent_tracker.lock();
        (
            tracker
                .probe_timeout()
                .expect("SRTT established")
                .as_nanos() as u64,
            tracker.effective_rto().as_nanos() as u64,
        )
    };
    let pkt2_tlp = pkt2_sent_nanos + pto_nanos;
    let pkt2_rto = pkt2_sent_nanos + rto_nanos;
    assert!(
        pkt2_tlp <= now_before_ack && now_before_ack < pkt2_rto,
        "precondition: pkt2 must have tlp_deadline <= now < rto_deadline \
         (tlp={pkt2_tlp}, now={now_before_ack}, rto={pkt2_rto})"
    );

    // Keep share drained across the ACK so pkt2's immediate TLP probe cannot
    // take budget, then ACK pkt1.
    while let Ok(take) = cap.try_take_retransmit(200) {
        take.sent(200);
    }
    e.deliver(51, SymmetricMessagePayload::NoOp, vec![pkt1])
        .await;
    let _ = e.pump(Duration::from_millis(1)).await;

    // Deferral run must already be ended, `refused_since` cleared, and its
    // booked slot refunded immediately!
    let rto2 = e.conn.remote_conn.sent_tracker.lock().effective_rto();
    assert!(
        !e.conn.retx_deferral.is_active(),
        "ACK clearing deferred head when new head has tlp<=now<rto must clear refused_since"
    );
    assert_eq!(
        e.conn.retx_deferral.uncapped_deadline_nanos(rto2),
        None,
        "cleared refused_since must remove the stale uncapped deadline"
    );
    assert_eq!(
        e.conn.retx_deferral.booked_slot(),
        None,
        "ACK clearing deferred head when new head has tlp<=now<rto must end deferral run"
    );
    let mut other = RetxDeferral::default();
    let _ = other.admit(
        &cap,
        ResendKind::Rto,
        pkt1_wire_len,
        Duration::from_secs(1),
        e.clock.now_nanos(),
    );
    assert_eq!(
        other.booked_slot(),
        Some(booked_slot),
        "refunded slot must be handed back to the share immediately"
    );
    other.end_run(Some(&cap));
    peer_ahead.end_run(Some(&cap));

    // Advance to pkt2's RTO while keeping share below pkt2's size: pkt2's first
    // RTO must be deferred cleanly under a fresh run, NOT sent uncapped.
    let steps = (rto2.as_millis() as usize / 5) + 4;
    for _ in 0..steps {
        while let Ok(take) = cap.try_take_retransmit(200) {
            take.sent(200);
        }
        let _ = e.pump(Duration::from_millis(5)).await;
        if e.conn.telemetry_test_counts.retransmits_deferred > deferred_before
            || e.conn.telemetry_test_counts.retransmits_uncapped > 0
        {
            break;
        }
    }
    assert_eq!(
        e.conn.telemetry_test_counts.retransmits_uncapped, 0,
        "cleared refused_since must not allow pkt2's first RTO to bypass the cap uncapped"
    );
    assert!(
        e.conn.telemetry_test_counts.retransmits_deferred > deferred_before,
        "pkt2's first RTO must be deferred cleanly under a fresh deferral run"
    );
}

/// When `resend` is inside an active `RESEND_YIELD_DELAY` cooldown (e.g. after
/// a send error on a retransmit), a partial ACK that resets `rto_backoff` with
/// an already-overdue follower packet must NOT clobber `resend_yield_until` by
/// pulling `resend` earlier than `yield_floor`; the follower must wait for the
/// yield window to elapse and then retransmit cleanly.
#[tokio::test(start_paused = true)]
async fn partial_ack_during_resend_yield_window_preserves_yield_floor() {
    use std::sync::atomic::Ordering;

    let mut e = single(CAPABLE);
    if let Some(handle) = e.conn.keep_alive_handle.take() {
        handle.abort();
    }

    // Send pkt1 and pkt2 at t = 0 so both have an initial 1 s RTO.
    e.conn
        .outbound_short_message(vec![0x31u8; 60])
        .await
        .expect("send pkt1");
    let pkt1 = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt1 on wire")
        .packet_id;
    e.conn
        .outbound_short_message(vec![0x32u8; 60])
        .await
        .expect("send pkt2");
    let pkt2 = e
        .drain_sent()
        .iter()
        .find(|m| matches!(m.payload, SymmetricMessagePayload::ShortMessage { .. }))
        .expect("pkt2 on wire")
        .packet_id;

    // Make the socket fail sends so pkt1's RTO at t = 1 s hits the send-error
    // yield path, bumping `rto_backoff` to 2 and setting `resend_yield_until`
    // to `now + RESEND_YIELD_DELAY` (2 ms).
    e.fail_sends.store(true, Ordering::Relaxed);
    let _ = e.pump(Duration::from_millis(1_001)).await;
    let yield_until = e
        .conn
        .resend_yield_until
        .expect("send error during resend must record resend_yield_until");
    assert!(
        yield_until > e.clock.now_nanos(),
        "precondition: clock must still be inside the resend yield window"
    );
    assert_eq!(
        e.conn.remote_conn.sent_tracker.lock().rto_backoff(),
        2,
        "precondition: pkt1 RTO must have doubled rto_backoff"
    );

    // Re-enable sends and deliver a partial ACK for pkt1 on a short message
    // while inside the yield window. This resets `rto_backoff` from 2 -> 1
    // while pkt2's 1 s RTO is already overdue (`earliest_deadline <= now < yield_until`).
    // Using a short message lets `recv()` return at the exact same timestamp
    // without advancing Tokio's 1 ms timer wheel past `yield_until`.
    e.fail_sends.store(false, Ordering::Relaxed);
    e.deliver(80, short(b"ack-in-yield"), vec![pkt1]).await;
    let delivered = e
        .conn
        .recv()
        .await
        .expect("short message carrying partial ACK must arrive");
    assert_eq!(delivered, b"ack-in-yield");

    // Still strictly before `yield_until`: `resend` must stay armed at or after
    // `yield_until`, and polling `recv()` now must NOT fire `resend` early
    // (without `.max(yield_floor)`, `earliest_deadline <= now` would fire
    // immediately and retransmit pkt2 on this poll).
    assert!(
        e.clock.now_nanos() < yield_until,
        "test must still be before yield_until when checking yield preservation"
    );
    assert!(
        e.conn
            .recv_timers
            .resend
            .deadline_nanos
            .is_some_and(|d| d >= yield_until),
        "partial ACK during yield window must keep resend armed at or after yield_until"
    );
    {
        use futures::FutureExt;
        assert!(
            e.conn.recv().now_or_never().is_none(),
            "recv must stay pending while still inside the resend yield window"
        );
    }
    let early_sends = e.drain_sent();
    assert!(
        early_sends.iter().all(|m| m.packet_id != pkt2),
        "pkt2 must not retransmit before resend_yield_until elapses"
    );

    // Once the yield window expires, pkt2 must retransmit cleanly.
    let _ = e.pump(Duration::from_millis(5)).await;
    let post_yield_sends = e.drain_sent();
    assert!(
        post_yield_sends.iter().any(|m| m.packet_id == pkt2),
        "pkt2 must retransmit once the resend yield window elapses"
    );
}

/// Clicking "Unlimited" in the local dashboard calls
/// `GlobalBandwidthManager::clear_per_connection_limit()`. An existing UDP
/// `PeerConnection` that started with a legacy per-connection `bandwidth_limit`
/// detects the policy change via `current_bandwidth_state()` even when the
/// global pool stays at 0 (uncapped) and lifts its `TokenBucket` rate back to
/// the congestion controller's rate (#6045).
#[tokio::test(start_paused = true)]
async fn clearing_per_connection_limit_raises_udp_token_bucket_rate_live() {
    use crate::transport::global_bandwidth::GlobalBandwidthManager;

    let mut e = single(CAPABLE);
    let gbm = Arc::new(GlobalBandwidthManager::new(0, None));
    e.conn.remote_conn.global_bandwidth = Some(Arc::clone(&gbm));
    e.conn.remote_conn.bandwidth_limit = Some(500_000);

    // Initial sync applies the startup per-connection bandwidth_limit.
    e.conn.maybe_update_pacing_rate();
    assert_eq!(e.conn.remote_conn.token_bucket.rate(), 500_000);
    assert_eq!(e.conn.current_bandwidth_state(), (None, false));
    assert_eq!(e.conn.last_applied_bandwidth_state, (None, false));

    // Advance past the RTT-adaptive rate-update throttle and clear the
    // startup per-connection limit as `LiveBandwidthControl::set_limit` does.
    tokio::time::advance(Duration::from_millis(600)).await;
    gbm.clear_per_connection_limit();
    assert_ne!(
        e.conn.current_bandwidth_state(),
        e.conn.last_applied_bandwidth_state,
        "clearing per-connection limit must trigger rate refresh even while global limit stays None"
    );

    e.conn.maybe_update_pacing_rate();
    assert!(
        e.conn.remote_conn.token_bucket.rate() > 500_000,
        "token bucket rate must rise above cleared 500 KB/s limit, got {}",
        e.conn.remote_conn.token_bucket.rate()
    );
    assert_eq!(e.conn.last_applied_bandwidth_state, (None, true));
}

/// Dropping a connection ends the stream it was still sending: no datagram
/// leaves after the drop, the payload is freed, whoever waits for the stream
/// hears `Dropped` (an unanswered PUT would wait for its stall watchdog,
/// #6592), and the transfer counts as failed. Dropping the task's
/// `JoinHandle` only detaches it, so the stream used to go on into the closed
/// session until its window filled, then wait out `CWND_WAIT_TIMEOUT`.
#[tokio::test(start_paused = true)]
async fn dropping_the_connection_ends_its_outbound_stream() {
    struct Payload(Arc<Vec<u8>>);
    impl AsRef<[u8]> for Payload {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    let mut e = single(CAPABLE);
    let payload = Arc::new(vec![7u8; 4 * 1024 * 1024]);
    let held = Arc::downgrade(&payload);
    let (completion_tx, mut completion_rx) = tokio::sync::oneshot::channel();
    e.conn
        .outbound_stream_with_id(
            StreamId::next(),
            Bytes::from_owner(Payload(payload)),
            None,
            Some(completion_tx),
            None,
        )
        .await;

    // Nothing is ever acknowledged. The stream is under way, not done.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut before_drop = 0;
    while e.wire.try_recv().is_ok() {
        before_drop += 1;
    }
    assert!(before_drop > 0, "the stream must have started");
    assert!(
        matches!(
            completion_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ),
        "the stream must still be under way when the connection drops"
    );
    let failed_before = crate::transport::metrics::thread_transfers_failed();

    let End { conn, mut wire, .. } = e;
    drop(conn);
    tokio::time::sleep(Duration::from_millis(1)).await;

    assert!(
        held.upgrade().is_none(),
        "the payload must be freed as soon as the connection is gone"
    );
    assert_eq!(
        completion_rx.try_recv(),
        Ok(crate::transport::StreamSendOutcome::Dropped),
        "whoever waits for the stream must be told that it ended"
    );
    // Longer than filling the window (8 s of data) plus `CWND_WAIT_TIMEOUT`.
    tokio::time::sleep(Duration::from_secs(20)).await;
    let mut after_drop = 0;
    while wire.try_recv().is_ok() {
        after_drop += 1;
    }
    assert_eq!(after_drop, 0, "nothing may be sent after the drop");
    assert_eq!(
        crate::transport::metrics::thread_transfers_failed(),
        failed_before + 1,
        "the ended transfer counts as failed, once"
    );
}

/// A stream that finished before its connection dropped is not counted as
/// failed, though `recv` never took its result, and keeps its outcome.
#[tokio::test(start_paused = true)]
async fn dropping_the_connection_does_not_fail_a_finished_stream() {
    let mut e = single(CAPABLE);
    let (completion_tx, mut completion_rx) = tokio::sync::oneshot::channel();
    e.conn
        .outbound_stream_with_id(
            StreamId::next(),
            Bytes::from(vec![7u8; 3000]),
            None,
            Some(completion_tx),
            None,
        )
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(e.conn.outbound_stream_futures.len(), 1, "result not taken");
    let failed_before = crate::transport::metrics::thread_transfers_failed();

    drop(e.conn);
    assert_eq!(
        crate::transport::metrics::thread_transfers_failed(),
        failed_before
    );
    assert_eq!(
        completion_rx.try_recv(),
        Ok(crate::transport::StreamSendOutcome::Delivered)
    );
}
