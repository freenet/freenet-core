//! A restart handshake pending on an established address
//! (`ConnectionState::Established { restart: Some(..) }`): how each way it can
//! end leaves the session, the pending-handshake count and the address.

use std::time::Duration;

use super::super::mock_transport::MockSocket;
use super::super::*;
use crate::simulation::VirtualTime;

type Manager = ConnectionStateManager<MockSocket, VirtualTime>;

const OLD_KEY: [u8; 16] = [1; 16];
const RESTART_KEY: [u8; 16] = [2; 16];

fn manager() -> (Manager, VirtualTime) {
    let time = VirtualTime::new();
    (ConnectionStateManager::new(time.clone()), time)
}

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

/// Establishes `a` and returns the session's end of its inbound channel.
fn establish(m: &mut Manager, a: SocketAddr) -> mpsc::Receiver<InboundPacket> {
    let (packets, _) = mpsc::channel(1);
    let seq = m
        .start_gateway_handshake(a, packets, None)
        .expect("handshake starts");
    let (inbound, rx) = mpsc::channel(64);
    assert!(m.complete_gateway_handshake(a, seq, inbound));
    rx
}

/// A restart handshake pending at `a`, with its task.
struct Restart {
    seq: u64,
    packets: mpsc::Receiver<PacketData<UnknownEncryption>>,
    task: tokio::task::JoinHandle<()>,
}

/// The remote's key carried by the intro of a restart answered with `key`.
fn intro_key_for(key: [u8; 16]) -> [u8; 16] {
    key.map(|b| b ^ 0x80)
}

fn restart(m: &mut Manager, a: SocketAddr, key: [u8; 16]) -> Restart {
    try_restart(m, a, key).expect("restart handshake starts")
}

fn try_restart(m: &mut Manager, a: SocketAddr, key: [u8; 16]) -> Option<Restart> {
    let task = tokio::spawn(std::future::pending::<()>());
    let (tx, packets) = mpsc::channel(64);
    let seq =
        m.start_restart_handshake(a, tx, Some(task.abort_handle()), key, intro_key_for(key))?;
    Some(Restart { seq, packets, task })
}

/// A packet under `key`, as the listener receives it.
fn packet_under(key: [u8; 16]) -> PacketData<UnknownEncryption> {
    let sealed = SymmetricMessage::serialize_msg_to_packet_data(
        7,
        SymmetricMessagePayload::NoOp,
        &Aes128Gcm::new(&key.into()),
        vec![],
    )
    .expect("encrypt");
    PacketData::from_buf(sealed.data())
}

async fn cancelled(task: tokio::task::JoinHandle<()>) -> bool {
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the task ends")
        .is_err_and(|e| e.is_cancelled())
}

/// The session at `a` still takes packets.
fn session_works(m: &mut Manager, a: SocketAddr, rx: &mut mpsc::Receiver<InboundPacket>) -> bool {
    m.try_send_established(&a, packet_under(OLD_KEY)) == Ok(true) && rx.try_recv().is_ok()
}

/// A newer restart handshake replaces the pending one: the old task is
/// cancelled, the pending count stays at one, and the old one's result
/// completes or fails nothing.
#[tokio::test]
async fn a_newer_restart_replaces_the_pending_one() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let mut session = establish(&mut m, a);
    let first = restart(&mut m, a, RESTART_KEY);
    assert_eq!(m.gateway_pending(), 1);
    let second = restart(&mut m, a, [3; 16]);
    assert_ne!(first.seq, second.seq);
    assert!(cancelled(first.task).await, "the replaced handshake ends");
    assert_eq!(
        m.gateway_pending(),
        1,
        "the new handshake takes over the slot"
    );

    m.fail_gateway_handshake(&a, first.seq);
    let (stale, _stale_rx) = mpsc::channel(1);
    assert!(!m.complete_gateway_handshake(a, first.seq, stale));
    assert!(
        m.has_pending_restart(&a),
        "the newer handshake is still pending"
    );
    assert!(session_works(&mut m, a, &mut session));

    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(a, second.seq, inbound));
    assert_eq!(m.gateway_pending(), 0);
}

/// A failed restart handshake leaves the session and gives its slot back; a
/// result for another `seq` changes nothing.
#[tokio::test]
async fn a_failed_restart_keeps_the_session_and_gives_back_its_slot() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let mut session = establish(&mut m, a);
    let before = m.gateway_pending();
    let r = restart(&mut m, a, RESTART_KEY);
    assert_eq!(m.gateway_pending(), before + 1);

    m.fail_gateway_handshake(&a, r.seq + 1);
    assert!(m.has_pending_restart(&a), "another seq leaves it pending");
    assert_eq!(m.gateway_pending(), before + 1);

    m.fail_gateway_handshake(&a, r.seq);
    assert!(!m.has_pending_restart(&a));
    assert!(m.is_established(&a));
    assert_eq!(m.gateway_pending(), before);
    assert!(session_works(&mut m, a, &mut session));
}

/// At the pending limit a restart handshake that is the oldest is evicted
/// like any other: its task is cancelled and its slot freed, and the session
/// is kept. A late result for it completes nothing.
#[tokio::test]
async fn an_evicted_restart_keeps_the_session() {
    let (mut m, _time) = manager();
    let a = addr("198.51.100.1:1");
    let mut session = establish(&mut m, a);
    let r = restart(&mut m, a, RESTART_KEY);
    let mut keep = Vec::new();
    for i in 1..GW_MAX_PENDING_HANDSHAKES as u32 {
        let (tx, rx) = mpsc::channel(1);
        let other = SocketAddr::from((std::net::Ipv4Addr::from(0x0a00_0000 + i), 1000));
        m.start_gateway_handshake(other, tx, None)
            .expect("handshake starts");
        keep.push(rx);
    }
    assert_eq!(m.gateway_pending(), GW_MAX_PENDING_HANDSHAKES);
    assert_eq!(m.gateway_admission(), GatewayAdmission::EvictOldest(a));

    m.evict_gateway_handshake(&a);
    assert!(cancelled(r.task).await, "the evicted handshake ends");
    assert_eq!(m.gateway_pending(), GW_MAX_PENDING_HANDSHAKES - 1);
    assert!(!m.has_pending_restart(&a));
    assert!(session_works(&mut m, a, &mut session));
    let (late, _late_rx) = mpsc::channel(1);
    assert!(!m.complete_gateway_handshake(a, r.seq, late));
    assert!(session_works(&mut m, a, &mut session));
}

/// A restart that replaces the one pending at its own address does not evict
/// another address's handshake at the limit: the count does not grow.
#[tokio::test]
async fn replacing_a_restart_at_the_limit_evicts_nothing() {
    let (mut m, _time) = manager();
    let a = addr("198.51.100.1:1");
    let _session = establish(&mut m, a);
    let _r = restart(&mut m, a, RESTART_KEY);
    let mut keep = Vec::new();
    for i in 1..GW_MAX_PENDING_HANDSHAKES as u32 {
        let (tx, rx) = mpsc::channel(1);
        let other = SocketAddr::from((std::net::Ipv4Addr::from(0x0a00_0000 + i), 1000));
        m.start_gateway_handshake(other, tx, None)
            .expect("handshake starts");
        keep.push(rx);
    }
    assert_eq!(m.gateway_admission_for(&a), GatewayAdmission::Admit);
    let fresh = addr("203.0.113.9:1");
    assert_eq!(
        m.gateway_admission_for(&fresh),
        GatewayAdmission::EvictOldest(a),
        "premise: another address is evicted for"
    );
}

/// The sweep finds a session that has ended with a restart handshake
/// pending, and the handshake goes on as an ordinary one under its `seq`.
#[tokio::test]
async fn the_sweep_hands_a_pending_restart_on_an_ended_session_on() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let session = establish(&mut m, a);
    let r = restart(&mut m, a, RESTART_KEY);
    drop(session);
    m.cleanup_expired();
    assert!(m.has_gateway_handshake(&a));
    assert_eq!(m.gateway_handshake_addr(r.seq), Some(a));
    assert_eq!(m.gateway_pending(), 1);
    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(a, r.seq, inbound));
    assert!(m.is_established(&a));
    assert_eq!(m.gateway_pending(), 0);
}

/// Removing the session cancels a pending restart handshake and frees its
/// slot.
#[tokio::test]
async fn removing_the_session_cancels_a_pending_restart() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let _session = establish(&mut m, a);
    let r = restart(&mut m, a, RESTART_KEY);
    assert!(m.remove_established(&a).is_some());
    assert!(cancelled(r.task).await);
    assert_eq!(m.gateway_pending(), 0);
    assert!(m.get_state(&a).is_none());
}

/// A dial to an address with a restart handshake pending is refused, and the
/// handshake goes on as an ordinary one: the dial would otherwise replace the
/// keys the remote is about to use.
#[tokio::test]
async fn a_dial_during_a_pending_restart_is_refused() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let _session = establish(&mut m, a);
    let r = restart(&mut m, a, RESTART_KEY);
    let (tx, _rx) = mpsc::channel(1);
    let (result, _result_rx) = oneshot::channel();
    assert!(!m.start_nat_traversal(a, tx, result));
    assert!(m.has_gateway_handshake(&a));
    assert_eq!(m.gateway_pending(), 1);
    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(a, r.seq, inbound));
    assert!(m.is_established(&a));
}

/// On a non-gateway, a restart handshake that outlives its session and then
/// fails leaves the address `RecentlyClosed` from when the session ended, so
/// a restarted peer can still reconnect directly. On a gateway nothing is
/// left.
#[tokio::test]
async fn a_failed_restart_that_outlived_its_session_restores_recently_closed() {
    for is_gateway in [false, true] {
        let (m, time) = manager();
        let mut m = m.for_gateway(is_gateway);
        let a = addr("192.0.2.1:1");
        let _session = establish(&mut m, a);
        let r = restart(&mut m, a, RESTART_KEY);
        time.advance(Duration::from_secs(1));
        let closed_at = time.now_nanos();
        m.mark_closed(&a);
        assert!(m.has_gateway_handshake(&a));
        time.advance(Duration::from_secs(3));
        m.fail_gateway_handshake(&a, r.seq);
        assert_eq!(m.gateway_pending(), 0);
        match m.get_state(&a) {
            Some(ConnectionState::RecentlyClosed { closed_at_nanos }) => {
                assert!(!is_gateway, "a gateway keeps no state");
                assert_eq!(*closed_at_nanos, closed_at, "from when the session ended");
            }
            None => assert!(is_gateway, "a non-gateway keeps the address"),
            Some(_) => panic!("unexpected state"),
        }
    }
}

/// A repeat of the intro that started the pending restart is matched to it
/// and answered with that handshake's key; an intro with another key is not.
#[tokio::test]
async fn a_repeated_intro_is_matched_to_the_pending_restart() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let _session = establish(&mut m, a);
    assert_eq!(
        m.repeated_restart_intro(&a, &intro_key_for(RESTART_KEY)),
        None
    );
    let _r = restart(&mut m, a, RESTART_KEY);
    assert_eq!(
        m.repeated_restart_intro(&a, &intro_key_for(RESTART_KEY)),
        Some(RESTART_KEY)
    );
    assert_eq!(m.repeated_restart_intro(&a, &intro_key_for([3; 16])), None);
    assert_eq!(
        m.repeated_restart_intro(&addr("192.0.2.2:1"), &intro_key_for(RESTART_KEY)),
        None
    );
}

/// Once a packet under the pending restart's key has reached it, the remote
/// holds that handshake's keys and a newer intro does not replace it.
#[tokio::test]
async fn an_answered_restart_is_not_replaced() {
    let (mut m, _time) = manager();
    let a = addr("192.0.2.1:1");
    let _session = establish(&mut m, a);
    let mut r = restart(&mut m, a, RESTART_KEY);
    assert_eq!(
        m.try_send_established(&a, packet_under(RESTART_KEY)),
        Ok(true)
    );
    assert!(r.packets.try_recv().is_ok());
    assert!(
        try_restart(&mut m, a, [3; 16]).is_none(),
        "the answered handshake is kept"
    );
    assert_eq!(m.gateway_pending(), 1);
    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(a, r.seq, inbound));
}

/// A restart the remote has answered is not evicted for a new handshake at
/// the pending bound: the oldest other handshake is, and the restart
/// completes.
#[tokio::test]
async fn an_answered_restart_is_not_evicted() {
    let (mut m, _time) = manager();
    let a = addr("198.51.100.1:1");
    let _session = establish(&mut m, a);
    let mut r = restart(&mut m, a, RESTART_KEY);
    assert_eq!(
        m.try_send_established(&a, packet_under(RESTART_KEY)),
        Ok(true)
    );
    assert!(r.packets.try_recv().is_ok());
    let mut keep = Vec::new();
    for i in 1..GW_MAX_PENDING_HANDSHAKES as u32 {
        let (tx, rx) = mpsc::channel(1);
        let other = SocketAddr::from((std::net::Ipv4Addr::from(0x0a00_0000 + i), 1000));
        m.start_gateway_handshake(other, tx, None)
            .expect("handshake starts");
        keep.push(rx);
    }
    let next_oldest = SocketAddr::from((std::net::Ipv4Addr::from(0x0a00_0001), 1000));
    assert_eq!(
        m.gateway_admission(),
        GatewayAdmission::EvictOldest(next_oldest)
    );
    m.evict_gateway_handshake(&next_oldest);
    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(a, r.seq, inbound));
}

/// When every pending handshake at the bound is an answered restart, a new
/// one is refused rather than admitted over the bound; once one of them
/// completes, a new one is admitted.
#[tokio::test]
async fn admission_is_refused_when_only_answered_restarts_are_pending() {
    let (mut m, _time) = manager();
    let mut pending = Vec::new();
    for i in 0..GW_MAX_PENDING_HANDSHAKES as u32 {
        let a = SocketAddr::from((std::net::Ipv4Addr::from(0x0a00_0000 + i), 1000));
        let session = establish(&mut m, a);
        let mut r = restart(&mut m, a, RESTART_KEY);
        assert_eq!(
            m.try_send_established(&a, packet_under(RESTART_KEY)),
            Ok(true)
        );
        assert!(r.packets.try_recv().is_ok());
        pending.push((a, r, session));
    }
    assert_eq!(m.gateway_pending(), GW_MAX_PENDING_HANDSHAKES);
    assert_eq!(m.gateway_admission(), GatewayAdmission::Refuse);

    let (a, r, _session) = pending.remove(0);
    let (inbound, _rx) = mpsc::channel(1);
    assert!(m.complete_gateway_handshake(a, r.seq, inbound));
    assert_eq!(m.gateway_admission(), GatewayAdmission::Admit);
}

/// Sends `n` session packets from `a`, each reaching the session.
fn session_packets(
    m: &mut Manager,
    a: SocketAddr,
    session: &mut mpsc::Receiver<InboundPacket>,
    n: u32,
) {
    for _ in 0..n {
        assert!(session_works(m, a, session));
    }
}

/// The listener tries packets under the restart key within a burst of
/// exactly 16, refilling one every 5 ms (200/s). The numbers are written out
/// here, not read from the constants, so changing either bound fails this
/// test and the documented cost bound is revisited.
#[tokio::test]
async fn restart_trials_are_a_burst_that_refills() {
    const BURST: u32 = 16;
    const INTERVAL: Duration = Duration::from_millis(5);
    let (mut m, time) = manager();
    let a = addr("192.0.2.1:1");
    let mut session = establish(&mut m, a);

    // The last packet of the burst is still tried.
    let mut r = restart(&mut m, a, RESTART_KEY);
    session_packets(&mut m, a, &mut session, BURST - 1);
    assert_eq!(
        m.try_send_established(&a, packet_under(RESTART_KEY)),
        Ok(true)
    );
    assert!(r.packets.try_recv().is_ok(), "the last try of the burst");
    assert!(session.try_recv().is_err());

    // Past the burst nothing is tried until the budget refills.
    let a = addr("192.0.2.2:1");
    let mut session = establish(&mut m, a);
    let mut r = restart(&mut m, a, [3; 16]);
    session_packets(&mut m, a, &mut session, BURST);
    assert_eq!(m.try_send_established(&a, packet_under([3; 16])), Ok(true));
    assert!(r.packets.try_recv().is_err(), "past the burst");
    assert!(session.try_recv().is_ok(), "it goes to the session");

    // Just under one refill interval: still empty.
    time.advance(INTERVAL - Duration::from_nanos(1));
    assert_eq!(m.try_send_established(&a, packet_under([3; 16])), Ok(true));
    assert!(r.packets.try_recv().is_err(), "not yet refilled");
    assert!(session.try_recv().is_ok());

    // One interval: exactly one more try.
    time.advance(Duration::from_nanos(1));
    assert_eq!(m.try_send_established(&a, packet_under([3; 16])), Ok(true));
    assert!(r.packets.try_recv().is_ok(), "one try refilled");
    assert_eq!(m.try_send_established(&a, packet_under([3; 16])), Ok(true));
    assert!(r.packets.try_recv().is_err(), "and only one");
    assert!(session.try_recv().is_ok());
}

/// Sends `n` packets under the restart key and returns how many were tried
/// (reached the restart handshake). The rest go to the session, and are
/// taken off its channel here.
fn restart_key_packets_tried(
    m: &mut Manager,
    a: SocketAddr,
    r: &mut Restart,
    session: &mut mpsc::Receiver<InboundPacket>,
    n: usize,
) -> usize {
    for _ in 0..n {
        assert_eq!(
            m.try_send_established(&a, packet_under(RESTART_KEY)),
            Ok(true)
        );
    }
    while session.try_recv().is_ok() {}
    std::iter::from_fn(|| r.packets.try_recv().ok()).count()
}

/// However long the address is idle, and however much of the budget is
/// left, the budget refills to the 16 burst and no further.
#[tokio::test]
async fn an_idle_restart_budget_refills_to_the_burst() {
    const BURST: usize = 16;
    let (mut m, time) = manager();
    let a = addr("192.0.2.1:1");
    let mut session = establish(&mut m, a);
    let mut r = restart(&mut m, a, RESTART_KEY);

    // Drained, then a second idle.
    session_packets(&mut m, a, &mut session, BURST as u32);
    time.advance(Duration::from_secs(1));
    assert_eq!(
        restart_key_packets_tried(&mut m, a, &mut r, &mut session, BURST + 4),
        BURST
    );

    // Half drained, then a second idle.
    time.advance(Duration::from_secs(1));
    session_packets(&mut m, a, &mut session, (BURST / 2) as u32);
    time.advance(Duration::from_secs(1));
    assert_eq!(
        restart_key_packets_tried(&mut m, a, &mut r, &mut session, BURST + 4),
        BURST
    );

    // Drained, then a year idle.
    time.advance(Duration::from_secs(365 * 24 * 60 * 60));
    assert_eq!(
        restart_key_packets_tried(&mut m, a, &mut r, &mut session, BURST + 4),
        BURST
    );
}

/// Refills are counted from the time the last one was due, not from the
/// time it was taken, so traffic at irregular gaps still gets the full
/// 200/s: three 7 ms gaps against a drained budget give 1, 1 and 2 tries.
#[tokio::test]
async fn restart_trial_refills_carry_the_part_interval() {
    let (mut m, time) = manager();
    let a = addr("192.0.2.1:1");
    let mut session = establish(&mut m, a);
    let mut r = restart(&mut m, a, RESTART_KEY);
    session_packets(&mut m, a, &mut session, 16);

    let mut tries = Vec::new();
    for _ in 0..3 {
        time.advance(Duration::from_millis(7));
        tries.push(restart_key_packets_tried(
            &mut m,
            a,
            &mut r,
            &mut session,
            4,
        ));
    }
    assert_eq!(tries, [1, 1, 2]);
}

/// Traffic from the address at a steady rate below the refill rate never
/// empties the budget: a restart pending beside a busy session still gets
/// the remote's answer, however late in the deadline it comes.
#[tokio::test]
async fn session_traffic_below_the_refill_rate_leaves_the_restart_answerable() {
    let (mut m, time) = manager();
    let a = addr("192.0.2.1:1");
    let mut session = establish(&mut m, a);
    let mut r = restart(&mut m, a, RESTART_KEY);
    // 150 packets per second for 4 s, three at a time.
    let step = Duration::from_millis(20);
    let mut elapsed = Duration::ZERO;
    while elapsed < Duration::from_secs(4) {
        session_packets(&mut m, a, &mut session, 3);
        time.advance(step);
        elapsed += step;
    }
    assert_eq!(
        m.try_send_established(&a, packet_under(RESTART_KEY)),
        Ok(true)
    );
    assert!(r.packets.try_recv().is_ok(), "the answer is tried");
}
