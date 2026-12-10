//! A connection's listener task must keep sending the connection's outbound
//! queue while it waits for room in the event loop's queue (`conn_events`).
//!
//! The event loop waits for room in a connection's outbound queue (up to
//! 500 ms per send). If the listener, at the same moment, waits for room in
//! `conn_events` to hand over an inbound message and does nothing else, each
//! side waits for the other: the event loop stalls for the full timeout on
//! every such send, and the listener stops sending until the event loop gets
//! back to its queue. These tests run the real `peer_connection_listener`
//! against a stand-in connection with `conn_events` held full and check that
//! outbound keeps flowing, while every inbound message still reaches the
//! event loop exactly once, in order.

use std::collections::VecDeque;
use std::sync::Mutex;

use super::*;
use crate::message::Transaction;
use crate::operations::get::GetMsg;
use crate::transport::StreamId;

/// What the stand-in connection does with one outbound frame.
#[derive(Clone, Copy, Debug)]
enum Fate {
    Ok,
    /// Fails with an error that does not close the connection.
    Transient,
    /// Fails with an error that closes the connection.
    Close,
}

/// Every outbound frame the listener passed to the connection, and the ones
/// that went out.
#[derive(Default)]
struct SendLog {
    attempted: Vec<Transaction>,
    sent: Vec<Transaction>,
}

/// A connection that yields queued inbound frames and records every outbound
/// frame. The n-th send meets `fates[n]`, or `then` once `fates` runs out.
/// With `close_on_eof`, `recv` fails with an error that closes the
/// connection once the inbound frames run out and the peer's end is dropped.
struct RecordingConnection {
    addr: SocketAddr,
    inbound: mpsc::Receiver<Vec<u8>>,
    log: Arc<Mutex<SendLog>>,
    fates: VecDeque<Fate>,
    then: Fate,
    close_on_eof: bool,
}

impl PeerConnectionApi for RecordingConnection {
    fn set_peer_identity(&mut self, _key: crate::transport::TransportPublicKey) {}

    fn remote_addr(&self) -> SocketAddr {
        self.addr
    }

    fn remote_version(&self) -> Option<(u8, u8, u16)> {
        None
    }

    fn send_bytes(
        &mut self,
        data: Vec<u8>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        let msg: NetMessage = bincode::deserialize(&data).expect("outbound frame decodes");
        let id = *msg.id();
        let fate = self.fates.pop_front().unwrap_or(self.then);
        let mut log = self.log.lock().unwrap();
        log.attempted.push(id);
        let addr = self.addr;
        let result = match fate {
            Fate::Ok => {
                log.sent.push(id);
                Ok(())
            }
            Fate::Transient => Err(TransportError::SendQueueFull(addr)),
            Fate::Close => Err(TransportError::ConnectionClosed(addr)),
        };
        Box::pin(async move { result })
    }

    fn recv(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, TransportError>> + Send + '_>> {
        Box::pin(async move {
            match self.inbound.recv().await {
                Some(bytes) => Ok(bytes),
                None if self.close_on_eof => Err(TransportError::ConnectionClosed(self.addr)),
                None => std::future::pending().await,
            }
        })
    }

    fn set_inbound_stream_registry(
        &mut self,
        _registry: Arc<dyn crate::transport::InboundStreamRegistry>,
    ) {
    }

    fn send_stream_data(
        &mut self,
        _stream_id: StreamId,
        _data: bytes::Bytes,
        _metadata: Option<bytes::Bytes>,
        _completion_tx: Option<tokio::sync::oneshot::Sender<crate::transport::StreamSendOutcome>>,
        _progress: Option<std::sync::Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }

    fn pipe_stream_data(
        &mut self,
        _outbound_stream_id: StreamId,
        _inbound_handle: crate::transport::IncomingStream,
        _metadata: Option<bytes::Bytes>,
        _progress: Option<std::sync::Arc<dyn crate::transport::StreamProgressObserver>>,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
}

fn message() -> NetMessage {
    NetMessage::V1(NetMessageV1::Aborted(Transaction::new::<GetMsg>()))
}

fn messages(n: usize) -> (Vec<NetMessage>, Vec<Transaction>) {
    let msgs: Vec<NetMessage> = (0..n).map(|_| message()).collect();
    let ids = msgs.iter().map(|m| *m.id()).collect();
    (msgs, ids)
}

fn frame(msg: &NetMessage) -> Vec<u8> {
    bincode::serialize(msg).unwrap()
}

struct Config {
    report_first_frame: bool,
    fates: Vec<Fate>,
    then: Fate,
    close_on_eof: bool,
    outbound_capacity: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            report_first_frame: false,
            fates: Vec::new(),
            then: Fate::Ok,
            close_on_eof: false,
            outbound_capacity: OUTBOUND_CAPACITY,
        }
    }
}

/// One listener, without the event loop's end of `conn_events`.
struct Listener {
    task: tokio::task::JoinHandle<()>,
    /// The event loop's end of the connection's outbound queue.
    commands_tx: PeerConnChannelSender,
    /// The peer's end of the connection.
    bytes_tx: mpsc::Sender<Vec<u8>>,
    log: Arc<Mutex<SendLog>>,
}

impl Listener {
    fn attempted(&self) -> Vec<Transaction> {
        self.log.lock().unwrap().attempted.clone()
    }

    fn sent(&self) -> Vec<Transaction> {
        self.log.lock().unwrap().sent.clone()
    }
}

/// A listener alone on a `conn_events` of capacity 1 that nothing reads
/// until the test says so: the event loop is busy.
struct Harness {
    l: Listener,
    /// The event loop's end of `conn_events`.
    events_rx: mpsc::Receiver<ConnEvent>,
}

const OUTBOUND_CAPACITY: usize = 4;

fn spawn_on(cfg: Config, events_tx: mpsc::Sender<ConnEvent>, port: u16) -> Listener {
    let remote = SocketAddr::from(([198, 51, 100, 23], port));
    let (commands_tx, commands_rx) = mpsc::channel(cfg.outbound_capacity);
    let (bytes_tx, bytes_rx) = mpsc::channel(64);
    let log = Arc::new(Mutex::new(SendLog::default()));
    let task = tokio::spawn(peer_connection_listener(
        commands_rx,
        Box::new(RecordingConnection {
            addr: remote,
            inbound: bytes_rx,
            log: log.clone(),
            fates: cfg.fates.into(),
            then: cfg.then,
            close_on_eof: cfg.close_on_eof,
        }),
        remote,
        events_tx,
        7,
        Arc::new(crate::node::network_bridge::outbound_message_mix::OutboundMix::new()),
        crate::operations::update::propagation_stats::PropagationSink::for_test().0,
        zombie_sweep::LinkUseStamp::new(Instant::now()),
        crate::operations::connect::native::NativeWire::new(None, false),
        cfg.report_first_frame,
    ));
    Listener {
        task,
        commands_tx,
        bytes_tx,
        log,
    }
}

fn spawn_listener(cfg: Config) -> Harness {
    let (events_tx, events_rx) = mpsc::channel(1);
    Harness {
        l: spawn_on(cfg, events_tx, 4000),
        events_rx,
    }
}

async fn settle() {
    for _ in 0..200 {
        tokio::task::yield_now().await;
    }
}

/// Real-time bound for the tests that run under `with_watchdog`.
const WATCHDOG: Duration = Duration::from_secs(60);

/// Runs `test` on a paused-clock runtime on its own thread, and fails if it
/// has not finished within `WATCHDOG` of real time. A task that keeps
/// itself ready (a listener spinning on a closed queue, say) stops the paused
/// clock from advancing, so every timeout inside the test would wait forever;
/// this turns that hang into a failure. The failure does not stop that
/// thread: it keeps spinning, with its runtime, until the test process exits.
fn with_watchdog<F, Fut>(test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()>,
{
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rt.block_on(test())));
        done_tx.send(result).ok();
    });
    match done_rx.recv_timeout(WATCHDOG) {
        Ok(Ok(())) => {}
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(_) => {
            panic!("test did not finish within {WATCHDOG:?} of real time: a task never went idle")
        }
    }
}

/// The number of outbound commands that listeners on this thread reported
/// dropping after their connection closed. A listener spawned on a
/// `#[tokio::test]` runtime runs on the test's thread.
fn dropped_after_close() -> usize {
    DROPPED_AFTER_CLOSE.with(|count| count.get())
}

/// The event loop queues `msg`, waiting for room as the stream-send dispatch
/// does.
async fn queue_outbound(commands_tx: &PeerConnChannelSender, msg: Either<NetMessage, ConnEvent>) {
    let permit = timeout(Duration::from_millis(500), commands_tx.reserve())
        .await
        .expect("event loop could not queue outbound within 500 ms")
        .expect("listener alive");
    permit.send(msg);
}

async fn next_event(events_rx: &mut mpsc::Receiver<ConnEvent>) -> ConnEvent {
    timeout(Duration::from_secs(5), events_rx.recv())
        .await
        .expect("an event within 5 s")
        .expect("listener alive")
}

fn inbound_id(event: &ConnEvent) -> Transaction {
    if let ConnEvent::InboundMessage(incoming) = event {
        *incoming.msg.id()
    } else {
        panic!("expected an inbound message, got {event:?}");
    }
}

fn assert_closed(event: &ConnEvent, reason: &str) {
    if let ConnEvent::TransportClosed {
        connection_id: 7,
        reason:
            crate::tracing::DisconnectReason::NetworkError(got)
            | crate::tracing::DisconnectReason::Explicit(got),
        ..
    } = event
    {
        assert_eq!(got, reason);
    } else {
        panic!("expected TransportClosed({reason}), got {event:?}");
    }
}

/// Receive every inbound message the listener hands over, in order, until
/// `expected` have arrived; first-frame reports are skipped and counted.
async fn collect_inbound(
    events_rx: &mut mpsc::Receiver<ConnEvent>,
    expected: usize,
) -> (Vec<Transaction>, usize) {
    let mut inbound = Vec::new();
    let mut first_frames = 0;
    while inbound.len() < expected {
        let event = timeout(Duration::from_secs(5), events_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("no event after {} inbound messages", inbound.len()))
            .expect("listener alive");
        if let ConnEvent::InboundMessage(incoming) = &event {
            inbound.push(*incoming.msg.id());
        } else if matches!(event, ConnEvent::NativeFirstFrame { .. }) {
            first_frames += 1;
        } else {
            panic!("unexpected event {event:?}");
        }
    }
    (inbound, first_frames)
}

/// Sends `n` inbound frames and lets the listener run: the first fills
/// `conn_events`, and the listener then waits to hand over the next one.
async fn fill_conn_events(h: &Harness, n: usize) -> Vec<Transaction> {
    let (inbound, ids) = messages(n);
    for msg in &inbound {
        h.l.bytes_tx.send(frame(msg)).await.unwrap();
    }
    settle().await;
    assert_eq!(h.events_rx.len(), 1, "conn_events is full");
    ids
}

/// With `conn_events` full and the outbound queue full, the event loop's
/// `reserve()` on the outbound queue must still succeed within the dispatch
/// timeout, because the listener sends outbound while it waits to hand over
/// inbound. Every inbound message then reaches the event loop once, in order,
/// and every outbound message reaches the transport once, in order.
#[tokio::test(start_paused = true)]
async fn listener_sends_outbound_while_conn_events_is_full() {
    for report_first_frame in [false, true] {
        let mut h = spawn_listener(Config {
            report_first_frame,
            ..Config::default()
        });

        // Several inbound messages on the connection. The first (or the
        // first-frame report) fills `conn_events`; the listener is then
        // waiting to hand over the next one.
        let (inbound, inbound_ids) = messages(5);
        for msg in &inbound {
            h.l.bytes_tx.send(frame(msg)).await.unwrap();
        }
        settle().await;
        assert_eq!(h.events_rx.len(), 1, "conn_events is full");

        // The event loop fills the outbound queue, then asks for one more
        // slot, as the stream-send dispatch does.
        let (outbound, outbound_ids) = messages(OUTBOUND_CAPACITY * 3);
        for msg in outbound {
            let permit = timeout(Duration::from_millis(500), h.l.commands_tx.reserve())
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "event loop could not queue outbound within 500 ms while conn_events \
                         was full (report_first_frame = {report_first_frame}, sent so far = {})",
                        h.l.sent().len()
                    )
                })
                .expect("listener alive");
            permit.send(Left(msg));
        }
        settle().await;
        assert_eq!(
            h.l.sent(),
            outbound_ids,
            "every outbound message sent once, in order"
        );
        assert!(!h.l.task.is_finished(), "listener still running");

        // The event loop comes back to its queue: nothing inbound was lost or
        // reordered while the listener was sending.
        let (received, first_frames) = collect_inbound(&mut h.events_rx, inbound_ids.len()).await;
        assert_eq!(received, inbound_ids, "inbound delivered once, in order");
        assert_eq!(first_frames, usize::from(report_first_frame));
        settle().await;
        assert!(h.events_rx.try_recv().is_err(), "no duplicate deliveries");
        h.l.task.abort();
    }
}

/// An outbound send that closes the connection while the listener waits on a
/// full `conn_events` must not lose the inbound message it was holding: the
/// message is still handed over, followed by the closure report.
#[tokio::test(start_paused = true)]
async fn closing_send_while_waiting_still_delivers_held_inbound() {
    let mut h = spawn_listener(Config {
        fates: vec![Fate::Ok],
        then: Fate::Close,
        ..Config::default()
    });
    let inbound_ids = fill_conn_events(&h, 2).await;

    // The first outbound send succeeds, the second closes the connection.
    for _ in 0..2 {
        queue_outbound(&h.l.commands_tx, Left(message())).await;
    }
    settle().await;
    assert_eq!(h.l.sent().len(), 1);

    let (received, _) = collect_inbound(&mut h.events_rx, inbound_ids.len()).await;
    assert_eq!(received, inbound_ids);
    let closed = next_event(&mut h.events_rx).await;
    assert_closed(&closed, "outbound_command_failed");
    timeout(Duration::from_secs(5), h.l.task)
        .await
        .expect("listener exits after reporting the closure")
        .unwrap();
    // A closed listener refuses new outbound at once instead of letting the
    // event loop wait on it.
    assert!(h.l.commands_tx.try_reserve().is_err());
}

/// A listener whose connection has closed waits for room in a full
/// `conn_events` to report the closure. Meanwhile it must keep taking the
/// event loop's outbound commands (dropping them, as the connection cannot
/// send), so the event loop's sends to this peer do not wait on it. A dropped
/// `StreamSend` drops its `completion_tx`, which the broadcast queue reads as
/// not delivered and which releases its permit.
#[tokio::test(start_paused = true)]
async fn closure_report_keeps_taking_outbound_while_conn_events_is_full() {
    let mut h = spawn_listener(Config {
        close_on_eof: true,
        ..Config::default()
    });
    let inbound = message();
    let inbound_id = *inbound.id();
    h.l.bytes_tx.send(frame(&inbound)).await.unwrap();
    // The peer goes away: the next `recv` fails and closes the connection.
    let Listener {
        task,
        commands_tx,
        bytes_tx,
        log,
    } = h.l;
    drop(bytes_tx);
    let l = Listener {
        task,
        commands_tx,
        bytes_tx: mpsc::channel(1).0,
        log,
    };
    settle().await;
    assert_eq!(h.events_rx.len(), 1, "conn_events is full");

    for _ in 0..OUTBOUND_CAPACITY * 3 {
        let permit = timeout(Duration::from_millis(500), l.commands_tx.reserve())
            .await
            .expect(
                "event loop could not queue outbound within 500 ms while the listener waited \
                 to report a closure",
            )
            .expect("listener alive");
        permit.send(Left(message()));
    }
    let (completion_tx, mut completion_rx) = tokio::sync::oneshot::channel();
    queue_outbound(
        &l.commands_tx,
        Right(ConnEvent::StreamSend {
            target_addr: SocketAddr::from(([198, 51, 100, 23], 4000)),
            stream_id: StreamId::next(),
            data: bytes::Bytes::from_static(b"state"),
            metadata: None,
            completion_tx: Some(completion_tx),
            progress: None,
            stream_kind: super::super::outbound_message_mix::OutboundStreamKind::Update,
        }),
    )
    .await;
    settle().await;
    assert!(
        l.attempted().is_empty(),
        "nothing is sent after the connection closed"
    );
    assert!(
        matches!(
            completion_rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ),
        "a dropped stream send reports at once, as not delivered"
    );

    let (received, _) = collect_inbound(&mut h.events_rx, 1).await;
    assert_eq!(received, vec![inbound_id]);
    let closed = next_event(&mut h.events_rx).await;
    assert!(
        matches!(
            closed,
            ConnEvent::TransportClosed {
                connection_id: 7,
                ..
            }
        ),
        "expected TransportClosed, got {closed:?}"
    );
    timeout(Duration::from_secs(5), l.task)
        .await
        .expect("listener exits after reporting the closure")
        .unwrap();
}

/// A send error that does not close the connection, met while the listener
/// waits, is logged and passed over: the wait goes on, later commands are
/// sent, and no closure is reported.
#[tokio::test(start_paused = true)]
async fn transient_send_error_while_waiting_does_not_end_the_connection() {
    let mut h = spawn_listener(Config {
        fates: vec![Fate::Transient],
        ..Config::default()
    });
    let inbound_ids = fill_conn_events(&h, 2).await;
    let (outbound, outbound_ids) = messages(3);
    for msg in outbound {
        queue_outbound(&h.l.commands_tx, Left(msg)).await;
    }
    settle().await;
    assert_eq!(h.l.attempted(), outbound_ids);
    assert_eq!(h.l.sent(), outbound_ids[1..].to_vec());

    let (received, _) = collect_inbound(&mut h.events_rx, inbound_ids.len()).await;
    assert_eq!(received, inbound_ids);
    settle().await;
    assert!(
        h.events_rx.try_recv().is_err(),
        "no closure reported after a transient error"
    );
    assert!(!h.l.task.is_finished(), "listener still running");
    h.l.task.abort();
}

/// After a command closes the connection mid-wait, the commands behind it get
/// the best-effort pass `drain_pending_before_shutdown` gives them: each is
/// attempted until one fails, and every command after that is dropped, both
/// during the wait and after it. Every dropped command is counted.
#[tokio::test(start_paused = true)]
async fn after_a_close_commands_are_attempted_until_one_fails() {
    let dropped_before = dropped_after_close();
    let mut h = spawn_listener(Config {
        fates: vec![Fate::Ok, Fate::Close, Fate::Close],
        then: Fate::Ok,
        ..Config::default()
    });
    let inbound_ids = fill_conn_events(&h, 2).await;
    let (outbound, outbound_ids) = messages(5);
    for msg in outbound {
        queue_outbound(&h.l.commands_tx, Left(msg)).await;
    }
    settle().await;
    // c1 sent, c2 closes, c3 attempted and fails, c4 and c5 dropped.
    assert_eq!(h.l.attempted(), outbound_ids[..3].to_vec());

    // A command queued just before room frees up: the freed room is taken
    // first, then the closure report waits and takes this command, which is
    // dropped and counted, not attempted.
    h.l.commands_tx.try_send(Left(message())).unwrap();
    let first = h.events_rx.try_recv().expect("conn_events held an event");
    assert_eq!(inbound_id(&first), inbound_ids[0]);
    let held = next_event(&mut h.events_rx).await;
    assert_eq!(inbound_id(&held), inbound_ids[1]);
    let closed = next_event(&mut h.events_rx).await;
    assert_closed(&closed, "outbound_command_failed");
    timeout(Duration::from_secs(5), &mut h.l.task)
        .await
        .expect("listener ends")
        .unwrap();
    assert_eq!(h.l.attempted(), outbound_ids[..3].to_vec());
    assert_eq!(h.l.sent(), outbound_ids[..1].to_vec());
    // c4 and c5 during the inbound wait, the last during the closure wait.
    assert_eq!(dropped_after_close() - dropped_before, 3);
}

/// When the closure report finds room at once, nothing is taken off the
/// queue while it is handed over, so commands still queued after the pass
/// stopped are dropped when the listener ends. They are counted too.
#[tokio::test(start_paused = true)]
async fn commands_left_in_the_queue_after_a_close_are_counted() {
    let dropped_before = dropped_after_close();
    let (events_tx, mut events_rx) = mpsc::channel(2);
    let mut l = spawn_on(
        Config {
            fates: vec![Fate::Close, Fate::Close],
            ..Config::default()
        },
        events_tx,
        4000,
    );
    let (inbound, inbound_ids) = messages(3);
    for msg in &inbound {
        l.bytes_tx.send(frame(msg)).await.unwrap();
    }
    settle().await;
    assert_eq!(events_rx.len(), 2, "conn_events is full");
    // c1 closes the connection, c2 fails and stops the pass.
    let (closing, closing_ids) = messages(2);
    for msg in closing {
        queue_outbound(&l.commands_tx, Left(msg)).await;
    }
    settle().await;
    assert_eq!(l.attempted(), closing_ids);

    // Two commands queued and two slots freed before the listener runs: the
    // held message takes one slot and the closure report the other at once,
    // so both commands are still in the queue when the listener ends.
    for msg in messages(2).0 {
        l.commands_tx.try_send(Left(msg)).unwrap();
    }
    let mut received = Vec::new();
    for _ in 0..2 {
        received.push(inbound_id(&events_rx.try_recv().expect("held event")));
    }
    timeout(Duration::from_secs(5), &mut l.task)
        .await
        .expect("listener ends")
        .unwrap();
    received.push(inbound_id(&next_event(&mut events_rx).await));
    assert_eq!(received, inbound_ids);
    assert_closed(&next_event(&mut events_rx).await, "outbound_command_failed");
    assert_eq!(l.attempted(), closing_ids);
    assert_eq!(dropped_after_close() - dropped_before, 2);
}

/// A `ClosedChannel` command (the same path as `DropConnection`) taken while
/// waiting closes the connection. The commands behind it are still attempted,
/// both those taken during the wait and those left in the queue when it ends
/// (by `drain_pending_before_shutdown`), then the closure is reported after
/// the held message.
#[tokio::test(start_paused = true)]
async fn closing_command_while_waiting_drains_the_rest() {
    let mut h = spawn_listener(Config::default());
    let inbound_ids = fill_conn_events(&h, 2).await;
    let (before, before_ids) = messages(1);
    let (during, during_ids) = messages(1);
    let (after, after_ids) = messages(2);
    for msg in before {
        queue_outbound(&h.l.commands_tx, Left(msg)).await;
    }
    queue_outbound(
        &h.l.commands_tx,
        Right(ConnEvent::ClosedChannel(ChannelCloseReason::Bridge)),
    )
    .await;
    for msg in during {
        queue_outbound(&h.l.commands_tx, Left(msg)).await;
    }
    settle().await;
    assert_eq!(h.l.attempted(), [before_ids, during_ids.clone()].concat());

    // Left in the queue as room frees up: the listener hands over first,
    // then drains these.
    for msg in after {
        h.l.commands_tx.try_send(Left(msg)).unwrap();
    }
    let first = h.events_rx.try_recv().expect("conn_events held an event");
    assert_eq!(inbound_id(&first), inbound_ids[0]);
    let held = next_event(&mut h.events_rx).await;
    assert_eq!(inbound_id(&held), inbound_ids[1]);
    let closed = next_event(&mut h.events_rx).await;
    assert_closed(&closed, "outbound_command_failed");
    let attempted = h.l.attempted();
    assert_eq!(&attempted[2..], after_ids.as_slice(), "the rest drained");
    timeout(Duration::from_secs(5), h.l.task)
        .await
        .expect("listener exits after reporting the closure")
        .unwrap();
}

/// The event loop drops the outbound queue's sender while the listener waits.
/// The listener must then wait on `conn_events` alone, without spinning on the
/// closed queue, and report the closure after the held message.
#[test]
fn outbound_queue_closing_while_waiting_does_not_spin() {
    with_watchdog(|| async {
        let h = spawn_listener(Config::default());
        let inbound_ids = fill_conn_events(&h, 2).await;
        let Harness {
            l: Listener {
                task, commands_tx, ..
            },
            mut events_rx,
        } = h;
        drop(commands_tx);
        // The paused clock only moves when every task is idle, so this
        // returns only if the listener is parked rather than spinning.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!task.is_finished(), "listener still holds its message");

        let (received, _) = collect_inbound(&mut events_rx, inbound_ids.len()).await;
        assert_eq!(received, inbound_ids);
        let closed = next_event(&mut events_rx).await;
        assert_closed(&closed, "listener_channel_closed");
        timeout(Duration::from_secs(5), task)
            .await
            .expect("listener exits after reporting the closure")
            .unwrap();
    });
}

/// If the event loop's end of `conn_events` is gone before the listener has
/// an event to hand over, the listener ends.
#[tokio::test(start_paused = true)]
async fn conn_events_closed_before_the_hand_over_ends_the_listener() {
    for report_first_frame in [false, true] {
        let h = spawn_listener(Config {
            report_first_frame,
            ..Config::default()
        });
        drop(h.events_rx);
        h.l.bytes_tx.send(frame(&message())).await.unwrap();
        timeout(Duration::from_secs(5), h.l.task)
            .await
            .unwrap_or_else(|_| panic!("listener ends (report_first_frame = {report_first_frame})"))
            .unwrap();
    }
}

/// If the event loop's end of `conn_events` goes away while the listener
/// waits, the listener drains its queue and ends.
#[tokio::test(start_paused = true)]
async fn conn_events_closed_while_waiting_drains_and_ends_the_listener() {
    let mut h = spawn_listener(Config::default());
    fill_conn_events(&h, 2).await;
    let (queued, queued_ids) = messages(2);
    for msg in queued {
        h.l.commands_tx.try_send(Left(msg)).unwrap();
    }
    drop(h.events_rx);
    timeout(Duration::from_secs(5), &mut h.l.task)
        .await
        .expect("listener ends")
        .unwrap();
    assert_eq!(h.l.attempted(), queued_ids, "queued outbound drained");
}

/// The native first-frame report waiting on a full `conn_events` (held by
/// another connection's listener) when the event loop's end goes away: the
/// listener drains its queue before ending, as for an inbound message.
#[tokio::test(start_paused = true)]
async fn first_frame_hand_over_failure_drains_the_queue() {
    let (events_tx, events_rx) = mpsc::channel(1);
    let other = spawn_on(Config::default(), events_tx.clone(), 4001);
    other.bytes_tx.send(frame(&message())).await.unwrap();
    settle().await;
    assert_eq!(events_rx.len(), 1, "conn_events is full");

    let mut native = spawn_on(
        Config {
            report_first_frame: true,
            ..Config::default()
        },
        events_tx,
        4002,
    );
    native.bytes_tx.send(frame(&message())).await.unwrap();
    settle().await;
    let (queued, queued_ids) = messages(2);
    for msg in queued {
        native.commands_tx.try_send(Left(msg)).unwrap();
    }
    drop(events_rx);
    timeout(Duration::from_secs(5), &mut native.task)
        .await
        .expect("listener ends")
        .unwrap();
    assert_eq!(native.attempted(), queued_ids, "queued outbound drained");
    other.task.abort();
}

/// A send that fails after a close during the first-frame report's wait stops
/// the best-effort pass for the inbound message's wait too: a command taken
/// while the inbound message waits is dropped, not attempted.
#[tokio::test(start_paused = true)]
async fn first_frame_wait_stop_carries_into_the_inbound_wait() {
    let dropped_before = dropped_after_close();
    let (events_tx, mut events_rx) = mpsc::channel(1);
    let other = spawn_on(Config::default(), events_tx.clone(), 4001);
    other.bytes_tx.send(frame(&message())).await.unwrap();
    settle().await;
    assert_eq!(events_rx.len(), 1, "conn_events is full");

    let mut native = spawn_on(
        Config {
            report_first_frame: true,
            fates: vec![Fate::Close, Fate::Close],
            then: Fate::Ok,
            ..Config::default()
        },
        events_tx,
        4002,
    );
    let inbound = message();
    let inbound_id_sent = *inbound.id();
    native.bytes_tx.send(frame(&inbound)).await.unwrap();
    settle().await;
    // During the first-frame wait: c1 closes the connection, c2 fails (the
    // pass stops), c3 is dropped.
    let (first_wait, first_wait_ids) = messages(3);
    for msg in first_wait {
        native.commands_tx.try_send(Left(msg)).unwrap();
    }
    settle().await;
    assert_eq!(native.attempted(), first_wait_ids[..2].to_vec());

    // Room for the first-frame report; the inbound message then waits.
    let other_event = events_rx.try_recv().expect("conn_events held an event");
    assert!(matches!(other_event, ConnEvent::InboundMessage(_)));
    settle().await;
    assert_eq!(events_rx.len(), 1, "conn_events is full again");
    native.commands_tx.try_send(Left(message())).unwrap();
    settle().await;
    assert_eq!(
        native.attempted(),
        first_wait_ids[..2].to_vec(),
        "a command taken during the inbound wait is not attempted"
    );

    let report = next_event(&mut events_rx).await;
    assert!(
        matches!(report, ConnEvent::NativeFirstFrame { .. }),
        "expected the first-frame report, got {report:?}"
    );
    let held = next_event(&mut events_rx).await;
    assert_eq!(inbound_id(&held), inbound_id_sent);
    let closed = next_event(&mut events_rx).await;
    assert_closed(&closed, "outbound_command_failed");
    timeout(Duration::from_secs(5), &mut native.task)
        .await
        .expect("listener ends")
        .unwrap();
    assert_eq!(native.attempted(), first_wait_ids[..2].to_vec());
    assert_eq!(dropped_after_close() - dropped_before, 2);
    other.task.abort();
}

/// When the event loop's receiver is gone after a close stopped the pass,
/// the listener ends without a closure report, and the commands it dropped
/// are counted: the one taken during the wait and the one still queued.
#[tokio::test(start_paused = true)]
async fn conn_events_closed_after_a_close_counts_the_dropped_commands() {
    let dropped_before = dropped_after_close();
    let mut h = spawn_listener(Config {
        fates: vec![Fate::Close, Fate::Close],
        ..Config::default()
    });
    fill_conn_events(&h, 2).await;
    // c1 closes the connection, c2 fails and stops the pass, c3 is dropped.
    let (during, during_ids) = messages(3);
    for msg in during {
        queue_outbound(&h.l.commands_tx, Left(msg)).await;
    }
    settle().await;
    assert_eq!(h.l.attempted(), during_ids[..2].to_vec());

    // Queued as the receiver goes: the closed `conn_events` is seen first,
    // so this command is still in the queue when the listener ends.
    h.l.commands_tx.try_send(Left(message())).unwrap();
    drop(h.events_rx);
    timeout(Duration::from_secs(5), &mut h.l.task)
        .await
        .expect("listener ends")
        .unwrap();
    assert_eq!(h.l.attempted(), during_ids[..2].to_vec());
    assert_eq!(dropped_after_close() - dropped_before, 2);
}

/// When room frees up in `conn_events` while outbound commands are also
/// waiting, the listener hands its event over first: the wait is biased
/// toward `conn_events`, so a queue that is never empty cannot hold the
/// event back. Ten rounds, so an unbiased select passes by chance with
/// probability 2^-10.
#[tokio::test(start_paused = true)]
async fn freed_room_is_taken_before_queued_outbound() {
    let mut h = spawn_listener(Config {
        outbound_capacity: 32,
        ..Config::default()
    });
    for round in 0..10 {
        let inbound_ids = fill_conn_events(&h, 2).await;
        let before = h.l.attempted().len();
        for msg in messages(20).0 {
            h.l.commands_tx.try_send(Left(msg)).unwrap();
        }
        let first = h.events_rx.try_recv().expect("conn_events held an event");
        assert_eq!(inbound_id(&first), inbound_ids[0]);
        let held = next_event(&mut h.events_rx).await;
        assert_eq!(inbound_id(&held), inbound_ids[1]);
        assert_eq!(
            h.l.attempted().len(),
            before,
            "round {round}: an outbound command was taken before the freed room"
        );
        settle().await;
        assert_eq!(h.l.attempted().len(), before + 20, "round {round}");
    }
    h.l.task.abort();
}

/// Listeners waiting on one full `conn_events` are served in the order they
/// began to wait, even when one of them sends outbound meanwhile: it keeps
/// its place because its `reserve` is not dropped while it sends.
#[tokio::test(start_paused = true)]
async fn waiting_listeners_keep_their_place_while_sending() {
    let (events_tx, mut events_rx) = mpsc::channel(1);
    let a = spawn_on(Config::default(), events_tx.clone(), 4001);
    let b = spawn_on(Config::default(), events_tx.clone(), 4002);
    let c = spawn_on(Config::default(), events_tx, 4003);
    let mut ids = Vec::new();
    for l in [&a, &b, &c] {
        let msg = message();
        ids.push(*msg.id());
        l.bytes_tx.send(frame(&msg)).await.unwrap();
        settle().await;
    }
    assert_eq!(events_rx.len(), 1, "conn_events is full");

    // B, the first waiter, sends outbound while it waits.
    queue_outbound(&b.commands_tx, Left(message())).await;
    settle().await;
    assert_eq!(b.sent().len(), 1);

    let mut order = Vec::new();
    for _ in 0..3 {
        order.push(inbound_id(&next_event(&mut events_rx).await));
    }
    assert_eq!(order, ids, "served in the order they began to wait");
    for l in [a, b, c] {
        l.task.abort();
    }
}

/// Production code of `p2p_protoc.rs` with `//` comments removed: everything
/// before the first test module.
fn production_source() -> String {
    let src = include_str!("../p2p_protoc.rs");
    let end = src
        .find("\n#[cfg(test)]\nmod ")
        .expect("a test module in p2p_protoc.rs");
    src[..end]
        .lines()
        .map(|l| l.split("//").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n")
}

fn fn_body<'a>(code: &'a str, signature: &str) -> &'a str {
    let start = code
        .find(signature)
        .unwrap_or_else(|| panic!("{signature} renamed"));
    let end = start + code[start..].find("\n}\n").expect("end of function");
    &code[start..end]
}

/// The listener and its closure report hand events to the event loop only
/// through `hand_over_conn_event`, which keeps servicing the outbound queue
/// while it waits. A plain send on `conn_events` in either would bring back
/// the two tasks waiting on each other's queues.
#[test]
fn listener_sends_to_conn_events_only_through_the_hand_over() {
    let code = production_source();
    for (signature, sender) in [
        ("async fn peer_connection_listener(", "conn_events"),
        ("async fn notify_transport_closed(", "sender"),
    ] {
        let body: String = fn_body(&code, signature)
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            body.contains("hand_over_conn_event("),
            "{signature} hands events over through hand_over_conn_event"
        );
        for forbidden in [".send(", ".reserve(", ".send_timeout("] {
            let call = format!("{sender}{forbidden}");
            assert!(
                !body.contains(&call),
                "{signature} calls `{call}`: use hand_over_conn_event, which keeps taking \
                 outbound commands while it waits"
            );
        }
    }
}
